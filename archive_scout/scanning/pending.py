"""Bounded, restartable, purely local scanning of retained archive bodies."""
from __future__ import annotations

import concurrent.futures
from contextlib import nullcontext
import hashlib
import os
import sqlite3
import threading
import time
from collections import Counter, deque
from pathlib import Path
from typing import Callable, Iterator

from ..cdx.parameters import cdx_query_signature
from ..content import decode_bytes, parse_text_representation, classify_replay_content
from ..database.repositories import record_error, resolve_errors, save_match, upsert_document
from ..events import ProgressEvent, Stopped
from ..domains import domain_text
from ..utils import hash_text, utc_now
from .jobs import ScanJob


class PayloadIntegrityError(OSError):
    """A saved body no longer matches its durable raw-byte checkpoint."""


class ArchivedErrorShell(RuntimeError):
    """Wayback returned an origin/error page instead of the intended body."""
from .scoring import analyze_content, prepare_analysis_fields

SCAN_BYTE_BUDGET = 64 * 1024 * 1024


# Persist processing retries in the existing scoped error ledger. Local bytes
# remain downloaded_unscanned (retained but NOT complete). Old unscoped scan
# errors get a fresh retry budget after upgrading the decoder.
SCAN_RETRY_SCOPE = "scan-processing-v2"
SCAN_RETRY_LIMIT = 3
SCAN_RETRY_ELIGIBLE = """NOT EXISTS (
    SELECT 1 FROM errors e WHERE e.capture_id=c.id AND e.operation='scan'
    AND e.category='scan_failure' AND e.resolved=0
    AND e.index_scope='scan-processing-v2'
    AND (e.attempt_count>=3 OR julianday(e.last_seen) >
         julianday('now') - CASE WHEN e.attempt_count=1 THEN 2.0 ELSE 10.0 END/86400.0)
)"""


def requeue_processing_failures(database, capture_ids=None):
    """Explicit retry; preserve old attempt totals and unresolved evidence."""
    clauses = ["operation='scan'", "category='scan_failure'", "resolved=0",
               "index_scope=?", "capture_id IN (SELECT id FROM captures WHERE state='downloaded_unscanned')"]
    params = [SCAN_RETRY_SCOPE]
    if capture_ids is not None:
        if not capture_ids:
            return 0
        clauses.append("capture_id IN (" + ",".join("?" for _ in capture_ids) + ")")
        params.extend(capture_ids)
    with database:
        return database.execute(
            "UPDATE errors SET index_scope=index_scope || '-history-' || id WHERE " +
            " AND ".join(clauses), params).rowcount


def _sqlite_write_busy(exc: BaseException) -> bool:
    """SQLite busy/locked, including extended BUSY_SNAPSHOT, is not a scan error.

    Retrying a failed write in the old read transaction can never fix
    BUSY_SNAPSHOT. Roll back the *whole batch* and start a fresh write
    transaction instead of recording a permanent per-capture scan failure.
    """
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    code = getattr(exc, "sqlite_errorcode", None)
    if isinstance(code, int) and code & 0xff in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
        return True
    message = str(exc).lower()
    return "database is locked" in message or "database table is locked" in message


def _scan_one(row: dict, jobs: list[ScanJob], extract_domains: bool = False) -> dict:
    scan_started = time.monotonic()
    path = Path(row["path"])
    data = path.read_bytes()
    actual_hash = hashlib.sha256(data).hexdigest()
    if row.get("expected_hash") and (actual_hash != row["expected_hash"]
            or len(data) != int(row.get("expected_size") or 0)):
        raise PayloadIntegrityError(f"local retained body failed SHA-256/size validation: capture {row['id']}")
    if not row.get('expected_hash'):
        from ..downloads.checkpoint import prove_file
        if not prove_file(path, row):
            raise PayloadIntegrityError(f"local retained body has no complete-transfer proof: capture {row['id']}")
    content_type = row.get("response_content_type") or row.get("mimetype") or ""
    decoding = {}
    raw = decode_bytes(data, content_type, observation=decoding)
    replay_problem = classify_replay_content(raw, row.get("final_url") or "")
    if replay_problem:
        raise ArchivedErrorShell(replay_problem)
    title, visible, links = parse_text_representation(raw, row["original_url"], content_type)
    fields, normalized = prepare_analysis_fields(row["original_url"], title, visible, raw, links)
    analyses = {
        job.scan_run_id: analyze_content(
            row["original_url"], title, visible, raw, links,
            job.patterns, job.prefilter, fields, normalized,
            include_snippets=job.store_snippets,
        )
        for job in jobs
    }
    return {
        "capture_id": row["id"], "path": path, "title": title, "visible": visible,
        "links": links, "bytes_saved": len(data),
        "content_hash": actual_hash,
        "normalized_hash": hash_text(normalized["body"]), "analyses": analyses,
        "decoding": decoding, "scan_seconds": time.monotonic()-scan_started,
        "domain_source": domain_text(raw,visible,links) if extract_domains else None,
    }


def _reconciliation_keys(config):
    return [(cdx_query_signature(scoped) + ':' + scoped.from_date + ':' + scoped.to_date, target)
            for target in config.targets for scoped in [config.for_target(target)]]


def _reconciliation_table(database):
    database.execute("CREATE TEMP TABLE IF NOT EXISTS scout_scan_reconciled(signature TEXT,pattern TEXT,PRIMARY KEY(signature,pattern)) WITHOUT ROWID")


def reconciliation_done(database, config):
    _reconciliation_table(database)
    return all(database.execute("SELECT 1 FROM scout_scan_reconciled WHERE signature=? AND pattern=?", key).fetchone()
               for key in _reconciliation_keys(config))


def mark_reconciled(database, config):
    _reconciliation_table(database)
    with database:
        database.executemany("INSERT OR IGNORE INTO scout_scan_reconciled VALUES(?,?)", _reconciliation_keys(config))


def _reconcile_legacy_pending(database: sqlite3.Connection, config, stop_event=None, write_lock=None) -> None:
    """Bounded legacy migration; new saves already use the indexed pending state."""
    from ..database.scope import prepare_saved_scope, saved_scope_predicate
    if reconciliation_done(database, config):
        return
    # One ID walk for the entire selection. Existing per-target keys still
    # distinguish date ranges, signatures and overlapping memberships.
    prepare_saved_scope(database, config)
    database.commit()
    scope = saved_scope_predicate()
    last_id = 0
    while True:
        if stop_event is not None and stop_event.is_set():
            raise Stopped
        # Walk row IDs once and materialize only actual legacy gaps. A
        # signature/timestamp index would sort the whole history per page.
        if stop_event is not None:
            database.set_progress_handler(lambda: int(stop_event.is_set()), 10000)
        try:
            rows = database.execute(f"""SELECT c.id FROM captures c NOT INDEXED
                WHERE c.id>? AND c.state='downloaded'
                AND NOT EXISTS (SELECT 1 FROM documents d WHERE d.capture_id=c.id)
                AND {scope} ORDER BY c.id LIMIT 500""", (last_id,)).fetchall()
        except sqlite3.OperationalError:
            if stop_event is not None and stop_event.is_set():
                raise Stopped
            raise
        finally:
            if stop_event is not None:
                database.set_progress_handler(None, 0)
        if not rows:
            break
        if stop_event is not None and stop_event.is_set():
            raise Stopped
        with (write_lock if write_lock is not None else nullcontext()), database:
            database.executemany("""UPDATE captures SET state='downloaded_unscanned',updated_at=?
                WHERE id=? AND state='downloaded'
                AND NOT EXISTS(SELECT 1 FROM documents d WHERE d.capture_id=captures.id)""",
                ((utc_now(), int(row[0])) for row in rows))
        last_id = int(rows[-1][0])
    if stop_event is not None and stop_event.is_set():
        raise Stopped
    with write_lock if write_lock is not None else nullcontext():
        mark_reconciled(database, config)


def _pending_rows(database: sqlite3.Connection, config, capture_ids=None) -> Iterator[dict]:
    """Keyset scan over the active inventory; cursor memory is bounded."""
    signature = cdx_query_signature(config)
    targets = list(config.targets)
    if not targets:
        return
    cursor_id = 0
    cursor_time = ''
    target_slots = ",".join("?" for _ in targets)
    if capture_ids == []:
        return
    selection = (" AND c.id IN (" + ",".join("?" for _ in capture_ids) + ")") if capture_ids else ""
    while True:
        batch = database.execute(
            """SELECT c.id,c.timestamp,c.original_url,c.mimetype,c.length,c.digest,d.path,
                 COALESCE(v.content_hash,d.content_hash) AS expected_hash,
                 COALESCE(v.bytes_saved,d.size_bytes) AS expected_size,
                 v.response_content_type AS response_content_type,v.final_url AS final_url
               FROM captures c INDEXED BY captures_pending_scan_idx
               LEFT JOIN documents d ON d.capture_id=c.id
               LEFT JOIN capture_payload_evidence v ON v.capture_id=c.id
               WHERE c.state='downloaded_unscanned'
               AND """ + SCAN_RETRY_ELIGIBLE + """
               AND c.query_signature=? AND c.timestamp BETWEEN ? AND ? AND EXISTS (SELECT 1 FROM targets t
                   WHERE t.pattern IN (""" + target_slots + """) AND
                   (t.id=c.target_id OR EXISTS (SELECT 1 FROM capture_target_membership m
                       WHERE m.capture_id=c.id AND m.target_id=t.id)))
               AND (c.timestamp,c.id)>(?,?)""" + selection + " ORDER BY c.timestamp,c.id LIMIT 500",
            (signature, config.from_date, config.to_date, *targets, cursor_time, cursor_id, *(capture_ids or [])),
        ).fetchall()
        if not batch:
            return
        for row in batch:
            entry = dict(row)
            cursor_id = entry["id"]
            cursor_time = entry["timestamp"]
            if not entry.get("path"):
                from ..downloads.downloader import capture_path
                entry["path"] = str(capture_path(config.output_dir, entry["id"], entry["timestamp"], entry["original_url"]))
            yield entry


def scan_pending_saved(
    database: sqlite3.Connection,
    config,
    jobs: list[ScanJob],
    stop_event: threading.Event,
    callback: Callable[[ProgressEvent], None] | None = None,
    workers: int | None = None,
    write_lock: threading.Lock | None = None,
    reconcile_legacy: bool = True,
    capture_ids: list[int] | None = None,
) -> int:
    """Scan after acquisition; unaffected by Wayback's request admission clock.

    Bounded futures and approximate in-flight bytes. Exceptionally large files
    are still accepted one at a time rather than truncated or discarded.
    """
    signature = cdx_query_signature(config)
    targets = list(config.targets)
    if not targets or capture_ids == []:
        return 0
    selection = (" AND c.id IN (" + ",".join("?" for _ in capture_ids) + ")") if capture_ids else ""
    target_slots = ",".join("?" for _ in targets)
    # The expensive historical gap reconciliation is strictly once per
    # connection/scope, not on every background scanner wake.
    if reconcile_legacy:
        while True:
            try:
                _reconcile_legacy_pending(database, config, stop_event, write_lock)
                break
            except sqlite3.OperationalError as exc:
                if not _sqlite_write_busy(exc):
                    raise
                database.rollback()  # Retry a fresh write transaction, not BUSY_SNAPSHOT.
                if stop_event.wait(0.15):
                    raise Stopped
    # Indexed existence test replaces an unconditional project-wide COUNT.
    has_pending = database.execute(
        """SELECT 1 FROM captures c
           WHERE c.state='downloaded_unscanned'
             AND """ + SCAN_RETRY_ELIGIBLE + """
             AND c.query_signature=? AND c.timestamp BETWEEN ? AND ? AND EXISTS (SELECT 1 FROM targets t
                 WHERE t.pattern IN (""" + target_slots + """) AND
                 (t.id=c.target_id OR EXISTS (SELECT 1 FROM capture_target_membership m
                   WHERE m.capture_id=c.id AND m.target_id=t.id)))""" + selection + " LIMIT 1",
        (signature, config.from_date, config.to_date, *targets, *(capture_ids or [])),
    ).fetchone()
    if not has_pending:
        return 0
    count = None  # No count on the acquisition hot path; cursor is bounded.
    from .capacity import scan_capacity
    worker_count, estimated_budget = scan_capacity(workers, SCAN_BYTE_BUDGET)
    max_inflight = worker_count * 2
    rows = iter(_pending_rows(database, config, capture_ids))
    next_row = next(rows, None)
    completed = 0
    successful = 0
    capacity_sample_at = time.monotonic()
    scan_started = capacity_sample_at
    last_update = scan_started
    from ..error_runs import active_error_run
    health_run = active_error_run.get()
    if health_run is not None and health_run.diagnostic_directory is None:
        health_run = None
    scan_metrics = Counter()
    encodings = Counter()

    with concurrent.futures.ThreadPoolExecutor(
        max_workers=worker_count, thread_name_prefix="archive-local-scan"
    ) as pool:
        futures: dict[concurrent.futures.Future, tuple[dict, int]] = {}
        in_flight_bytes = 0
        while futures or next_row is not None:
            if time.monotonic() - capacity_sample_at >= 30:
                admitted_workers, estimated_budget = scan_capacity(worker_count, SCAN_BYTE_BUDGET)
                max_inflight = admitted_workers * 2
                capacity_sample_at = time.monotonic()
            if stop_event.is_set():
                for future in futures:
                    future.cancel()
                raise Stopped
            while next_row is not None and len(futures) < max_inflight:
                # File bytes are already local; archive CDX lengths can be
                # missing, compressed, or inaccurate. Use actual disk size and
                # reserve decoding/parsing overhead inside the memory budget.
                try:
                    length = Path(next_row["path"]).stat().st_size
                except OSError:
                    length = min(config.max_file_bytes, 8 * 1024 * 1024)
                estimate = max(1, length) * 3
                if futures and in_flight_bytes + estimate > estimated_budget:
                    break
                row = next_row
                # Oversized single bodies are processed without dropping evidence.
                futures[pool.submit(_scan_one, row, jobs, config.extract_domains)] = (row, estimate)
                in_flight_bytes += estimate
                next_row = next(rows, None)
            if not futures:
                continue
            done, _ = concurrent.futures.wait(
                futures, timeout=0.5, return_when=concurrent.futures.FIRST_COMPLETED,
            )
            if not done:
                continue
            # CPU workers have finished.  Keep their results until the WHOLE
            # SQLite batch has committed, so a busy/locked writer cannot lose
            # an outcome or strand an already-retained body.
            ready = [(future, *futures[future]) for future in done]
            busy_started = None
            busy_attempt = 0
            while True:
                if stop_event.is_set():
                    for future in futures:
                        future.cancel()
                    raise Stopped
                scanned_paths = []
                batch_encodings, batch_metrics = Counter(), Counter()
                try:
                    # The acquisition owner and scanner coordinate their writes
                    # using a common mutex, while BEGIN IMMEDIATE claims the
                    # SQLite WAL writer slot BEFORE any per-document changes.
                    # It also avoids promoting a stale read snapshot mid-batch.
                    with (write_lock if write_lock is not None else nullcontext()), database:
                        if not database.in_transaction:
                            database.execute("BEGIN IMMEDIATE")
                        for future, row, estimate in ready:
                            database.execute("SAVEPOINT scout_capture_scan")
                            try:
                                result = future.result()
                                document_id = upsert_document(
                                    database, result["capture_id"], result["path"], result["title"],
                                    result["visible"], result["links"], result["content_hash"],
                                    result["normalized_hash"], result["bytes_saved"],
                                )
                                if result.get("domain_source") is not None:
                                    from ..domains import commit_domains
                                    commit_domains(database,result["capture_id"],result["content_hash"],result["domain_source"])
                                for run_id, analysis in result["analyses"].items():
                                    save_match(database, int(run_id), document_id, analysis)
                                database.execute(
                                    "UPDATE captures SET state='downloaded',updated_at=? WHERE id=?",
                                    (utc_now(), result["capture_id"]),
                                )
                                database.execute(
                                    "UPDATE capture_routing SET routing='downloaded_scanned',updated_at=? WHERE capture_id=?",
                                    (utc_now(), result["capture_id"]),
                                )
                                # Earlier failures can precede document INSERT.
                                # Requiring its new document ID would strand a
                                # NULL-document error after successful recovery.
                                resolve_errors(database, capture_id=result["capture_id"], operations=("scan","download"))
                                from ..downloads.schedule import clear_retry
                                clear_retry(database, result['capture_id'])
                                scanned_paths.append(Path(result['path']))
                                encoding = result.get('decoding', {}).get('encoding')
                                if encoding:
                                    batch_encodings[encoding] += 1
                                batch_metrics['recovered_decoding'] += int(result.get('decoding',{}).get('recovered',False))
                                batch_metrics['scan_seconds'] += result.get('scan_seconds',0.)
                                batch_metrics['scan_bytes'] += result.get('bytes_saved',0)
                                batch_metrics['matching_documents'] += int(any(
                                    int(item.get('score') or 0)>=config.minimum_score and
                                    not item.get('excluded') and not item.get('required_missing')
                                    for item in result['analyses'].values()))

                            except Exception as exc:
                                database.execute("ROLLBACK TO SAVEPOINT scout_capture_scan")
                                if _sqlite_write_busy(exc):
                                    # Retry after the outer context rolls back.
                                    # Error logging here would hit the same lock.
                                    raise
                                from ..content import TextDecodingError
                                batch_metrics['decoding_failures'] += int(isinstance(exc,TextDecodingError))
                                missing = isinstance(exc, (FileNotFoundError, PayloadIntegrityError, ArchivedErrorShell))
                                if missing:
                                    database.execute(
                                        "UPDATE captures SET state='error',updated_at=? WHERE id=?",
                                        (utc_now(), row["id"]),
                                    )
                                error_id = record_error(
                                    database, "scan", ("local_integrity_failure" if isinstance(exc, PayloadIntegrityError)
                                     else "invalid_archive_replay" if isinstance(exc, ArchivedErrorShell)
                                     else "missing_local_file" if missing else "scan_failure"),
                                    repr(exc), capture_id=row["id"],
                                    retryable=not isinstance(exc, ArchivedErrorShell)
                                        or str(exc) == "origin_unavailable",
                                    index_scope=None if missing else SCAN_RETRY_SCOPE,
                                )
                                if not missing:
                                    attempts = database.execute(
                                        "SELECT attempt_count FROM errors WHERE id=?", (error_id,)
                                    ).fetchone()[0]
                                    if attempts >= SCAN_RETRY_LIMIT:
                                        database.execute(
                                            "UPDATE errors SET message=message || ? WHERE id=?",
                                            (" [local scan held after bounded retries; retained bytes; retry via Errors or scan-repair PROJECT_JSON --retry-held]", error_id),
                                        )
                            finally:
                                database.execute("RELEASE SAVEPOINT scout_capture_scan")
                    break
                except sqlite3.OperationalError as exc:
                    if not _sqlite_write_busy(exc):
                        raise
                    busy_attempt += 1
                    if busy_started is None:
                        busy_started = time.monotonic()
                    if callback and (busy_attempt == 3 or busy_attempt % 20 == 0):
                        callback(ProgressEvent("scan", "SQLite writer busy; waiting to commit locally scanned bodies. "
                            "Downloaded files and completed scan work are preserved."))
                    # Interruptible cooldown: an active user Stop is honored,
                    # but a temporary database lock is not an acquisition failure.
                    delay = min(1.0, 0.1 * 2 ** min(4, busy_attempt - 1))
                    if stop_event.wait(delay):
                        raise Stopped
            from ..downloads.checkpoint import discard_receipt
            for path in scanned_paths:
                discard_receipt(path)
            for future, row, estimate in ready:
                futures.pop(future)
                in_flight_bytes -= estimate
            completed += len(ready)
            successful += len(scanned_paths)
            scan_metrics.update(batch_metrics)
            encodings.update(batch_encodings)
            now = time.monotonic()
            detail = {'scan_attempts':len(ready), 'scan_completed':len(scanned_paths),
                      'scan_unresolved_attempts':len(ready)-len(scanned_paths),
                      'scan_inflight':len(futures), 'scan_more_queued':next_row is not None,
                      'encodings':dict(batch_encodings), **batch_metrics}
            if health_run is not None:
                event = health_run.scan_progress(detail)
                if callback and event:
                    callback(event)
            elif callback and (now-last_update >= 5 or not futures and next_row is None):
                last_update = now
                callback(ProgressEvent("scan",
                    f"Local scanning | {successful:,} scanned | {successful/max(.001,now-scan_started):.1f} scans/s | "
                    f"{scan_metrics['matching_documents']:,} matching | {completed-successful:,} unresolved attempts",
                    detail={'scan_attempts':completed,'scan_completed':successful,
                            'scan_unresolved_attempts':completed-successful,'encodings':dict(encodings),**scan_metrics}))
    return completed


def _record_recovery_gap(database, row, category: str, message: str) -> None:
    capture_id = int(row['id'])
    database.execute("UPDATE captures SET state='error',updated_at=? WHERE id=?", (utc_now(),capture_id))
    record_error(database, 'scan' if row['state']=='downloaded_unscanned' else 'download',
                 category, message, capture_id=capture_id, retryable=True)


def _orphan_candidate_batches(database: sqlite3.Connection, config, target: str,
                              stop_event: threading.Event, *, respect_selection: bool = False,
                              publication_ids: tuple[int, ...] | None = None
                              ) -> Iterator[list[sqlite3.Row]]:
    if publication_ids == ():
        return
    signature = cdx_query_signature(config)
    tracked = publication_ids is not None
    source = 'captures c NOT INDEXED' if tracked else 'captures c INDEXED BY captures_download_idx'
    eligibility = ("c.state IN ('error','pending','downloaded_unscanned','downloaded')"
        if tracked else """c.state=? AND (c.state!='downloaded_unscanned' OR v.capture_id IS NULL)
           AND NOT EXISTS (SELECT 1 FROM documents d WHERE d.capture_id=c.id)""")
    query = f"""SELECT c.id,c.timestamp,c.original_url,c.mimetype,c.digest,c.state,c.download_attempts,
                      c.http_status AS capture_status,c.final_url AS capture_final_url,
                      v.content_hash AS expected_hash,v.bytes_saved AS expected_size,
                      v.response_content_type,v.final_url,v.response_status
               FROM {source}
               LEFT JOIN capture_payload_evidence v ON v.capture_id=c.id
               WHERE c.query_signature=? AND {eligibility} AND c.timestamp BETWEEN ? AND ?
               AND EXISTS (SELECT 1 FROM targets t WHERE t.pattern=? AND
                   (t.id=c.target_id OR EXISTS (SELECT 1 FROM capture_target_membership m
                    WHERE m.capture_id=c.id AND m.target_id=t.id)))"""
    selection_params = []
    states = ("error", "pending", "downloaded_unscanned")
    if respect_selection:
        from ..downloads.schedule import explicit_error_predicate, retry_selection
        selection, selection_params = retry_selection(database, config)
        query += f""" AND EXISTS (SELECT 1 FROM errors e WHERE e.capture_id=c.id
            AND e.operation='download' AND e.resolved=0 AND e.ignored=0
            AND {explicit_error_predicate(config)})""" + selection
        states = ("error", "pending")
    if tracked:
        if stop_event.is_set():
            raise Stopped
        slots = ','.join('?' for _ in publication_ids)
        rows = database.execute(query + f" AND c.id IN ({slots}) ORDER BY c.id",
                                (signature, config.from_date, config.to_date, target,
                                 *selection_params, *publication_ids)).fetchall()
        if rows:
            yield rows
        return
    order_by = " ORDER BY c.download_attempts,c.id LIMIT ?"
    batch_size = 500
    for state in states:
        scope = (signature, state, config.from_date, config.to_date, target, *selection_params)
        attempts = 0 if state == "downloaded_unscanned" else 1
        last_id = 0
        while True:
            if stop_event.is_set():
                raise Stopped
            rows = database.execute(query + " AND c.download_attempts=? AND c.id>?" + order_by,
                                    (*scope, attempts, last_id, batch_size)).fetchall()
            if len(rows) < batch_size:
                rows.extend(database.execute(query + " AND c.download_attempts>?" + order_by,
                                             (*scope, attempts, batch_size - len(rows))).fetchall())
            if not rows:
                break
            attempts, last_id = rows[-1]["download_attempts"], rows[-1]["id"]
            yield rows


def _publication_batches(root: Path, stop_event: threading.Event):
    from ..downloads.checkpoint import read_receipt_file, recovery_directory
    try:
        entries = os.scandir(recovery_directory(root))
    except FileNotFoundError:
        return
    with entries:
        batch = []
        for entry in entries:
            if stop_event.is_set():
                raise Stopped
            if not entry.name.endswith('.validated.json') or not entry.is_file(follow_symlinks=False):
                continue
            receipt = read_receipt_file(Path(entry.path))
            if receipt is not None:
                batch.append(receipt['capture_id'])
            if len(batch) == 500:
                yield tuple(batch)
                batch.clear()
        if batch:
            yield tuple(batch)


def adopt_orphaned_bodies(database: sqlite3.Connection, config, stop_event: threading.Event,
                          callback=None, *, target: str | None = None, respect_selection: bool = False,
                          incremental: bool = False) -> int:
    """Recover atomically saved bytes whose DB commit was interrupted.

    Only previous attempted captures are checked; a million untouched URLs
    must not produce a million filesystem stats on every Resume. Files are
    identity-bound to (capture ID, original URL), not guessed by basename.
    """
    from ..downloads.downloader import capture_path
    from ..classification import classify_payload_kind
    from ..content import classify_replay_content, decode_bytes
    from ..downloads.checkpoint import (LEGACY_RECOVERY_KEY, prove_file, read_receipt,
        discard_receipt, preserve_unverified, sync_directory)
    from ..downloads.downloader import _save_payload_evidence
    from ..downloads.schedule import clear_retry
    target = target or (config.targets[0] if config.targets else None)
    if not target:
        return 0
    legacy_key = LEGACY_RECOVERY_KEY + hash_text('\0'.join((target, cdx_query_signature(config),
                                                            config.from_date, config.to_date)))
    legacy = not incremental or not database.execute(
        "SELECT 1 FROM project_meta WHERE key=? AND CAST(value AS INTEGER)>=?",
        (legacy_key, config.max_file_bytes)).fetchone()
    legacy_complete = True

    def candidates():
        for ids in _publication_batches(config.output_dir, stop_event):
            yield from _orphan_candidate_batches(database, config, target, stop_event,
                                                  respect_selection=respect_selection, publication_ids=ids)
        if legacy:
            yield from _orphan_candidate_batches(database, config, target, stop_event,
                                                  respect_selection=respect_selection)

    adopted = 0
    for rows in candidates():
        committed_paths = []
        with database:
            for row in rows:
                if stop_event.is_set():
                    raise Stopped
                cursor = int(row["id"])
                path = capture_path(config.output_dir, cursor, row["timestamp"], row["original_url"])
                try:
                    if row['state'] in {'downloaded', 'downloaded_unscanned'} and row['expected_hash']:
                        receipt = read_receipt(path, row)
                        if (receipt and receipt['content_hash'] == row['expected_hash']
                                and receipt['bytes_saved'] == row['expected_size']):
                            committed_paths.append(path)
                        continue
                    stage = path.with_name(path.name + '.transfer')
                    if stage.is_file() and 0 < stage.stat().st_size <= config.max_file_bytes:
                        staged_proof = prove_file(stage, row, expected_hash=row['expected_hash'],
                            expected_size=row['expected_size'], receipt_for=path)
                        if staged_proof:
                            os.replace(stage, path)
                            sync_directory(path.parent)
                    length = path.stat().st_size
                    if not (0 < length <= config.max_file_bytes):
                        if row['state'] == 'downloaded_unscanned':
                            raise FileNotFoundError('retained body has invalid size')
                        continue
                    proof = prove_file(path, row, expected_hash=row['expected_hash'],
                                       expected_size=row['expected_size'])
                    if not proof:
                        preserve_unverified(path)
                        _record_recovery_gap(database,row,'local_integrity_unproven',
                            'Saved file has no matching complete-transfer proof; preserved for inspection and queued for reacquisition.')
                        continue
                    with path.open("rb") as handle:
                        preview = handle.read(min(length, 65536))
                    content_type = proof.get('response_content_type') or row['response_content_type'] or row['mimetype'] or ''
                    decision = classify_payload_kind(preview, content_type, row["original_url"])
                    if decision.resource_class not in ('text', 'media_descriptor'):
                        if row['state']=='downloaded_unscanned':
                            _record_recovery_gap(database,row,'local_integrity_unproven',
                                'Unproven retained body is not text; acquisition must revalidate routing.')
                        continue
                    response_status = proof.get('http_status') or row['response_status']
                    final_url = proof.get('final_url') or row['final_url']
                    if row['state'] == 'downloaded_unscanned':
                        response_status = response_status or row['capture_status']
                        final_url = final_url or row['capture_final_url']
                    try:
                        preview_text = decode_bytes(preview, content_type, detect_missing_charset=False)
                    except UnicodeDecodeError:
                        # A prefix can split a UTF-8 character or UTF-16 pair.
                        # Full-byte proof is already checked; local scanning
                        # validates the complete representation next.
                        preview_text = ''
                    if classify_replay_content(preview_text, final_url or ''):
                        if row['state']=='downloaded_unscanned':
                            _record_recovery_gap(database,row,'invalid_archive_replay',
                                'Recovered file is an archive error shell, not a completed original.')
                        continue
                    _save_payload_evidence(database, {**proof, 'capture_id':cursor,
                        'response_content_type':content_type, 'final_url':final_url,
                        'http_status':response_status})
                    database.execute(
                        """UPDATE captures SET state='downloaded_unscanned',bytes_saved=?,
                           http_status=?,final_url=?,updated_at=?
                           WHERE id=? AND state IN ('error','pending','downloaded_unscanned')""",
                        (length, response_status, final_url, utc_now(), cursor),
                    )
                    database.execute(
                        """UPDATE capture_routing SET routing='downloaded_awaiting_scan',
                           evidence='validated_local_retained_body',resource_class='text',
                           confident=1,updated_at=? WHERE capture_id=?""",
                        (utc_now(), cursor),
                    )
                    adopted += 1
                    clear_retry(database, cursor)
                    resolve_errors(database, capture_id=cursor, operations=('download',))
                    committed_paths.append(path)
                except FileNotFoundError:
                    if row['state'] == 'downloaded_unscanned':
                        _record_recovery_gap(database,row,'missing_local_file',
                            'Unproven retained body is missing; queued for reacquisition.')
                    continue
                except OSError as exc:
                    from ..downloads.downloader import _storage_full, StorageFullError
                    if _storage_full(exc):
                        raise StorageFullError('storage full during retained-body recovery') from exc
                    legacy_complete = False
                    if row['state']=='downloaded_unscanned':
                        _record_recovery_gap(database,row,'local_integrity_unproven',repr(exc))
                    continue
                except (ValueError, UnicodeError):
                    legacy_complete = False
                    if row['state']=='downloaded_unscanned':
                        _record_recovery_gap(database,row,'local_integrity_unproven',
                            'Retained body validation failed; reacquisition required.')
                    continue
        # Receipts are removed only AFTER the evidence/state transaction commits.
        for path in committed_paths:
            discard_receipt(path)
    if incremental and legacy and not respect_selection and legacy_complete and not stop_event.is_set():
        with database:
            database.execute("""INSERT INTO project_meta VALUES(?,?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
                (legacy_key, str(config.max_file_bytes)))
    if adopted and callback:
        callback(ProgressEvent('scan', f'Recovered {adopted:,} complete previously saved bodies without network access.'))
    return adopted
