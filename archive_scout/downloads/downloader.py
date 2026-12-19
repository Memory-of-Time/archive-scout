from __future__ import annotations

import concurrent.futures
from collections import deque
from contextlib import nullcontext
from functools import lru_cache
import json
import hashlib
import errno
import os
import sqlite3
import sys
import threading
import time
import urllib.parse
from contextvars import copy_context
from pathlib import Path
from typing import Callable, Iterator
from uuid import uuid4

from ..cdx.client import HttpClient, PermanentRequestError, RateLimitDeferred
from ..cdx.parameters import cdx_query_signature, index_scopes
from ..database.classification import classify_indexed_captures
from ..database.scope import scope_membership_predicate
from ..classification import classify_indexed_resource, classify_payload_kind
from ..config import ProjectConfig
from ..constants import REPLAY_URL
from ..content import TextDecodingError, classify_replay_content, decode_bytes, is_text_candidate, looks_textual_bytes, parse_page, parse_text_representation
from ..database.repositories import record_error, record_site_issue, resolve_errors, save_match, upsert_document
from ..events import ProgressEvent, Stopped
from ..filenames import url_filename
from ..parsing.embeds import extract_embed_candidates_fast
from ..site_status import host_from_url, should_surface_site_issue, site_issue_message
from ..scanning.jobs import ScanJob
from ..scanning.keywords import compile_prefilter
from ..scanning.scoring import analyze_content, prepare_analysis_fields
from ..utils import atomic_write_bytes, hash_text, normalize_search, utc_now
from .rate_limit import SharedFixedRateLimiter, shared_host_gate
from .validation import (AlternateReplayUnverified, IdentityReplayUnverified, classify_exception,
                         check_indexed_body, check_replay_time)
from .schedule import record_failure, clear_retry, prepare_retry_queue, RetryWindow, automatic_retry_allowed, restore_increased_size_limit, RetryBacklogSampler
from .representation import LayerProof
from .checkpoint import prove_file, write_receipt, discard_receipt, sync_directory
from .diagnostics import AcquisitionDiagnostics
from .progress import TextProgress
from .power import SystemAwakeRequest
from .redirects import make_replay_redirect_validator
from .outcomes import text_unavailable
from ..network.replay_turn import ReplayDispatchDeferred, ReplayPauseInterrupted, ReplayTurn, replay_turn
from ..network.transports import RedirectPolicyError, ResilientTransport, _valid_cdx_digest


class StorageFullError(OSError):
    """Hard operation blocker; never classify a full disk as a URL retry."""


def _storage_full(exc: BaseException) -> bool:
    visited = set()
    pending = [exc]
    while pending:
        exc = pending.pop()
        if not isinstance(exc, BaseException) or id(exc) in visited:
            continue
        visited.add(id(exc))
        if isinstance(exc, OSError) and (exc.errno in {errno.ENOSPC, getattr(errno, "EDQUOT", -1)}
                                            or getattr(exc, "winerror", None) in {39, 112}):
            return True
        if isinstance(exc, sqlite3.Error) and (getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_FULL
                                               or "database or disk is full" in str(exc).casefold()):
            return True
        pending.extend(error for _backend, error in getattr(exc, "failures", ()))
        pending.extend(x for x in (exc.__cause__, exc.__context__) if x is not None)
    return False


def replay_url(timestamp: str, original: str, modifier: str = "id_") -> str:
    encoded = urllib.parse.quote(original, safe=":/?&=#%+;,[]@!$'()*")
    clean_modifier = modifier if modifier in {"id_", "if_", "oe_"} else "id_"
    return f"{REPLAY_URL}/{timestamp}{clean_modifier}/{encoded}"


def capture_path(root: Path, capture_id: int, timestamp: str, original: str) -> Path:
    digest = hashlib.sha1(original.encode("utf-8", "surrogatepass")).hexdigest()
    folder = root / "captures" / timestamp[:4] / timestamp[4:6]
    legacy = folder / f"{capture_id}_{digest}.txt"
    if (legacy.is_file() or legacy.with_name(legacy.name + ".transfer").is_file()
            or legacy.with_name(legacy.name + ".validated.json").is_file()):
        return legacy
    return folder / url_filename(original, timestamp, ".txt", capture_id)


def _populate_download_scopes(database: sqlite3.Connection, config: ProjectConfig) -> None:
    """Keep target-specific inventory signatures in bounded SQLite temp storage."""
    database.execute("""CREATE TEMP TABLE IF NOT EXISTS archive_scout_download_scopes(
        pattern TEXT NOT NULL, signature TEXT NOT NULL, start TEXT NOT NULL,end TEXT NOT NULL,
        PRIMARY KEY(pattern,signature,start,end)) WITHOUT ROWID""")
    database.execute("DELETE FROM archive_scout_download_scopes")
    database.executemany(
        "INSERT OR IGNORE INTO archive_scout_download_scopes VALUES(?,?,?,?)",
        ((target, signature, scoped.from_date, scoped.to_date)
         for target, scoped, signature in index_scopes(config)),
    )



def _restore_changed_url_filter_skips(database: sqlite3.Connection, config: ProjectConfig) -> None:
    """A changed URL keyword selection must reconsider prior filter skips.

    Cache only the selection identity in project_meta; leave skipped rows alone
    on unchanged runs. The reset and identity update commit together so a crash
    cannot permanently hide rows when new keywords are chosen.
    """
    from ..database.scope import scope_rows
    selection = {
        "scope": config.download_scope,
        "targets": scope_rows(config),
        "rules": [item.rules for item in config.selected_keyword_sets()],
    }
    digest = hashlib.sha256(json.dumps(selection, ensure_ascii=False,
                        sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    key = "text_url_filter_selection_v1"
    old = database.execute("SELECT value FROM project_meta WHERE key=?", (key,)).fetchone()
    if old and old[0] == digest:
        return
    # Only current target/signature pairs, and only specifically URL-filtered
    # exclusions, are reopened. Media/policy skips remain permanently routed.
    with database:
        database.execute("""UPDATE captures SET state='pending',updated_at=?
            WHERE state='skipped' AND EXISTS (
                SELECT 1 FROM capture_routing r WHERE r.capture_id=captures.id
                AND r.routing='skipped_url_filter')
            AND EXISTS (SELECT 1 FROM targets t JOIN archive_scout_download_scopes s
                ON s.pattern=t.pattern AND s.signature=captures.query_signature AND captures.timestamp BETWEEN s.start AND s.end
                WHERE t.id=captures.target_id OR EXISTS
                    (SELECT 1 FROM capture_target_membership m WHERE m.capture_id=captures.id AND m.target_id=t.id))""", (utc_now(),))
        database.execute("""UPDATE capture_routing SET routing='pending',updated_at=?
            WHERE routing='skipped_url_filter' AND EXISTS (
                SELECT 1 FROM captures c JOIN targets t JOIN archive_scout_download_scopes s
                ON s.pattern=t.pattern AND s.signature=c.query_signature AND c.timestamp BETWEEN s.start AND s.end
                WHERE c.id=capture_routing.capture_id AND c.state='pending'
                AND (t.id=c.target_id OR EXISTS (SELECT 1 FROM capture_target_membership m
                    WHERE m.capture_id=c.id AND m.target_id=t.id)))""", (utc_now(),))
        database.execute("INSERT OR REPLACE INTO project_meta(key,value) VALUES(?,?)", (key,digest))


def _capture_progress_counts(database, config, capture_ids=None, *, prepared_scope=False) -> dict[str, int]:
    """One inventory aggregation per batch, never a history scan per save."""
    if not prepared_scope:
        _populate_download_scopes(database, config)
    # Broad scopes benefit from a sequential walk. Keep selected retries
    # driven by their ID table, independent of the size of the history.
    source = "captures c NOT INDEXED"
    if capture_ids:
        database.execute("CREATE TEMP TABLE IF NOT EXISTS archive_scout_progress_selection(id INTEGER PRIMARY KEY) WITHOUT ROWID")
        database.execute("DELETE FROM archive_scout_progress_selection")
        database.executemany("INSERT OR IGNORE INTO archive_scout_progress_selection VALUES(?)",
                             ((int(value),) for value in capture_ids))
        # Drive explicit retries from selected IDs, not the entire history.
        source = "archive_scout_progress_selection p CROSS JOIN captures c ON c.id=p.id"
    scope = scope_membership_predicate("archive_scout_download_scopes")
    # Keep confirmed unavailable identities distinct from both saves and unresolved errors.
    rows = database.execute(f"""SELECT c.state, COUNT(*),
        SUM(CASE WHEN c.state='error' THEN {text_unavailable()} ELSE 0 END)
        FROM {source} WHERE {scope} GROUP BY c.state""")
    counts = {}
    for state, total, settled in rows:
        counts[state] = total - settled
        if settled:
            counts['confirmed_unavailable'] = settled
    return counts


def cumulative_download_progress(database: sqlite3.Connection, config: ProjectConfig,
                                 queued_total: int, capture_ids=None) -> tuple[int, int]:
    """Count processed identities, including explicit evidence of unavailability."""
    counts = _capture_progress_counts(database, config, capture_ids)
    return sum(counts.get(state, 0) for state in (
        'downloaded', 'downloaded_unscanned', 'skipped', 'confirmed_unavailable')), sum(counts.values())


def prepare_download_rows(
    database: sqlite3.Connection,
    config: ProjectConfig,
    patterns,
    states: tuple[str, ...] = ("pending",),
    capture_ids: list[int] | None = None,
    *, progressive: bool = False, stop_event: threading.Event | None = None, write_lock=None,
    on_skips=None,
) -> tuple[int | None, Iterator[sqlite3.Row] | Iterator[tuple[list[sqlite3.Row], int]]]:
    """Prepare a disk-backed queue, optionally one capture-ID window at a time.

    The progressive iterator yields (candidate rows, routed count). Callers
    must remove each claimed ID from the current staging window before refill.
    """
    if not capture_ids and not progressive:
        for signature in {signature for _, _, signature in index_scopes(config)}:
            classify_indexed_captures(database, signature)
    database.execute("DROP TABLE IF EXISTS temp.archive_scout_download_queue")
    database.execute(
        """CREATE TEMP TABLE archive_scout_download_queue(
               id INTEGER PRIMARY KEY,
               priority INTEGER NOT NULL,
               length INTEGER NOT NULL
           ) WITHOUT ROWID"""
    )
    database.execute(
        "CREATE INDEX archive_scout_download_queue_order ON archive_scout_download_queue(priority,length,id)"
    )
    database.execute("DROP TABLE IF EXISTS temp.archive_scout_capture_selection")
    _populate_download_scopes(database, config)
    if not capture_ids:
        _restore_changed_url_filter_skips(database, config)
        restore_increased_size_limit(database, config, prepared_scope=True)
    if not capture_ids:
        # Earlier releases stored redirect-policy refusals as nonretryable errors.
        # Recheck only exclusions whose meaning changed under the current policy;
        # keep their history until a real response establishes the new outcome.
        redirect_categories = (("external_redirect_blocked",) if config.download_external_redirects
                               else ("external_redirect_blocked", "live_redirect_blocked"))
        database.execute("""UPDATE captures SET state='pending',updated_at=? WHERE state='error'
            AND EXISTS(SELECT 1 FROM errors e WHERE e.capture_id=captures.id
                AND e.operation='download' AND e.resolved=0 AND e.ignored=0
                AND e.category IN (""" + ",".join("?" for _ in redirect_categories) + """))
            AND EXISTS(SELECT 1 FROM targets t JOIN archive_scout_download_scopes s
                ON s.pattern=t.pattern AND s.signature=captures.query_signature AND captures.timestamp BETWEEN s.start AND s.end
                WHERE t.id=captures.target_id OR EXISTS(SELECT 1 FROM capture_target_membership m
                    WHERE m.capture_id=captures.id AND m.target_id=t.id))""",
            (utc_now(), *redirect_categories))
        if config.download_external_redirects:
            # This policy is intentionally adjustable on Resume. Earlier explicit
            # redirect exclusions must not become permanent hidden omissions.
            database.execute("""UPDATE captures SET state='pending',updated_at=?
                WHERE state='skipped' AND EXISTS(SELECT 1 FROM capture_routing r
                    WHERE r.capture_id=captures.id AND r.routing='skipped_redirect_policy')
                AND EXISTS(SELECT 1 FROM targets t JOIN archive_scout_download_scopes s
                    ON s.pattern=t.pattern AND s.signature=captures.query_signature AND captures.timestamp BETWEEN s.start AND s.end
                    WHERE t.id=captures.target_id OR EXISTS(
                        SELECT 1 FROM capture_target_membership m
                        WHERE m.capture_id=captures.id AND m.target_id=t.id))""", (utc_now(),))
            database.execute("""UPDATE capture_routing SET routing='pending',updated_at=?
                WHERE routing='skipped_redirect_policy' AND EXISTS(SELECT 1 FROM captures c
                    WHERE c.id=capture_routing.capture_id AND c.state='pending')""", (utc_now(),))

    source = "captures c"
    clauses: list[str] = []
    params: list[object] = []
    if capture_ids:
        database.execute(
            "CREATE TEMP TABLE archive_scout_capture_selection(id INTEGER PRIMARY KEY) WITHOUT ROWID"
        )
        database.executemany(
            "INSERT OR IGNORE INTO archive_scout_capture_selection(id) VALUES(?)",
            ((int(value),) for value in capture_ids),
        )
        source = "archive_scout_capture_selection selected CROSS JOIN captures c ON c.id=selected.id"
    clauses.append(scope_membership_predicate("archive_scout_download_scopes"))
    # Explicit selections obey the same active scope as normal acquisition.
    if states:
        clauses.append("c.state IN (" + ",".join("?" for _ in states) + ")")
        params.extend(states)
        if "error" in states and not capture_ids:
            # Revisit *due* transient failures fairly with untouched captures,
            # without retrying permanent exclusions or ignoring time budgets.
            clauses.append("""(c.state!='error' OR (
                EXISTS (SELECT 1 FROM errors e WHERE e.capture_id=c.id
                        AND e.resolved=0 AND e.ignored=0 AND e.retryable=1)
                AND (NOT EXISTS(SELECT 1 FROM text_retry_schedule s WHERE s.capture_id=c.id)
                     OR EXISTS(SELECT 1 FROM text_retry_schedule s WHERE s.capture_id=c.id
                                AND s.next_eligible_at<=?))))""")
            params.append(time.time())
            clauses.append("(c.state!='error' OR " + automatic_retry_allowed() + ")")

    where = " WHERE " + " AND ".join(clauses)
    columns = "SELECT c.id,c.original_url,c.mimetype,c.length"
    if on_skips is not None:
        columns += f",c.state,CASE WHEN c.state='error' THEN {text_unavailable()} ELSE 0 END AS was_unavailable"
    if progressive:
        high_water = database.execute("SELECT COALESCE(MAX(id),0) FROM captures").fetchone()[0]
        source = "captures c NOT INDEXED"
        columns += ",r.capture_id AS classified"
        source += " LEFT JOIN capture_routing r ON r.capture_id=c.id"
    base_query = columns + " FROM " + source + where
    url_prefilter = compile_prefilter(patterns) if patterns else None
    active_url_filter = config.download_scope == "keyword_urls" and url_prefilter is not None

    def routing(url, mimetype):
        robots = excluded_robots_filename(url)
        decision = classify_indexed_resource(url, mimetype)
        binary = decision.confident and decision.resource_class in {
            "image", "video", "audio", "other_binary", "media_descriptor",
        }
        eligible = True
        if active_url_filter and not robots and not binary:
            eligible = url_prefilter.has_positive_rules and url_prefilter.matches(
                {"url": url}, {"url": normalize_search(url)})
        return robots, decision, binary, eligible

    cached_routing = lru_cache(maxsize=1024)(routing)

    def stage_chunk(chunk):
        now = utc_now()
        if stop_event is not None and stop_event.is_set():
            raise Stopped
        classifications = []
        selected_ids: list[tuple[int, int, int]] = []
        binary_ids: list[tuple[int, str, str]] = []
        keyword_skips: list[tuple[str, int]] = []
        new_skips = {"non_text_skip": 0, "other_skip": 0}
        robots_ids: list[tuple[str, int]] = []
        for row in chunk:
            capture_id = int(row["id"])
            url, mimetype = row["original_url"], row["mimetype"] or ""
            plan_route = cached_routing if len(url) <= 2048 and len(mimetype) <= 128 else routing
            robots, decision, binary, eligible = plan_route(url, mimetype)
            kind, evidence, confident = decision.resource_class, decision.reason, decision.confident
            if progressive and row["classified"] is None:
                classifications.append((capture_id, kind, evidence, int(confident), now))
            new_terminal = on_skips is not None and row["state"] not in ("skipped", "downloaded", "downloaded_unscanned") and not row["was_unavailable"]
            if robots:
                new_skips["other_skip"] += int(new_terminal)
                robots_ids.append((now, capture_id))
                continue
            if binary:
                new_skips["non_text_skip"] += int(new_terminal)
                binary_ids.append((capture_id, kind, evidence))
                continue
            if not eligible:
                new_skips["other_skip"] += int(new_terminal)
                keyword_skips.append((now, capture_id))
                continue
            length = max(0, int(row["length"] or 0))
            selected_ids.append((capture_id, 1 if length <= 0 else 0, length))
        with (write_lock if write_lock is not None else nullcontext()), database:
            if classifications:
                database.executemany("""INSERT OR IGNORE INTO capture_routing
                    (capture_id,resource_class,evidence,confident,routing,updated_at)
                    VALUES(?,?,?,?,'pending',?)""", classifications)
            if robots_ids:
                database.executemany(
                    "UPDATE captures SET state='skipped',updated_at=? WHERE id=?",
                    robots_ids,
                )
                database.executemany(
                    "UPDATE capture_routing SET routing='excluded_robots_txt',updated_at=? WHERE capture_id=?",
                    robots_ids,
                )
            if selected_ids:
                database.executemany(
                    "INSERT OR IGNORE INTO archive_scout_download_queue(id,priority,length) VALUES(?,?,?)",
                    selected_ids,
                )
            if keyword_skips:
                database.executemany(
                    "UPDATE captures SET state='skipped',updated_at=? WHERE id=?",
                    keyword_skips,
                )
                database.executemany(
                    "UPDATE capture_routing SET routing='skipped_url_filter',updated_at=? WHERE capture_id=?",
                    keyword_skips,
                )
            if binary_ids:
                database.executemany(
                    "UPDATE captures SET state='skipped',updated_at=? WHERE id=?",
                    ((now, capture_id) for capture_id, _, _ in binary_ids),
                )
                database.executemany(
                    """UPDATE capture_routing SET routing=?,updated_at=? WHERE capture_id=?""",
                    (("deferred_to_media" if config.media.enabled and kind in {"image", "video"}
                      else "unsupported_non_text" if config.media.enabled and kind in {"audio", "media_descriptor"}
                      else "skipped_non_text", now, capture_id)
                     for capture_id, kind, _ in binary_ids),
                )
                database.executemany(
                    """UPDATE capture_routing SET resource_class=?,evidence=?,confident=1,updated_at=?
                       WHERE capture_id=?""",
                    ((kind, evidence, now, capture_id) for capture_id, kind, evidence in binary_ids),
                )
        if on_skips is not None:
            for outcome, count in new_skips.items():
                on_skips(outcome, count)
        return len(selected_ids), len(robots_ids) + len(keyword_skips) + len(binary_ids)

    if progressive:
        database.commit()
        if config.network.persistent_retries:
            prepare_retry_queue(database, populate=False)
            database.commit()

        def windows():
            # Do not let an early ID window full of historical failures hide
            # untouched work in later windows. Indexed due retries can still
            # interleave during the fresh lane; the second lane also handles
            # legacy errors without a persistent schedule. Revisit eligibility
            # from the start on Resume; durable capture states, not a volatile
            # cursor, determine what can be claimed after a crash.
            lanes = (" AND c.state!='error'", " AND c.state='error'") if (
                "error" in states and any(state != "error" for state in states)) else ("",)
            for lane in lanes:
                cursor = 0
                while cursor < high_water:
                    if stop_event is not None and stop_event.is_set():
                        raise Stopped
                    upper = min(high_water, cursor + 2000)
                    chunk = database.execute(base_query + lane + " AND c.id>? AND c.id<=? ORDER BY c.id",
                                             (*params, cursor, upper)).fetchall()
                    if not chunk:
                        cursor = upper
                        continue
                    from ..scanning.pending import _sqlite_write_busy
                    while True:
                        try:
                            selected, skipped = stage_chunk(chunk)
                            break
                        except sqlite3.OperationalError as exc:
                            if not _sqlite_write_busy(exc):
                                raise
                            if stop_event is not None and stop_event.wait(0.1):
                                raise Stopped
                            if stop_event is None:
                                raise
                    cursor = upper
                    rows = database.execute("""SELECT c.* FROM archive_scout_download_queue q
                        CROSS JOIN captures c ON c.id=q.id
                        ORDER BY CASE WHEN c.state='error' THEN 1 ELSE 0 END,q.priority,q.length,q.id""").fetchall()
                    if len(rows) != selected:
                        raise RuntimeError("Text acquisition window does not match its staged queue")
                    yield rows, skipped

        return None, windows()

    cursor = database.execute(base_query + " ORDER BY c.id", params)
    while chunk := cursor.fetchmany(2000):
        stage_chunk(chunk)
    total = int(database.execute(
        "SELECT COUNT(*) FROM archive_scout_download_queue"
    ).fetchone()[0])
    if config.network.persistent_retries and not capture_ids:
        prepare_retry_queue(database)

    def iter_rows() -> Iterator[sqlite3.Row]:
        last_priority = -1
        last_length = -1
        last_id = 0
        while True:
            batch = database.execute(
                """
                SELECT c.* FROM captures c
                JOIN archive_scout_download_queue q ON q.id=c.id
                WHERE (q.priority,q.length,q.id)>(?,?,?)
                ORDER BY q.priority,q.length,q.id LIMIT 1000
                """,
                (last_priority, last_length, last_id),
            ).fetchall()
            if not batch:
                return
            for row in batch:
                length = max(0, int(row["length"] or 0))
                last_priority = 1 if length <= 0 else 0
                last_length = length
                last_id = int(row["id"])
                yield row

    return total, iter_rows()


def select_download_rows(
    database: sqlite3.Connection,
    config: ProjectConfig,
    patterns,
    states: tuple[str, ...] = ("pending",),
    capture_ids: list[int] | None = None,
) -> list[sqlite3.Row]:
    """Compatibility wrapper for extensions that expect an in-memory list."""
    _total, rows = prepare_download_rows(
        database, config, patterns, states=states, capture_ids=capture_ids
    )
    return list(rows)


def excluded_robots_filename(original_url: str) -> bool:
    """Exclude only the once-decoded URL pathname basename, never query text."""
    path = urllib.parse.urlsplit(str(original_url)).path
    return urllib.parse.unquote(path).rsplit("/", 1)[-1].casefold() == "robots.txt"


class NonTextResponse(Exception):
    """An archived payload was media; this is not a transport or download failure."""
    def __init__(self, resource_class: str, reason: str, content_type: str):
        super().__init__(reason)
        self.resource_class=resource_class
        self.reason=reason
        self.content_type=content_type

def fetch_parse_scan(row: sqlite3.Row, config: ProjectConfig, jobs: list[ScanJob], client: HttpClient, scan_now: bool = True) -> dict:
    original = row["original_url"]
    if excluded_robots_filename(original):
        raise ValueError("excluded_robots_txt: requested robots.txt is not eligible for text acquisition")
    url = replay_url(row["timestamp"], original)
    if isinstance(client, HttpClient):
        response = client.get(url, config.max_file_bytes,
                              redirect_validator=make_replay_redirect_validator(config, original,
                                  skip_redirects=not config.download_external_redirects))
    else:
        # Existing offline integrations can supply a fixture-only client.
        response = client.get(url, config.max_file_bytes)
    content_type = response["headers"].get("content-type") or response["headers"].get("Content-Type") or row["mimetype"] or ""
    data = response["data"]
    check_replay_time(url, response, row["timestamp"])
    decision = classify_payload_kind(data, content_type, original)
    if decision.resource_class not in {"text", "media_descriptor"}:
        check_indexed_body(row, response, data=data)
        raise NonTextResponse(decision.resource_class, decision.reason, content_type)
    preview_text = decode_bytes(data[:20000], content_type, detect_missing_charset=False)
    replay_problem = classify_replay_content(preview_text, response["final_url"])
    if replay_problem:
        raise RuntimeError(replay_problem)
    check_indexed_body(row, response, data=data)
    # Publish validated replay bytes before expensive local parsing/scoring.
    # Even a failed parser or SQLite transaction must not force reacquisition.
    path = capture_path(config.output_dir, int(row["id"]), row["timestamp"], original)
    write_receipt(path, row, {"content_hash": hashlib.sha256(data).hexdigest(),
        "bytes_saved": len(data), "http_status": response["status"],
        "final_url": response["final_url"], "response_content_type": content_type})
    atomic_write_bytes(path, bytes(data))
    sync_directory(path.parent)
    if scan_now:
        try:
            raw = decode_bytes(data, content_type)
        except TextDecodingError:
            scan_now = False  # committed raw body is scanned/held locally, never reacquired
    if not scan_now:
        return {"capture_id": int(row["id"]), "path": path,
                "bytes_saved": len(data), "content_hash": hashlib.sha256(data).hexdigest(),
                "http_status": response["status"], "final_url": response["final_url"],
                "backend": response.get("backend", ""),
                "response_content_type": content_type, "deferred_scan": True}
    title, visible, links = parse_text_representation(raw, original, content_type)
    # Avoid a second full HTML parser pass in the download hot path. The page
    # parser above already found ordinary attributes; this lightweight source
    # pass recovers FlashVars/legacy player config. Dedicated media discovery
    # still performs the exhaustive parser pass later.
    if config.media.enabled and config.media.discover_embedded:
        embed_urls = {candidate.url for candidate in extract_embed_candidates_fast(raw, original)}
        if embed_urls:
            links = sorted(set(links).union(embed_urls))
    prepared_fields, prepared_normalized_fields = prepare_analysis_fields(original, title, visible, raw, links)
    analyses = {
        job.scan_run_id: analyze_content(
            original, title, visible, raw, links, job.patterns, job.prefilter,
            prepared_fields, prepared_normalized_fields,
            include_snippets=job.store_snippets,
        )
        for job in jobs
    }
    return {
        "capture_id": int(row["id"]),
        "path": path,
        "title": title,
        "visible": visible,
        "links": links,
        "analyses": analyses,
        "content_hash": hashlib.sha256(bytes(data)).hexdigest(),
        "normalized_hash": hash_text(prepared_normalized_fields["body"]),
        "bytes_saved": len(data),
        "http_status": response["status"],
        "final_url": response["final_url"],
        "response_content_type": content_type,
        "backend": response.get("backend", ""),
    }


TEXT_FIRST_TURN_SECONDS = 20.0
TEXT_RETRY_TURN_SECONDS = 90.0


def fetch_retain_streamed(row: sqlite3.Row, config: ProjectConfig, client: HttpClient) -> dict:
    """Stream the full replay to a capture-identity-bound staging file.

    Only a bounded payload prefix is retained in memory. The complete raw
    response is never published until transport completeness, content routing,
    and Wayback shell checks have passed. The local scanner handles full text.
    """
    acquisition_started = time.monotonic()
    original = str(row["original_url"])
    if excluded_robots_filename(original):
        raise ValueError("excluded_robots_txt: requested robots.txt is not eligible for text acquisition")
    path = capture_path(config.output_dir, int(row["id"]), row["timestamp"], original)
    stage = path.with_name(path.name + ".transfer")
    stage.parent.mkdir(parents=True, exist_ok=True)
    # No unvalidated prefix may be reused as if it were a complete capture.
    stage.unlink(missing_ok=True)
    layer_proof = LayerProof(path, row, config.max_file_bytes)
    indexed_digest = str(row["digest"] or "") if "digest" in row.keys() else ""
    retry_variant = ""
    if _valid_cdx_digest(indexed_digest) and isinstance(client, HttpClient):
        if "replay_retry_variant" in row.keys():
            retry_variant = row["replay_retry_variant"]
        elif "alternate_replay" in row.keys() and row["alternate_replay"]:
            retry_variant = "alternate"
    recovery_error = IdentityReplayUnverified if retry_variant == "identity" else AlternateReplayUnverified
    url = (replay_url(row["timestamp"], original, "if_") if retry_variant == "alternate"
           else replay_url(row["timestamp"], original))
    file_stage = "transfer"
    try:
        try:
            with layer_proof.activate():
                response = client.download_to_path(
                    url, stage, config.max_file_bytes,
                    redirect_validator=make_replay_redirect_validator(config, original,
                        skip_redirects=bool(retry_variant) or not config.download_external_redirects),
                    **({"expected_digest": indexed_digest, "retain_partial": False}
                       if isinstance(client, HttpClient) else {}),
                    **({"identity_encoding": True} if retry_variant == "identity" else {}),
                )
        except Exception as exc:
            if retry_variant and (isinstance(exc, (PermanentRequestError, RedirectPolicyError))
                    or classify_exception(exc)[0] in {'incomplete_representation',
                       'payload_digest_mismatch', 'content_encoding_mismatch'}):
                raise recovery_error(f'{retry_variant.title()} replay failed capture validation') from exc
            raise
        if retry_variant:
            if response["final_url"] != url:
                raise recovery_error(f'{retry_variant.title()} replay changed the capture URL or timestamp', response)
            check_replay_time(url, response, row["timestamp"])
            observed_digests = {}
            proof = prove_file(stage, row, observed_digests=observed_digests)
            if (not layer_proof.matches(response, url) and
                    (not proof or proof['source'] != 'cdx' or proof['content_hash'] != response["content_hash"]
                     or proof['bytes_saved'] != int(response["bytes"]))):
                raise recovery_error(f'{retry_variant.title()} replay bytes did not match the indexed digest',
                                     response, observed_digests)
        else:
            check_replay_time(url, response, row["timestamp"])
        content_type = (response["headers"].get("content-type") or
                        response["headers"].get("Content-Type") or row["mimetype"] or "")
        preview = response["preview"]
        decision = classify_payload_kind(preview, content_type, original)
        if decision.resource_class not in {"text", "media_descriptor"}:
            if not retry_variant:
                check_indexed_body(row, response, path=stage,
                                   representation_proof=layer_proof, request_url=url)
            note_recovery = getattr(client, "note_validated_replay", None)
            if callable(note_recovery):
                note_recovery(response)
            raise NonTextResponse(decision.resource_class, decision.reason, content_type)
        # A recognizable archive error shell is not a saved original document.
        try:
            preview_text = decode_bytes(preview, content_type, detect_missing_charset=False)
        except UnicodeDecodeError:
            # Prefix-only preview can split a UTF-16 surrogate/UTF-8 character.
            # The scanner validates the complete retained document locally.
            preview_text = ""
        replay_problem = classify_replay_content(preview_text, response["final_url"])
        if replay_problem:
            if retry_variant:
                raise recovery_error(f'{retry_variant.title()} replay returned an archive error response: {replay_problem}', response)
            raise RuntimeError(replay_problem)
        file_stage = "validate_file"
        if int(response["bytes"]) != stage.stat().st_size:
            raise OSError("streamed replay byte count differs from retained file")
        if not retry_variant:
            check_indexed_body(row, response, path=stage,
                               representation_proof=layer_proof, request_url=url)
        note_recovery = getattr(client, "note_validated_replay", None)
        if callable(note_recovery):
            note_recovery(response)
        publish_started = time.monotonic()
        file_stage = "open_for_sync"
        with stage.open("rb+") as stream:
            file_stage = "fsync"
            os.fsync(stream.fileno())
        file_stage = "representation_proof"
        proof_id = layer_proof.publish(response, url)
        file_stage = "receipt"
        write_receipt(path, row, {"content_hash": response["content_hash"],
            "bytes_saved": int(response["bytes"]), "http_status": response["status"],
            "final_url": response["final_url"], "response_content_type": content_type,
            "representation_proof": proof_id})
        file_stage = "replace"
        os.replace(stage, path)
        file_stage = "directory_sync"
        sync_directory(path.parent)
        publish_seconds = time.monotonic() - publish_started
        return {"network_and_pacing_seconds": publish_started-acquisition_started,
            "file_fsync_publish_seconds": publish_seconds, "capture_id": int(row["id"]), "path": path,
            "bytes_saved": int(response["bytes"]), "content_hash": response["content_hash"],
            "http_status": response["status"], "final_url": response["final_url"],
            "response_content_type": content_type, "deferred_scan": True,
            "representation_proof": proof_id,
            "encoding_recovery": response.get("encoding_recovery", ""),
            "backend": response.get("backend", ""),
            "replay_retry_variant": retry_variant}
    except OSError as exc:
        exc.scout_file_stage = file_stage
        exc.scout_path_length = len(str(stage))
        raise
    finally:
        # A partial text replay is NOT a resumable media transfer.  Discard
        # both its bytes and HTTPX range/ETag sidecar.  A stale sidecar without
        # its prefix could otherwise cause a future request to attempt an
        # invalid partial replay or leak per-capture staging metadata.
        # Preserve the original error (in particular ENOSPC) if cleanup fails.
        failed = sys.exc_info()[0] is not None
        try:
            layer_proof.close()
        except OSError:
            if not failed:
                raise
        for artifact in (stage, stage.with_name(stage.name + ".resume.json")):
            try:
                artifact.unlink(missing_ok=True)
            except OSError as exc:
                if not failed:
                    exc.scout_file_stage = "cleanup"
                    exc.scout_path_length = len(str(artifact))
                    raise


def _save_payload_evidence(database: sqlite3.Connection, result: dict) -> None:
    if result.get("representation_proof"):
        note = record_error(database, "validation", "archived_encoding_proof",
                            str(result["representation_proof"]),
                            capture_id=int(result["capture_id"]), retryable=False)
        database.execute("UPDATE errors SET resolved=1 WHERE id=?", (note,))
    if result.get("encoding_recovery"):
        note = record_error(database, "validation", "encoding_header_recovered",
                            str(result["encoding_recovery"]),
                            capture_id=int(result["capture_id"]), retryable=False)
        database.execute("UPDATE errors SET resolved=1 WHERE id=?", (note,))
    status = result.get("http_status")
    database.execute("""INSERT INTO capture_payload_evidence
        (capture_id,content_hash,bytes_saved,response_content_type,final_url,response_status,updated_at)
        VALUES(?,?,?,?,?,?,?) ON CONFLICT(capture_id) DO UPDATE SET
        content_hash=excluded.content_hash,bytes_saved=excluded.bytes_saved,
        response_content_type=excluded.response_content_type,
        final_url=excluded.final_url,response_status=excluded.response_status,
        updated_at=excluded.updated_at""", (int(result["capture_id"]),
        str(result["content_hash"]),int(result["bytes_saved"]),
        str(result.get("response_content_type") or ""),str(result.get("final_url") or ""),
        int(status) if status is not None else None,utc_now()))


def save_success(database: sqlite3.Connection, result: dict) -> None:
    if result.get("deferred_scan"):
        with database:
            database.execute(
                """UPDATE captures SET state='downloaded_unscanned',http_status=?,final_url=?,
                       bytes_saved=?,updated_at=? WHERE id=?""",
                (result["http_status"],result["final_url"],result["bytes_saved"],utc_now(),result["capture_id"]),
            )
            database.execute(
                """UPDATE capture_routing SET resource_class='text',evidence='payload:validated_text',
                       confident=1,routing='downloaded_awaiting_scan',updated_at=? WHERE capture_id=?""",
                (utc_now(),result["capture_id"]),
            )
            _save_payload_evidence(database, result)
            clear_retry(database, result["capture_id"])
            resolve_errors(database, capture_id=result["capture_id"], operations=("download",))
        discard_receipt(Path(result['path']))
        return
    with database:
        document_id = upsert_document(
            database,
            result["capture_id"],
            result["path"],
            result["title"],
            result["visible"],
            result["links"],
            result["content_hash"],
            result["normalized_hash"],
            result["bytes_saved"],
        )
        database.execute(
            "UPDATE captures SET state='downloaded',http_status=?,final_url=?,bytes_saved=?,updated_at=? WHERE id=?",
            (result["http_status"], result["final_url"], result["bytes_saved"], utc_now(), result["capture_id"]),
        )
        for scan_run_id, analysis in result["analyses"].items():
            save_match(database, int(scan_run_id), document_id, analysis)
        resolve_errors(database, capture_id=result["capture_id"], operations=("download",))
        _save_payload_evidence(database, result)
        clear_retry(database, result["capture_id"])
    discard_receipt(Path(result['path']))


def download_archive(
    config: ProjectConfig,
    database: sqlite3.Connection,
    scan_run_id: int,
    stop_event: threading.Event,
    callback: Callable[[ProgressEvent], None] | None,
    states: tuple[str, ...] = ("pending",),
    capture_ids: list[int] | None = None,
    scan_jobs: list[ScanJob] | None = None,
    acquire_only: bool = False,
    allow_partial_inventory: bool = False,
    backfill=None,
    wait_for_service: bool = False,
) -> None:
    operation_started = time.monotonic()
    if config.download_scope == "index_only":
        if callback:
            callback(ProgressEvent("download", "Index-only mode selected; downloads skipped."))
        return
    # Direct callers retain strict admission. Operations can acquire already
    # committed scoped rows while retaining unfinished index checkpoints.
    from ..coverage import require_text_coverage
    if not allow_partial_inventory:
        require_text_coverage(database, config)
    jobs = [] if acquire_only else (scan_jobs or [ScanJob.create(scan_run_id, config.keyword_set_name, config.keywords)])
    if not acquire_only and (not jobs or any(not job.patterns for job in jobs)):
        raise ValueError("at least one keyword rule is required")
    combined_patterns = [item for job in jobs for item in job.patterns]
    if acquire_only and config.download_scope == "keyword_urls":
        # Download-only does not create scan runs, but URL-only filtering must
        # still honor the explicitly selected keyword box.
        selected = config.selected_keyword_sets()
        if not selected:
            raise ValueError("URL-only downloads require a selected keyword set")
        combined_patterns = ScanJob.create(0, selected[0].name, selected[0].rules).patterns
    if not capture_ids:
        with database:
            database.execute("UPDATE captures SET state='pending' WHERE state='downloading'")
    from .session import acquisition_client
    meter, owns_meter = acquisition_client(("text_progress", id(database)), TextProgress)
    queue_started = time.monotonic()
    if callback and not capture_ids:
        callback(ProgressEvent("download_prepare", "Preparing disk-backed text acquisition queue; committed progress is retained."))
    database_write_lock = threading.Lock()
    progressive = not capture_ids
    total, row_iter = prepare_download_rows(
        database, config, combined_patterns, states=states, capture_ids=capture_ids,
        progressive=progressive, stop_event=stop_event, write_lock=database_write_lock, on_skips=meter.record,
    )
    fresh_rows = deque()
    if progressive:
        total = 0
        for rows, _skipped in row_iter:
            if rows:
                fresh_rows.extend(rows)
                total = len(rows)
                break
    window_ready_seconds = time.monotonic() - queue_started
    if callback and progressive:
        callback(ProgressEvent("download_prepare", "Counting scoped captures and confirmed unavailable URLs."))
    database.set_progress_handler(lambda: int(stop_event.is_set()), 10000)
    try:
        progress_counts = _capture_progress_counts(database, config, capture_ids, prepared_scope=True)
    except sqlite3.OperationalError:
        if stop_event.is_set():
            raise Stopped
        raise
    finally:
        database.set_progress_handler(None, 0)
    count_seconds = time.monotonic() - queue_started - window_ready_seconds
    cumulative_total = sum(progress_counts.values())
    retained = sum(progress_counts.get(state, 0) for state in ('downloaded','downloaded_unscanned'))
    excluded = progress_counts.get('skipped', 0)
    unavailable = progress_counts.get('confirmed_unavailable', 0)
    queue_preparation_seconds = time.monotonic()-queue_started
    initial_queue_size = total
    database.commit()
    if not total:
        event = meter.event(retained, excluded, unavailable, cumulative_total,
            state="No eligible captures", selected=bool(capture_ids), force=True,
            detail={"new_saves": 0, "operation_new_saves": meter.validated_saves, "queue_preparation_seconds": queue_preparation_seconds})
        if callback:
            callback(event)
        if not acquire_only:
            from ..scanning.pending import scan_pending_saved, _reconcile_legacy_pending
            if backfill is not None:
                backfill(database, database_write_lock)
            _reconcile_legacy_pending(database, config, stop_event)
            for target in config.targets:
                scan_pending_saved(database,config.for_target(target),jobs,stop_event,callback)
        return
    limiter = SharedFixedRateLimiter(config.download_delay)
    host_gate = shared_host_gate(config.rate_limit_base_pause, config.rate_limit_max_pause)
    from .session import acquisition_client
    diagnostics, owns_diagnostics = acquisition_client(("text_observations", id(database)), lambda: AcquisitionDiagnostics(config.output_dir, callback,
                                         enabled=config.network.diagnostics))
    diagnostics.begin_batch(callback)
    diagnostics.text_progress = meter
    deferred_media_signature = None
    if callback and config.network.diagnostics and not diagnostics.build_announced:
        callback(ProgressEvent('acquisition_health', f'Text acquisition build: {diagnostics.build}'))
        diagnostics.build_announced = True

    notice_lock = threading.Lock()
    notice_times = {}
    notice_suppressed = {}
    def notice(stage, message, key=None):
        # Aggregate repeated notices, but do not hide novel categories or urgent blockers.
        if not callback:
            return
        key = key or stage
        now = time.monotonic()
        with notice_lock:
            if now-notice_times.get(key, -float("inf")) < 30:
                notice_suppressed[key] = notice_suppressed.get(key, 0)+1
                return
            count = notice_suppressed.pop(key, 0)
            notice_times[key] = now
        callback(ProgressEvent(stage, message + (f" ({count:,} similar notices suppressed; see Errors.)" if count else "")))

    def on_retry(attempt: int, total_attempts: int, reason: str, wait_seconds: float) -> None:
        if callback:
            rate_limited = "all Wayback requests paused" in reason
            stage = "rate_limit" if rate_limited else "download_retry"
            if rate_limited:
                limit = f"/{total_attempts}" if total_attempts else ""
                message = f"{reason}. Shared pause {attempt}{limit} for {wait_seconds:.1f}s; one recovery probe will run next…"
            else:
                message = f"{reason}. Retry {attempt}/{total_attempts} in {wait_seconds:.1f}s…"
            notice(stage, message)

    def on_network_notice(message):
        # Refusal notices are already coalesced by backend in the transport.
        # Do not suppress them again by a generic network-stage key.
        if callback and "was refused during connection setup" in message:
            callback(ProgressEvent("network", message))
        else:
            notice("network", message, key=("network", message))

    from .session import acquisition_client
    # Settings may change between explicit operations, never between retries
    # within one operation. The full transport key prevents incompatible reuse.
    client_key = (config.workers, config.download_delay, config.retries,
                  config.connect_timeout, config.read_timeout, config.user_agent,
                  json.dumps(config.network.to_payload(), sort_keys=True),
                  config.rate_limit_attempts, config.rate_limit_max_wait)
    client, owns_client = acquisition_client(client_key, lambda: HttpClient(
        limiter,
        1 if config.network.persistent_retries else config.retries,
        max(config.connect_timeout, config.read_timeout),
        config.user_agent,
        stop_event,
        retry_callback=on_retry,
        connect_timeout=config.connect_timeout,
        read_timeout=config.read_timeout,
        pool_size=config.workers,
        host_gate=host_gate,
        rate_limit_attempts=config.rate_limit_attempts,
        rate_limit_max_wait=config.rate_limit_max_wait,
        network_backend=config.network.normalized().backend,
        trust_environment=config.network.normalized().trust_environment,
        coordinated_connection_recovery=config.network.coordinated_connection_recovery,
        connection_failure_threshold=config.network.connection_failure_pause_threshold,
        connection_retry_seconds=config.network.connection_retry_seconds,
        network_callback=on_network_notice if callback else None,
        response_callback=diagnostics.response,
    ))
    client.response_callback = diagnostics.response
    client.retry_callback = on_retry
    # Alternate/non-streaming clients need not expose transport observability.
    # Missing telemetry must not prevent committing already acquired evidence.
    observed_host_gate = getattr(client, "host_gate", None)
    # The network pool should retain validated bytes, not burn connection slots
    # on HTML parsing and keyword matching. A separate local scanner commits
    # score-zero coverage and matches with its own WAL connection.
    # SQLite WAL allows concurrent readers, but only one writer.  Guard the
    # two owner threads' short write transactions; a busy scanner must not
    # abort a multi-day acquisition or force another network retrieval.
    scanner_wakeup = threading.Event()
    scanner_finish = threading.Event()
    scanner_failures: list[BaseException] = []
    scanner_thread = None
    if jobs and not acquire_only:
        # Reconcile legacy gaps on the local scanner while network work starts.
        # Share its completed proof with the owner across tiny recovery batches.
        from ..scanning.pending import reconciliation_done, mark_reconciled
        needs_reconciliation = not reconciliation_done(database, config)
        reconciliation_finished = []

        def local_scanner() -> None:
            from ..scanning.pending import scan_pending_saved, _reconcile_legacy_pending
            from ..database.connection import DATABASE_NAME
            connection = sqlite3.connect(config.output_dir / DATABASE_NAME, timeout=60)
            connection.row_factory = sqlite3.Row
            try:
                connection.execute("PRAGMA journal_mode=WAL")
                connection.execute("PRAGMA foreign_keys=ON")
                connection.execute("PRAGMA recursive_triggers=ON")
                connection.execute("PRAGMA busy_timeout=1500")
                connection.execute("PRAGMA temp_store=FILE")
                # Reuse common small selections without caching an unbounded inventory.
                scope_for = lru_cache(maxsize=16)(config.for_target)
                if needs_reconciliation:
                    _reconcile_legacy_pending(connection, config, stop_event, database_write_lock)
                    reconciliation_finished.append(True)
                backfill_pending = backfill is not None
                while not stop_event.is_set():
                    scanner_wakeup.wait(2.0)
                    scanner_wakeup.clear()
                    for target in config.targets:
                        if stop_event.is_set():
                            break
                        # Bounded per-document bytes and CPU-side worker count;
                        # do not multiply network worker thread count here.
                        scan_pending_saved(connection, scope_for(target), jobs,
                            stop_event, callback, workers=max(1, min(4, (os.cpu_count() or 2)//2)),
                            write_lock=database_write_lock,
                            reconcile_legacy=False)
                    if backfill_pending and not stop_event.is_set():
                        backfill(connection, database_write_lock)
                        backfill_pending = False
                    if scanner_finish.is_set():
                        break
            except Stopped:
                pass
            except BaseException as exc:
                scanner_failures.append(exc)
            finally:
                connection.close()
        scanner_thread = threading.Thread(target=copy_context().run, args=(local_scanner,),
                         name="archive-scout-local-scan-supervisor", daemon=False)
        scanner_thread.start()
        scanner_wakeup.set()
    completed = matched = failures = saved_this_pass = 0
    held_failures = oversized_failures = 0
    unavailable_failures = 0
    stage_stats = {"network_and_pacing_seconds": 0.0,
                   "file_fsync_publish_seconds": 0.0,
                   "database_commit_seconds": 0.0,
                   "samples": 0}
    stage_samples = {"network_and_pacing_seconds": 0, "file_fsync_publish_seconds": 0}
    admission_busy = {"retries": 0, "seconds": 0.0}
    batch_phase = "acquiring"
    cleanup_started = None
    batch_failure = None
    owner_timings = {name: {'seconds': 0.0, 'maximum': 0.0, 'samples': 0}
                     for name in ('outcome', 'refill', 'callback', 'completed_wait')}
    finished_at = {}
    active_turns = {}
    finished_lock = threading.Lock()
    worker_tasks_started = network_turns_started = 0
    cancelled_before_request = cancelled_after_request = 0
    retry_backlog = RetryBacklogSampler(database, active_scope=progressive and config.network.persistent_retries)

    def observe_owner(name, seconds):
        timing = owner_timings[name]
        timing['seconds'] += seconds
        timing['maximum'] = max(timing['maximum'], seconds)
        timing['samples'] += 1

    configured_turn_seconds = config.connect_timeout + config.read_timeout
    retry_budget = max(TEXT_RETRY_TURN_SECONDS, configured_turn_seconds) if (
        config.connect_timeout > 30 or config.read_timeout > 180) else TEXT_RETRY_TURN_SECONDS
    turn_seconds = min(configured_turn_seconds, retry_budget if capture_ids else TEXT_FIRST_TURN_SECONDS)
    transport = getattr(client, "transport", None)
    streamed = (isinstance(transport, ResilientTransport)
                and getattr(type(client).get, "__module__", "") == "archive_scout.cdx.client")
    if streamed:
        transport.replay_route_recovery = config.network.persistent_retries
        transport.bind_replay_endpoint(REPLAY_URL)

    def measured_fetch(row):
        nonlocal worker_tasks_started, network_turns_started
        turn = None
        with finished_lock:
            worker_tasks_started += 1
        try:
            if stop_event.is_set():
                error = Stopped()
                error.request_not_started = True
                raise error
            if streamed:
                turn = ReplayTurn(turn_seconds, pause_monitor=diagnostics.pause_monitor,
                                  turn_id=row['turn_id'], route_permit=row.get('_route_permit'))
                with finished_lock:
                    active_turns[int(row['id'])] = turn
                token = replay_turn.set(turn)
                try:
                    result = fetch_retain_streamed(row, config, client)
                finally:
                    replay_turn.reset(token)
            else:
                result = fetch_parse_scan(row, config, jobs, client,
                    False if scanner_thread is not None else not acquire_only)
            result['turn_id'] = row['turn_id']
            return result
        except BaseException as exc:
            # Keep correlation across HttpClient wrappers and validation errors.
            exc.turn_id = row['turn_id']
            if turn is not None:
                exc.request_not_started = turn.physical_request_calls == 0
                exc.physical_request_calls = turn.physical_request_calls
                exc.response_headers_received = turn.response_headers_received
                # A whole-turn fact takes precedence over an unsent inner
                # failure if an earlier backend/hop may already have sent.
                exc.proven_no_request_sent = turn.proven_no_request_sent
            raise
        finally:
            with finished_lock:
                active_turns.pop(int(row['id']), None)
                network_turns_started += int(turn is not None and turn.physical_request_calls > 0)
                finished_at[int(row['id'])] = time.monotonic()

    started = time.monotonic()
    max_inflight = config.workers
    last_completion = time.monotonic()
    last_stall_message = time.monotonic()
    from .session import AcquisitionExecutor
    keep_awake = SystemAwakeRequest(config.network.keep_system_awake)
    logical_admitted = logical_outcomes = pause_interruptions = unsent_refunds = 0
    try:
        keep_awake.start()
        executor, owns_executor = acquisition_client(('text_workers', id(database), config.workers),
            lambda: AcquisitionExecutor(max_workers=config.workers, thread_name_prefix='archive-scout'))
        with (executor if owns_executor else nullcontext(executor)) as pool:
            futures: dict[concurrent.futures.Future, sqlite3.Row] = {}

            parked: deque[sqlite3.Row] = deque()
            fresh_remaining = bool(initial_queue_size) if progressive else initial_queue_size
            dispatch_wait_seconds = 0.0
            dispatch_deferrals = 0
            idle_wait_started = None
            dispatch_suspended = False

            def dispatch_capacity():
                if streamed:
                    # Start a persistent pass with one real capture. Keep all
                    # other identities pending until the first outcome.
                    limit = 1 if wait_for_service and not completed else max_inflight
                    return transport.dispatch_slots(client.host_gate.dispatch_slots(limit))
                return max_inflight

            def batch_metrics() -> dict:
                # Called only at the existing 30-second health interval and
                # final summary. No new per-capture I/O, queue or sampling task.
                samples = stage_stats['samples']
                now = time.monotonic()
                transport_health = (client.transport.snapshot()
                    if isinstance(getattr(client, "transport", None), ResilientTransport) else {})
                host_slots = client.host_gate.dispatch_slots(max_inflight) if streamed else max_inflight
                with finished_lock:
                    actual_network_turns = network_turns_started + sum(
                        turn.physical_request_calls > 0 for turn in active_turns.values())
                try:
                    # Transactional dashboard counters are bounded by state,
                    # not project size, and only read on periodic health samples.
                    project_states = dict(database.execute(
                        "SELECT state,SUM(n) FROM dashboard_capture_counts GROUP BY state"))
                except sqlite3.Error:
                    project_states = None
                return {
                    'project_capture_states':project_states,
                    **diagnostics.save_metrics(),
                    'transport': transport_health,
                    **meter.metrics(),
                    'scope_total': cumulative_total, 'scope_retained': retained,
                    'scope_excluded': excluded, 'scope_unavailable': unavailable,
                    'host_gate': observed_host_gate.snapshot() if observed_host_gate is not None else {},
                    'dispatch_slots': transport.dispatch_slots(host_slots) if streamed else max_inflight,
                    'host_dispatch_slots': host_slots,
                    'configured_workers': config.workers,
                    'permitted_worker_ceiling': transport.dispatch_slots(host_slots) if streamed else max_inflight,
                    'worker_tasks_started': worker_tasks_started,
                    'logical_turns_with_network_calls': actual_network_turns,
                    'cancelled_before_request': cancelled_before_request,
                    'cancelled_after_request': cancelled_after_request,
                    'retry_backlog': retry_backlog.snapshot(force=batch_phase != 'acquiring'),
                    'connection_notices_suppressed_since_notice': notice_suppressed.get('connection',0),
                    'download_delay_seconds': config.download_delay,
                    'queued_running_tasks': len(futures),
                    'running_tasks': sum(f.running() for f in futures),
                    'completed_waiting_owner': sum(f.done() for f in futures),
                    'scanner_active': scanner_thread is not None and scanner_thread.is_alive(),
                    'queue_preparation_seconds': queue_preparation_seconds,
                    'queue_window_seconds': window_ready_seconds,
                    'progress_count_seconds': count_seconds,
                    'initial_queue_size': initial_queue_size,
                    'active_replay_budget_seconds': turn_seconds if streamed else None,
                    'shared_dispatch_wait_seconds': dispatch_wait_seconds + (
                        now-idle_wait_started if idle_wait_started is not None else 0.0),
                    'dispatch_deferrals_before_request': dispatch_deferrals,
                    'parked_captures': len(parked),
                    'buffered_fresh_captures': len(fresh_rows),
                    'fresh_cursor_open': bool(fresh_remaining),
                    'batch_attempts_completed': completed,
                    'batch_attempts_admitted': total,  # legacy queue estimate, retained for compatibility
                    'logical_attempts_admitted': logical_admitted,
                    'logical_attempt_outcomes': logical_outcomes,
                    'logical_attempts_outstanding': logical_admitted-logical_outcomes,
                    'process_pause_interruptions': pause_interruptions,
                    'proven_unsent_attempt_refunds': unsent_refunds,
                    'keep_system_awake': keep_awake.snapshot(),
                    'database_admission_busy': dict(admission_busy),
                    'batch_phase': batch_phase,
                    'cleanup_seconds': time.monotonic()-cleanup_started if cleanup_started is not None else 0.0,
                    'batch_failure': {'type': type(batch_failure).__name__,
                        'sqlite_errorcode': getattr(batch_failure, 'sqlite_errorcode', None)} if batch_failure else None,
                    'committed_samples': samples,
                    'avg_owner_commit_seconds': stage_stats['database_commit_seconds']/samples if samples else None,
                    'avg_payload_publication_seconds': (stage_stats['file_fsync_publish_seconds']
                        / stage_samples['file_fsync_publish_seconds'] if stage_samples['file_fsync_publish_seconds'] else None),
                    'avg_acquisition_seconds': (stage_stats['network_and_pacing_seconds']
                        / stage_samples['network_and_pacing_seconds'] if stage_samples['network_and_pacing_seconds'] else None),
                    'owner_stages': {name: {'mean_seconds': value['seconds'] / max(1, value['samples']),
                                            'max_seconds': value['maximum']}
                                     for name, value in owner_timings.items()},
                }

            def publish_progress(*, force=False, state=None):
                now = time.monotonic()
                if not force and now-meter.last_emit < 5:
                    return
                if state is None:
                    gate = observed_host_gate.snapshot() if observed_host_gate is not None else {}
                    if gate.get('remaining_pause', 0) > 0:
                        state = f"Cooling down ({gate['remaining_pause']:.0f}s)"
                        # Do not treat a countdown tick as a state transition.
                        if not force and meter.last_state and meter.last_state.startswith("Cooling down") and now-meter.last_emit < 5:
                            return
                    elif gate.get('probe_required') or gate.get('recovery_probe') or (streamed and client.host_gate.dispatch_slots(max_inflight) < max_inflight):
                        state = "Recovering"
                    elif not futures and (fresh_remaining or parked):
                        state = "Waiting"
                    else:
                        state = "Acquiring"
                if not force and state == meter.last_state and now-meter.last_emit < 5:
                    return
                saved_rate = diagnostics.save_metrics()['recent_saves_per_second']
                event = meter.event(retained, excluded, unavailable, cumulative_total,
                    state=state, selected=bool(capture_ids), force=force, detail={
                    "matched": matched, "failures": failures, "rolling_save_rate_30s": saved_rate,
                    "invocation_save_rate": saved_this_pass/max(.001, now-started),
                    "new_saves": saved_this_pass, "operation_new_saves": diagnostics.phase_saved_base+saved_this_pass,
                    "attempt_outcomes": completed, "attempt_errors": failures,
                    "unavailable_outcomes": unavailable_failures, "initial_queue_size": initial_queue_size,
                    "admitted_attempts": total, "queue_preparation_seconds": queue_preparation_seconds,
                    "operation_save_rate": saved_this_pass/max(.001, now-operation_started),
                    "timing_samples": stage_stats["samples"],
                    "avg_acquisition_seconds": stage_stats["network_and_pacing_seconds"]/max(1,stage_stats["samples"]),
                    "avg_fsync_publish_seconds": stage_stats["file_fsync_publish_seconds"]/max(1,stage_stats["samples"]),
                    "avg_database_commit_seconds": stage_stats["database_commit_seconds"]/max(1,stage_stats["samples"]),
                })
                if event and callback:
                    callback(event)
            diagnostics.batch_metrics = batch_metrics
            diagnostics.watchdog.start()
    
            fresh_admitted = 0
            retry_poll_at = 0.0
            due_window = RetryWindow()

            def submit_available() -> None:
                nonlocal fresh_admitted, fresh_remaining, total, excluded, retry_poll_at, logical_admitted
                slots = dispatch_capacity() - len(futures)
                if slots <= 0:
                    return
                reservations = deque(transport.reserve_replay_slots(
                    slots, client.host_gate.dispatch_slots(max_inflight))) if streamed else deque()
                if streamed and transport.replay_route_recovery:
                    slots = len(reservations)
                    if not slots:
                        return
                try:
                    busy_timeout = int(database.execute("PRAGMA busy_timeout").fetchone()[0])
                    database.execute("PRAGMA busy_timeout=250")
                    admission_started = time.monotonic()
                    busy_attempts = 0
                    try:
                        while True:
                            rows: list[sqlite3.Row] = []
                            try:
                                if stop_event.is_set():
                                    raise Stopped
                                if progressive and fresh_remaining and not fresh_rows and not parked:
                                    window = next(row_iter, None)
                                    if window is None:
                                        fresh_remaining = False
                                    else:
                                        candidates, skipped = window
                                        fresh_rows.extend(candidates)
                                        excluded += skipped
                                        total += len(candidates)
                                if (progressive and config.network.persistent_retries
                                        and fresh_admitted + slots >= 8 and time.monotonic() >= retry_poll_at):
                                    due_window.fill(database, time.time())
                                with database_write_lock, database:
                                    database.execute("BEGIN IMMEDIATE")
                                    for _ in range(slots):
                                        if stop_event.is_set():
                                            raise Stopped
                                        if parked:
                                            rows.append(parked.popleft())
                                            continue
                                        retry_row = None
                                        # Interleave one due retry after each bounded block of
                                        # fresh work. Read only indexed SQLite eligibility; do
                                        # not rebuild the complete acquisition queue or pool.
                                        if (config.network.persistent_retries and fresh_admitted >= 8
                                                and not capture_ids and time.monotonic() >= retry_poll_at):
                                            retry_row = due_window.claim(database, time.time())
                                            fresh_admitted = 0
                                            if retry_row is None and not due_window.ready and due_window.after[0] < 0:
                                                retry_poll_at = time.monotonic() + 2.0
                                        if retry_row is not None:
                                            if any(item["id"] == retry_row["id"] for item in rows):
                                                continue
                                            rows.append(retry_row)
                                            total += 1  # an additional logical turn, not a new capture identity
                                            continue
                                        if not fresh_remaining:
                                            break
                                        if progressive:
                                            if not fresh_rows:
                                                break
                                            row = fresh_rows.popleft()
                                        else:
                                            try:
                                                row = next(row_iter)
                                            except StopIteration:
                                                fresh_remaining = 0
                                                break
                                            fresh_remaining -= 1
                                        fresh_admitted += int(row['state'] != 'error')
                                        rows.append(row)
                                    if rows:
                                        ids = [int(row['id']) for row in rows]
                                        fields = ','.join('?' for _ in ids)
                                        current = {int(row['id']): row for row in database.execute(f"""
                                            SELECT c.*, CASE WHEN c.state='error' THEN {text_unavailable()}
                                                ELSE 0 END AS was_unavailable, CASE WHEN c.state='error' THEN COALESCE((
                                                SELECT CASE
                                                    WHEN s.last_category!='identity_replay_unverified'
                                                    AND NOT EXISTS (SELECT 1 FROM errors e INDEXED BY errors_capture_lookup_idx
                                                        WHERE e.capture_id=c.id AND e.operation='download'
                                                        AND e.category='identity_replay_unverified') THEN 'identity'
                                                    WHEN s.last_category!='alternate_replay_unverified'
                                                    AND NOT EXISTS (SELECT 1 FROM errors e INDEXED BY errors_capture_lookup_idx
                                                        WHERE e.capture_id=c.id AND e.operation='download'
                                                        AND e.category='alternate_replay_unverified') THEN 'alternate'
                                                    ELSE '' END FROM text_retry_schedule s WHERE s.capture_id=c.id
                                                AND s.last_category IN ('incomplete_representation',
                                                    'payload_digest_mismatch','content_encoding_mismatch',
                                                    'identity_replay_unverified','alternate_replay_unverified')
                                            ), '') ELSE '' END AS replay_retry_variant
                                            FROM captures c WHERE c.id IN ("""+fields+""")
                                            AND c.state IN ('pending','error')""" + (
                                                " AND (c.state!='error' OR " + automatic_retry_allowed() + ")"
                                                if not capture_ids else ""), ids)}
                                        database.executemany("DELETE FROM archive_scout_download_queue WHERE id=?",
                                                            ((cid,) for cid in ids))
                                        if config.network.persistent_retries and not capture_ids:
                                            database.executemany("DELETE FROM archive_scout_ready_retries WHERE capture_id=?",
                                                                ((cid,) for cid in ids))
                                        rows = [current[cid] for cid in ids if cid in current]
                                        database.executemany(
                                            "UPDATE captures SET state='downloading',download_attempts=download_attempts+1,updated_at=? WHERE id=?",
                                            ((utc_now(), int(row['id'])) for row in rows))
                                break
                            except sqlite3.OperationalError as exc:
                                from ..scanning.pending import _sqlite_write_busy
                                if not _sqlite_write_busy(exc):
                                    raise
                                database.rollback()
                                parked.extendleft(reversed(rows))
                                # A writer rollback must not retain endpoint
                                # credits while sleeping and block other owners.
                                for reservation in reservations:
                                    transport.release_replay_slot(reservation)
                                reservations.clear()
                                busy_attempts += 1
                                admission_busy['retries'] += 1
                                if callback and (busy_attempts == 1 or busy_attempts % 20 == 0):
                                    callback(ProgressEvent('database_wait',
                                        'SQLite writer busy; unstarted captures retained while queue admission retries.',
                                        detail={'sqlite_errorcode': getattr(exc, 'sqlite_errorcode', None)}))
                                if stop_event.wait(min(.5, .05 * busy_attempts)):
                                    raise Stopped
                                if streamed and transport.replay_route_recovery:
                                    slots = dispatch_capacity() - len(futures)
                                    reservations.extend(transport.reserve_replay_slots(
                                        slots, client.host_gate.dispatch_slots(max_inflight)))
                                    slots = len(reservations)
                                    if not slots:
                                        return
                    finally:
                        if busy_attempts:
                            admission_busy['seconds'] += time.monotonic() - admission_started
                        database.execute(f"PRAGMA busy_timeout={busy_timeout}")
                    for row_index, current_row in enumerate(rows):
                        row = dict(current_row)
                        row['turn_id'] = uuid4().hex
                        if reservations:
                            row['_route_permit'] = reservations[0]
                        try:
                            future = pool.submit(measured_fetch, row)
                        except BaseException:
                            # SQL has committed, but these rows never reached
                            # the executor. Restore only those known unsent
                            # claims; already accepted futures must still drain.
                            with database_write_lock, database:
                                database.executemany("""UPDATE captures SET state=?,download_attempts=?,updated_at=?
                                    WHERE id=? AND state='downloading' AND download_attempts=?""",
                                    ((pending['state'], pending['download_attempts'], utc_now(),
                                      pending['id'], pending['download_attempts']+1)
                                     for pending in rows[row_index:]))
                            raise
                        if reservations:
                            reservations.popleft()
                        futures[future] = row
                        logical_admitted += 1
                        diagnostics.admitted(row)

                finally:
                    for reservation in reservations:
                        transport.release_replay_slot(reservation)

            stopping = False
            admission_failure = None
            while futures or fresh_remaining or parked:
                diagnostics.watchdog.beat('queue admission')
                if scanner_failures:
                    raise RuntimeError("background scanner failed; acquisition paused with retained bodies recoverable") from scanner_failures[0]
                if stop_event.is_set():
                    stopping = True
                    for pending in futures:
                        pending.cancel()
                    if not futures:
                        break
                if (streamed and not dispatch_suspended and config.rate_limit_max_wait > 0
                        and (fresh_remaining or parked)
                        and client.host_gate.remaining() > config.rate_limit_max_wait
                        and not (wait_for_service and client.host_gate.snapshot()["reason"] == "HTTP 429")):
                    dispatch_suspended = True
                    if callback:
                        callback(ProgressEvent("download_incomplete",
                            "Server cooldown exceeds the configured wait limit. Unstarted captures remain queued for resume.",
                            detail={"retain_notice": True}))
                if not (dispatch_suspended or stopping):
                    refill_started = time.monotonic()
                    try:
                        submit_available()
                    except Stopped:
                        stopping = True
                        stop_event.set()
                        for pending in futures:
                            pending.cancel()
                    except Exception as exc:
                        admission_failure = exc
                        stopping = True
                        stop_event.set()
                        for pending in futures:
                            pending.cancel()
                    observe_owner('refill', time.monotonic() - refill_started)
                if not futures and (dispatch_suspended or stopping):
                    break
                if not futures and (fresh_remaining or parked):
                    if progressive and fresh_remaining and not fresh_rows and not parked and dispatch_capacity() > 0:
                        continue
                    if idle_wait_started is None:
                        idle_wait_started = time.monotonic()
                    # There is no network work to poll during a long embargo.
                    # The local scan supervisor and Stop remain independent.
                    pause = client.host_gate.remaining() if streamed else 0.0
                    if stop_event.wait(min(5.0, pause) if pause > 0 else 0.25):
                        raise Stopped
                    done = set()
                else:
                    if idle_wait_started is not None:
                        dispatch_wait_seconds += time.monotonic()-idle_wait_started
                        idle_wait_started = None
                    if not futures:
                        break
                    done, _ = concurrent.futures.wait(futures, timeout=5.0,
                                                      return_when=concurrent.futures.FIRST_COMPLETED)
                if not done:
                    now = time.monotonic()
                    publish_progress()
                    diagnostics.summary(saved_this_pass)
                    if callback and now-last_completion >= 30.0 and now-last_stall_message >= 30.0:
                        notice("acquisition_stall", f"No completed text requests for {now-last_completion:.0f}s; "
                               f"{len(futures)} in-flight. See Diagnostics for dispatch and transport details.")
                        last_stall_message = now
                    continue
                last_completion = time.monotonic()
                for future in done:
                    diagnostics.watchdog.beat('outcome processing')
                    row = futures.pop(future)
                    if row.get('_route_permit') is not None:
                        transport.release_replay_slot(row['_route_permit'])
                    outcome_started = time.monotonic()
                    with finished_lock:
                        finished = finished_at.pop(int(row['id']), outcome_started)
                    observe_owner('completed_wait', max(0.0, outcome_started - finished))
                    logical_outcomes += 1
                    outcome_state = None
                    outcome_kind = None
                    retained_after_failure = None
                    try:
                        result = future.result()
                        try:
                            commit_started = time.monotonic()
                            with database_write_lock:
                                save_success(database, result)
                            stage_stats["samples"] += 1
                            stage_stats["database_commit_seconds"] += time.monotonic()-commit_started
                            for stage in ("network_and_pacing_seconds", "file_fsync_publish_seconds"):
                                if stage in result:
                                    stage_stats[stage] += float(result[stage])
                                    stage_samples[stage] += 1
                        except Exception:
                            # Publish rescue state and its scan error together
                            # in the outer handler. A scanner must not race a
                            # later error write that downgrades a proven body.
                            path = Path(result.get("path", ""))
                            if path.is_file() and path.stat().st_size == result.get("bytes_saved"):
                                retained_after_failure = result
                            raise
                        saved_this_pass += 1
                        meter.validated_saves += 1
                        outcome_state = 'downloaded_unscanned'
                        if scanner_thread is not None:
                            scanner_wakeup.set()
                        diagnostics.saved(row, result.get('replay_retry_variant'), backend=result.get('backend'))
                        if "analyses" in result:
                            matched += int(any(
                                int(analysis.get("score") or 0) >= config.minimum_score
                                and not analysis.get("excluded") and not analysis.get("required_missing")
                                for analysis in result["analyses"].values()
                            ))
                    except ReplayDispatchDeferred:
                        with database_write_lock, database:
                            database.execute("""UPDATE captures SET state=?,download_attempts=?,updated_at=?
                                WHERE id=? AND state='downloading' AND download_attempts=?""",
                                (row['state'], row['download_attempts'], utc_now(), row['id'], row['download_attempts']+1))
                        parked.append(row)
                        dispatch_deferrals += 1
                        continue
                    except ReplayPauseInterrupted as exc:
                        # Revert only this owner's charged admission. A recorded
                        # observation gap is not capture failure evidence. Keep
                        # earlier errors/schedules and raw backend diagnostics.
                        with database_write_lock, database:
                            database.execute("""UPDATE captures SET state=?,download_attempts=?,updated_at=?
                                WHERE id=? AND state='downloading' AND download_attempts=?""",
                                (row['state'], row['download_attempts'], utc_now(), row['id'],
                                 row['download_attempts']+1))
                        diagnostics.interruption(row, exc)
                        pause_interruptions += 1
                        parked.append(row)
                        continue
                    except NonTextResponse as exc:
                        outcome_state = 'skipped'
                        outcome_kind = 'non_text_skip'
                        diagnostics.capture_outcome(row, 'routed_non_text')
                        with database_write_lock, database:
                            database.execute("UPDATE captures SET state='skipped',updated_at=? WHERE id=?", (utc_now(),row["id"]))
                            database.execute(
                                """INSERT INTO capture_routing(capture_id,resource_class,evidence,confident,routing,updated_at)
                                   VALUES(?,?,?,?,?,?) ON CONFLICT(capture_id) DO UPDATE SET
                                   resource_class=excluded.resource_class,evidence=excluded.evidence,
                                   confident=excluded.confident,routing=excluded.routing,updated_at=excluded.updated_at""",
                                (row["id"], exc.resource_class,exc.reason,1,
                                 ("deferred_to_media" if config.media.enabled and exc.resource_class in {"image","video"}
                                  else "unsupported_non_text" if config.media.enabled else "skipped_non_text"),utc_now()),
                            )
                            if config.media.enabled and exc.resource_class in {"image","video"}:
                                from ..media.indexer import media_query_signature
                                from ..media.extensions import extension_from_url
                                from ..database.repositories import get_or_create_media_target, upsert_media_captures
                                if deferred_media_signature is None:
                                    deferred_media_signature = media_query_signature(config)
                                target = get_or_create_media_target(database, "__deferred_text_replay__")
                                suffix = extension_from_url(str(row["original_url"]))
                                # Preserve the URL's real suffix (or absence
                                # of one); a fallback .mp4/.png would invent
                                # format identity for opaque historical bytes.
                                upsert_media_captures(
                                    database,[({"original": row["original_url"],"timestamp":row["timestamp"],
                                               "mimetype":exc.content_type,"statuscode":row["statuscode"],
                                               "digest":row["digest"],"length":row["length"]},
                                               exc.resource_class,suffix)], target,
                                    deferred_media_signature,source_type="text_replay_deferred",
                                )
                    except RateLimitDeferred as exc:
                        category = 'rate_limit' if exc.status == 429 else 'http_server_error'
                        # A finite per-request rate-limit wait budget is not
                        # an explicit user Stop. Preserve the URL as due later;
                        # let independent local scans and permitted work continue.
                        failures += 1
                        diagnostics.failure(row, category, exc)
                        with database_write_lock, database:
                            database.execute("UPDATE captures SET state='error',updated_at=? WHERE id=?",
                                (utc_now(), row["id"]))
                            record_error(database, "download", category, repr(exc),
                                capture_id=int(row["id"]), http_status=getattr(exc,"status",429), retryable=True)
                            record_failure(database, int(row["id"]), category,
                                getattr(exc,"status",429), True,
                                # The host delay is already an absolute lower bound.
                                # Exponentiating it again stalls a repeatedly rejected tail URL.
                                config.network.retry_base_seconds,
                                config.network.retry_max_seconds,
                                not_before=(float(exc.not_before_epoch) if getattr(exc, 'not_before_epoch', None) is not None
                                            else time.time()+float(getattr(exc, "waited", 0) or 0)), stage_ready=not progressive)
                        notice("rate_limit", f"HTTP {exc.status}. Shared pause {client.host_gate.remaining():.0f}s. "
                               "Capture checkpointed; local scanning continues.", key=f"http-{exc.status}")
                    except (Stopped, concurrent.futures.CancelledError) as exc:
                        # Stop cancels admission, not owner accounting. Drain
                        # completed results and their receipts before returning.
                        # Never refund an ambiguous or already answered call.
                        refund = (future.cancelled() or getattr(exc, 'request_not_started', False) is True
                                  or getattr(exc, 'proven_no_request_sent', False) is True)
                        with database_write_lock, database:
                            database.execute("""UPDATE captures SET state=?,download_attempts=?,updated_at=?
                                WHERE id=? AND state='downloading' AND download_attempts=?""",
                                (row['state'], row['download_attempts'] + int(not refund), utc_now(),
                                 row['id'], row['download_attempts']+1))
                        cancelled_before_request += int(refund)
                        cancelled_after_request += int(not refund)
                        diagnostics.capture_outcome(row,
                            'cancelled_before_request' if refund else 'cancelled_after_request', exc)
                        stopping = True
                        stop_event.set()
                        continue
                    except RedirectPolicyError as exc:
                        if exc.category != "redirect_skipped":
                            # Live/unapproved destinations remain explicit
                            # errors when following archived redirects is on.
                            with database_write_lock, database:
                                database.execute("UPDATE captures SET state='error',final_url=?,updated_at=? WHERE id=?",
                                    (exc.destination, utc_now(), row["id"]))
                                record_error(database, "download", exc.category, str(exc),
                                             capture_id=int(row["id"]), retryable=False)
                                database.execute("UPDATE capture_routing SET routing='failed_redirect_policy',updated_at=? WHERE capture_id=?",
                                                 (utc_now(), row["id"]))
                                record_failure(database,int(row['id']),exc.category,None,False,
                                    config.network.retry_base_seconds,config.network.retry_max_seconds)
                            failures += 1
                            held_failures += 1
                            diagnostics.failure(row, exc.category, exc)
                        else:
                            outcome_state = 'skipped'
                            outcome_kind = 'redirect_skip'
                            diagnostics.capture_outcome(row, exc.category, exc)
                            with database_write_lock, database:
                                database.execute("UPDATE captures SET state='skipped',final_url=?,updated_at=? WHERE id=?",
                                    (exc.destination, utc_now(), row["id"]))
                                database.execute("UPDATE capture_routing SET routing='skipped_redirect_policy',updated_at=? WHERE capture_id=?",
                                    (utc_now(), row["id"]))
                                clear_retry(database, int(row["id"]))
                                resolve_errors(database, capture_id=int(row["id"]), operations=("download",))
                            # Individual redirects remain in the structured error timeline.
                    except Exception as exc:
                        if _storage_full(exc):
                            for pending in futures:
                                pending.cancel()
                            if callback:
                                callback(ProgressEvent("storage_full", "Storage full: stopped new acquisition; saved project checkpoints remain resumable."))
                            raise StorageFullError("storage full while retaining a capture or committing its results") from exc
                        failures += 1
                        if isinstance(exc, RedirectPolicyError):
                            category, status, retryable = exc.category, None, False
                        else:
                            category, status, retryable = classify_exception(exc)
                        if retained_after_failure is not None:
                            category, status, retryable = 'scan_commit_failure', retained_after_failure['http_status'], True
                        if not retryable:
                            held_failures += 1
                            oversized_failures += int(category=='oversized_response')
                            from .outcomes import UNAVAILABLE_CATEGORIES
                            unavailable_failures += int(category in UNAVAILABLE_CATEGORIES)
                        issue_message = site_issue_message(
                            category, str(row["original_url"]), "text download", status
                        )
                        with database_write_lock, database:
                            if getattr(exc, 'proven_no_request_sent', False) is True and retained_after_failure is None:
                                # This proof is supplied by the transport for
                                # setup failures before any request/response.
                                # Keep connection history and bounded retry
                                # scheduling; only the capture-attempt debit is
                                # refunded. Ambiguous failures remain charged.
                                refunded = database.execute("""UPDATE captures SET download_attempts=?
                                    WHERE id=? AND state='downloading' AND download_attempts=?""",
                                    (row['download_attempts'], row['id'], row['download_attempts']+1))
                                unsent_refunds += refunded.rowcount
                            if retained_after_failure is not None:
                                _save_payload_evidence(database, retained_after_failure)
                                database.execute("""UPDATE captures SET state='downloaded_unscanned',
                                    bytes_saved=?,http_status=?,final_url=?,updated_at=? WHERE id=?""",
                                    (retained_after_failure['bytes_saved'],status,retained_after_failure['final_url'],utc_now(),row['id']))
                            database.execute(
                                """UPDATE captures SET state='error',http_status=?,
                                   final_url=COALESCE(?,final_url),updated_at=?
                                   WHERE id=? AND state!='downloaded_unscanned'""",
                                (status, getattr(exc, "destination", None), utc_now(), row["id"]),
                            )
                            database.execute(
                                """UPDATE capture_routing SET routing='failed',updated_at=?
                                   WHERE capture_id=? AND (SELECT state FROM captures WHERE id=capture_id)!='downloaded_unscanned'""",
                                (utc_now(), row["id"]),
                            )
                            record_error(
                                database,
                                "scan" if retained_after_failure is not None else "download",
                                category,
                                repr(exc),
                                capture_id=int(row["id"]),
                                http_status=status,
                                retryable=retryable,
                            )
                            if retained_after_failure is not None:
                                clear_retry(database,int(row['id']))
                            else:
                                if record_failure(database, int(row["id"]), category, status, retryable,
                                                  config.network.retry_base_seconds,
                                                  config.network.retry_max_seconds, max_bytes=config.max_file_bytes,
                                                  stage_ready=not progressive):
                                    held_failures += 1
                            if should_surface_site_issue(category):
                                record_site_issue(
                                    database,
                                    host_from_url(str(row["original_url"])),
                                    "text_download",
                                    category,
                                    issue_message,
                                    target=str(row["original_url"]),
                                    http_status=status,
                                )
                        diagnostics.failure(row, category, exc)
                        if should_surface_site_issue(category) and category not in {'missing_capture','robots_blocked','wayback_excluded'}:
                            notice("site_issue", issue_message, key=category)
                        if retained_after_failure is not None:
                            scanner_wakeup.set()
                    completed += 1
                    is_unavailable = 0
                    if outcome_state is None:
                        # Failures can still leave a valid retained checkpoint
                        # when a later parse/commit stage fails. Read one ID,
                        # never recount the project on the acquisition hot path.
                        outcome_state, is_unavailable = database.execute(
                            f"SELECT c.state, {text_unavailable()} FROM captures c WHERE c.id=?",
                            (row['id'],)).fetchone()
                    unavailable += is_unavailable - row['was_unavailable']
                    was_retained = row['state'] in {'downloaded','downloaded_unscanned'}
                    retained += int(outcome_state in {'downloaded','downloaded_unscanned'}) - int(was_retained)
                    excluded += int(outcome_state == 'skipped') - int(row['state'] == 'skipped')
                    terminal = (outcome_kind or 'other_skip') if outcome_state == 'skipped' else (
                        'saved' if outcome_state in {'downloaded','downloaded_unscanned'} else
                        'confirmed_unavailable' if is_unavailable else None)
                    meter.transition(bool(was_retained or row['state'] == 'skipped' or row['was_unavailable']), terminal)
                    observe_owner('outcome', time.monotonic() - outcome_started)
                    callback_started = time.monotonic()
                    publish_progress()
                    diagnostics.summary(saved_this_pass)
                    observe_owner('callback', time.monotonic() - callback_started)
            if admission_failure is not None:
                raise admission_failure
            if stopping or stop_event.is_set():
                raise Stopped
    finally:
        keep_awake.close()
        batch_failure = sys.exc_info()[1]
        if 'futures' in locals() and futures:
            # An unrelated owner error can bypass normal draining. Credits
            # remain occupied until their workers really terminate.
            for future in futures:
                future.cancel()
            concurrent.futures.wait(futures)
            for row in futures.values():
                if row.get('_route_permit') is not None:
                    transport.release_replay_slot(row['_route_permit'])
        batch_phase = "stopped" if isinstance(batch_failure, Stopped) else "failed" if batch_failure else "batch_finished"
        cleanup_started = time.monotonic()
        diagnostics.watchdog.beat('scanner and transport cleanup')
        try:
            # Drain local scans on clean completion, but honor Stop promptly.
            scanner_finish.set()
            scanner_wakeup.set()
            if scanner_thread is not None:
                scanner_thread.join()
            if owns_client:
                client.close()
            if scanner_thread is not None and reconciliation_finished:
                mark_reconciled(database, config)
            if 'publish_progress' in locals():
                publish_progress(force=True,
                    state="Stopped" if isinstance(batch_failure, Stopped) else "Interrupted" if batch_failure else
                    "Batch finished")
            diagnostics.finish_batch(saved_this_pass, force=True, final=owns_diagnostics)
        finally:
            # Cleanup errors must not leave the operational heartbeat running,
            # including when optional diagnostic file output is disabled.
            diagnostics.watchdog.close()
    if callback and held_failures:
        size_detail = (f" {oversized_failures:,} exceeded the configured text size limit "
                       f"({config.max_file_mb:g} MiB); increasing that limit makes them eligible again."
                       if oversized_failures else '')
        callback(ProgressEvent('download_incomplete' if held_failures > unavailable_failures else 'download_summary',
            f"{unavailable_failures:,} capture(s) confirmed unavailable; recorded in Errors without requiring Resume. "
            f"{held_failures-unavailable_failures:,} other held failure(s) remain unfinished."
            + size_detail + " Review Errors for the current reason; size-limit, missing-capture and held representation failures support an explicit selected-error recheck.",
            detail={'held_failures':held_failures,'unavailable_failures':unavailable_failures,
                    'oversized_failures':oversized_failures,'retain_notice':True}))
    if scanner_failures:
        raise RuntimeError("background scanner failed; retained bodies remain recoverable") from scanner_failures[0]
    # Final safeguard catches a small race between the last network commit and
    # the scanner wakeup; it does no work when the background drain succeeded.
    if not acquire_only:
        from ..scanning.pending import scan_pending_saved
        for target in config.targets:
            scan_pending_saved(database,config.for_target(target),jobs,stop_event,callback)
