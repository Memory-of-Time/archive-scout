"""Explicit, local, versioned historical keyword repair. No network work."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from threading import Event
from contextlib import closing

from ..database.connection import DATABASE_NAME, open_database
from ..database.lease import project_lease
from ..database.repositories import keyword_fingerprint, record_error, save_match, upsert_document
from ..utils import utc_now
from ..events import Stopped
from .jobs import ScanJob
from .pending import requeue_processing_failures
from .rescanner import _analyze_saved_document

REPAIR_VERSION = "charset-v2"
REPAIR_BATCH = 16
REPAIR_MAX_BODY_BYTES = 64 * 1024 * 1024


def _repair_job(database, run_id):
    row = database.execute("""
        SELECT r.metadata_json,r.status,k.name,k.rules_json,k.keywords_json
        FROM scan_runs r JOIN keyword_sets k ON k.id=r.keyword_set_id WHERE r.id=?
    """, (run_id,)).fetchone()
    if row is None:
        raise ValueError(f"scan run {run_id} does not exist")
    meta = json.loads(row["metadata_json"] or "{}")
    rules = meta.get("rules") or json.loads(row["rules_json"] or row["keywords_json"] or "[]")
    job = ScanJob.create(run_id, row["name"], rules,
        store_snippets=meta.get("storage_policy", {}).get("store_snippets", True))
    if not job.patterns:
        raise ValueError("historical scan has no reconstructible keyword rules")
    return job, meta


def _preserves_previous(old, analysis):
    # Do not silently replace a previous positive result or erase valid hits.
    # Ambiguous/conflicting reinterpretations require manual review.
    old_hits = json.loads(old["hits_json"] or "{}")
    new_hits = analysis.get("hits") or {}
    old_fields = json.loads(old["fields_json"] or "{}")
    new_fields = analysis.get("hit_fields") or {}
    return (all(set(new_fields.get(k, [])) >= set(v) for k,v in old_fields.items())
            and all(int(new_hits.get(k, 0)) >= int(v) for k, v in old_hits.items())
            and int(round(float(analysis.get("score") or 0))) >= old["score"]
            and not (not old["excluded"] and analysis.get("excluded"))
            and not (not old["required_missing"] and analysis.get("required_missing")))


def repair_historical_run(database, run_id: int, stop_event: Event,
                          *, restart=False, callback=None):
    """Walk only previously evaluated documents for this run, by indexed ID.

    Checkpoint and results commit together. Repeating a completed invocation
    is a no-op. --restart explicitly revisits unresolved/conflicting rows.
    Original files and other scan runs are never rewritten.
    """
    job, meta = _repair_job(database, run_id)
    key = "historical_keyword_repair"
    state = meta.get(key, {})
    fingerprint = keyword_fingerprint(job.rules)
    if state and not restart and state.get("version") == REPAIR_VERSION and state.get("rules_hash") != fingerprint:
        raise ValueError("historical rules changed; explicitly restart only after reviewing the scan definition")
    if restart or state.get("version") != REPAIR_VERSION:
        state = {"version": REPAIR_VERSION, "rules_hash": fingerprint, "cursor": 0,
                 "upper_id": database.execute(
                     "SELECT COALESCE(MAX(document_id),0) FROM document_matches WHERE scan_run_id=?",
                     (run_id,)).fetchone()[0],
                 "examined": 0, "repaired": 0, "unchanged": 0, "unresolved": 0,
                 "new_positive_matches": 0, "status": "running"}
    elif state.get("status") in {"complete", "incomplete"}:
        return state
    scope = f"{REPAIR_VERSION}:run:{run_id}"
    while True:
        if stop_event.is_set():
            raise Stopped
        ids = [r[0] for r in database.execute("""
            SELECT document_id FROM document_matches
            WHERE scan_run_id=? AND document_id>? AND document_id<=?
            ORDER BY document_id LIMIT ?
        """, (run_id, state["cursor"], state["upper_id"], REPAIR_BATCH))]
        if not ids:
            state["status"] = "incomplete" if state["unresolved"] else "complete"
            with database:
                meta[key] = state
                database.execute("UPDATE scan_runs SET metadata_json=? WHERE id=?", (json.dumps(meta), run_id))
                database.execute("""UPDATE scan_runs SET match_count=(SELECT COUNT(*) FROM document_matches
                    WHERE scan_run_id=? AND excluded=0 AND required_missing=0 AND score>=scan_runs.minimum_score)
                    WHERE id=?""", (run_id, run_id))
            return state
        # Bounded page of IDs; materialize at most one body at a time.
        # Work and checkpoint are in a single transaction, under exclusive
        # project lease; a crash rolls back the entire current batch.
        with database:
            for doc_id in ids:
                if stop_event.is_set():
                    raise Stopped
                row = database.execute("""
                    SELECT d.*,c.original_url,c.id AS capture_id,c.query_signature,c.mimetype,c.state,
                        v.content_hash AS expected_hash,v.bytes_saved AS expected_size,
                        v.response_content_type
                    FROM documents d JOIN captures c ON c.id=d.capture_id
                    LEFT JOIN capture_payload_evidence v ON v.capture_id=c.id WHERE d.id=?
                """,(doc_id,)).fetchone()
                old = database.execute("SELECT * FROM document_matches WHERE scan_run_id=? AND document_id=?",
                                       (run_id,doc_id)).fetchone()
                try:
                    size = Path(row["path"]).stat().st_size
                except OSError:
                    size = 0  # analyzer will report missing/unreadable evidence
                if size > REPAIR_MAX_BODY_BYTES:
                    result = {"kind": "error", "error": "body exceeds bounded historical repair size; use explicit rescan after review"}
                else:
                    result = _analyze_saved_document(dict(row), [job])
                reason = None
                if result["kind"] != "success":
                    reason = result.get("error") or f"local document {result['kind']}"
                elif row["state"] != "downloaded":
                    reason = "capture is not currently downloaded and scanned; retry pending local scan first"
                elif row["content_hash"] and result["content_hash"] != row["content_hash"]:
                    reason = "original document hash differs; repair requires integrity review"
                elif not _preserves_previous(old, result["analyses"][0][1]):
                    reason = "new interpretation conflicts with previous valid result; previous match preserved"
                if reason:
                    record_error(database, "scan_repair", "historical_keyword_unresolved", str(reason),
                        capture_id=row["capture_id"], document_id=doc_id, index_scope=scope, retryable=True)
                    state["unresolved"] += 1
                else:
                    before = database.total_changes
                    if result["document_changed"]:
                        upsert_document(database, row["capture_id"], result["path"], result["title"],
                            result["visible"], result["links"], result["content_hash"],
                            result["normalized_hash"], result["size_bytes"])
                    analysis = result["analyses"][0][1]
                    save_match(database, run_id, doc_id, analysis)
                    if old["score"] == 0 and int(round(float(analysis.get("score") or 0))) > 0 and not analysis.get("excluded") and not analysis.get("required_missing"):
                        state["new_positive_matches"] += 1
                    state["repaired" if database.total_changes > before else "unchanged"] += 1
                    database.execute("""UPDATE errors SET resolved=1,last_seen=? WHERE operation='scan_repair'
                         AND index_scope=? AND document_id=? AND resolved=0""", (utc_now(),scope,doc_id))
                state["examined"] += 1
                state["cursor"] = doc_id
            meta[key] = state
            database.execute("UPDATE scan_runs SET metadata_json=? WHERE id=?", (json.dumps(meta), run_id))
        if callback:
            callback(dict(state))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project", type=Path, help="Project directory containing archive_scout.sqlite3")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--scan-run", type=int, help="Repair an existing historical scan run in place")
    group.add_argument("--retry-held", action="store_true", help="Requeue locally held processing failures")
    parser.add_argument("--restart", action="store_true", help="Explicitly revisit completed/incomplete repair")
    args = parser.parse_args(argv)
    root = args.project.resolve()
    if not (root / DATABASE_NAME).is_file():
        parser.error("existing project database required")
    try:
        with project_lease(root), closing(open_database(root, lease_held=True)) as database:
            if args.retry_held:
                print(json.dumps({"requeued": requeue_processing_failures(database)}))
                return 0
            def progress(state):
                if state["examined"] % (REPAIR_BATCH * 64) == 0:
                    print(json.dumps(state), flush=True)
            state = repair_historical_run(database, args.scan_run, Event(),
                                          restart=args.restart, callback=progress)
            print(json.dumps(state), flush=True)
            return 4 if state["unresolved"] else 0
    except (KeyboardInterrupt, Stopped):
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
