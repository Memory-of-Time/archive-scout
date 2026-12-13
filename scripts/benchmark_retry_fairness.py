"""Reproduce Incident B's queue shape through Scout's real download_archive().

A mature project: low capture IDs are already processed except for a residue
of due, retryable, *deterministically failing* captures (as with the 2008 ARC
digest class). Untouched fresh captures sit at higher IDs (later-indexed
targets). The loopback server makes residue captures fail digest validation
after a realistic latency and serves fresh captures correctly.

Layouts:
  head   residue in the low-ID region, fresh above it (Phoenix shape)
  tail   fresh in the low-ID region, residue above it (control)

Reports, for a fixed wall-clock budget, saves/s, attempts by class and the time
until the first fresh capture is attempted.

Usage: python -I benchmark_retry_fairness.py SRC --layout head --seconds 90
"""
# Adapted from user-supplied Archive_Scout_Audit/scripts/retry_head_starvation.py.
# Original SHA-256: b2e25d8605e025f4cb174179fb00cdbbea3af19f710f54e0e7959cc56779d4a3
# Original bodies/layout generation preserved; added order, hash, error and provenance checks.
from __future__ import annotations
import argparse, base64, hashlib, json, sys, tempfile, threading, time
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from pathlib import Path
from unittest.mock import patch

ap = argparse.ArgumentParser()
ap.add_argument("src"); ap.add_argument("--layout", default="head")
ap.add_argument("--done", type=int, default=60000, help="already-downloaded captures in the low-ID region")
ap.add_argument("--residue", type=int, default=1200, help="due retryable failing captures")
ap.add_argument("--fresh", type=int, default=20000)
ap.add_argument("--fail-latency", type=float, default=1.5)
ap.add_argument("--ok-latency", type=float, default=0.3)
ap.add_argument("--seconds", type=float, default=90)
ap.add_argument("--delay", type=float, default=0.125)
ap.add_argument("--out")
a = ap.parse_args()
sys.path.insert(0, str(Path(a.src).resolve()))
from archive_scout.build_info import build_provenance
from archive_scout.events import Stopped
from archive_scout.network.replay_turn import replay_turn
from archive_scout.config import ProjectConfig  # noqa
from archive_scout.database.connection import open_database  # noqa
from archive_scout.database.repositories import get_or_create_target, record_error, get_or_create_keyword_set, start_scan_run  # noqa
from archive_scout.downloads.schedule import record_failure  # noqa
from archive_scout.cdx.parameters import cdx_query_signature  # noqa
from archive_scout.cdx.indexer import save_coverage_state  # noqa
from archive_scout.downloads.downloader import capture_path, download_archive  # noqa
from archive_scout.downloads.rate_limit import reset_shared_traffic_state_for_tests  # noqa
from archive_scout.scanning.jobs import ScanJob  # noqa

BODY = b"<html><body>needle " + b"x" * 3000 + b"</body></html>"
GOOD = base64.b32encode(hashlib.sha1(BODY).digest()).decode()
BAD = base64.b32encode(hashlib.sha1(b"other").digest()).decode()
hits = {"fail": 0, "ok": 0}
first_fresh = [None]
first_fresh_request_ordinal = [None]
first_fresh_logical_ordinal = [None]
logical_turns = set()
first_requests = []
provenance = build_provenance()
t_start = [None]
lock = threading.Lock()


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        kind = "fail" if "/residue/" in self.path else "ok"
        with lock:
            hits[kind] += 1
            ordinal = hits["fail"] + hits["ok"]
            if len(first_requests) < 25:
                first_requests.append({"ordinal": ordinal, "kind": kind, "path": self.path,
                                       "seconds": time.perf_counter() - t_start[0]})
            if kind == "ok" and first_fresh_request_ordinal[0] is None:
                first_fresh_request_ordinal[0] = ordinal
            if kind == "ok" and first_fresh[0] is None:
                first_fresh[0] = time.perf_counter() - t_start[0]
        time.sleep(a.fail_latency if kind == "fail" else a.ok_latency)
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.send_header("Memento-Datetime", "Sun, 07 Sep 2008 13:22:37 GMT")
        self.send_header("Content-Length", str(len(BODY)))
        self.end_headers(); self.wfile.write(BODY)

    def log_message(self, *x):
        pass


server = ThreadingHTTPServer(("127.0.0.1", 0), H)
threading.Thread(target=server.serve_forever, daemon=True).start()
port = server.server_port

with tempfile.TemporaryDirectory() as folder:
    root = Path(folder)
    cfg = ProjectConfig(root, targets=["example.net/*"], keywords=["needle"], cdx_delay=0,
                        download_delay=a.delay, workers=10).normalized()
    cfg.network.trust_environment = False
    db = open_database(root)
    sig = cdx_query_signature(cfg)
    tid = get_or_create_target(db, "example.net/*")

    def insert(start, n, kind, state):
        db.execute("""WITH RECURSIVE n(i) AS (VALUES(?) UNION ALL SELECT i+1 FROM n WHERE i<?)
            INSERT INTO captures(original_url,timestamp,target_id,query_signature,mimetype,statuscode,digest,length,state,created_at,updated_at)
            SELECT 'http://example.net/'||?||'/'||i,'20080907132237',?,?,'text/html','200',?,3000,?,'now','now' FROM n""",
                   (start, start + n - 1, kind, tid, sig, GOOD if kind == "fresh" else BAD, state))

    with db:
        if a.layout == "scattered":
            # realistic mature project: residue failures scattered through the processed low-ID region
            step = max(2, a.done // a.residue)
            for start in range(1, a.done + 1, step):
                insert(start, step - 1, "done", "skipped")
                insert(start + step - 1, 1, "residue", "error")
            db.execute("UPDATE sqlite_sequence SET seq=seq WHERE 0")
            insert(10**7, a.fresh, "fresh", "pending")
        elif a.layout == "head":
            insert(1, a.done, "done", "skipped")
            insert(a.done + 1, a.residue, "residue", "error")
            insert(a.done + a.residue + 1, a.fresh, "fresh", "pending")
        else:
            insert(1, a.fresh, "fresh", "pending")
            insert(a.fresh + 1, a.done, "done", "skipped")
            insert(a.fresh + a.done + 1, a.residue, "residue", "error")
        # residue interleaved through the done region is the realistic case: spread it
        if a.layout == "head":
            db.execute("""UPDATE captures SET id=id WHERE 0""")
        for (cid,) in db.execute("SELECT id FROM captures WHERE state='error'").fetchall():
            record_error(db, "download", "payload_digest_mismatch", "fixture prior failure", capture_id=cid, retryable=True)
            record_failure(db, cid, "payload_digest_mismatch", None, True, 5.0, 300.0)
        db.execute("UPDATE text_retry_schedule SET next_eligible_at=0, failure_count=18")
        db.execute("UPDATE captures SET download_attempts=18 WHERE state='error'")
        save_coverage_state(db, tid, sig, cfg.from_date, cfg.to_date, None, True, a.done + a.residue + a.fresh, None)
    ks = get_or_create_keyword_set(db, "T", ["needle"])
    run = start_scan_run(db, ks, "starvation", 1, "all", {})
    db.commit()
    reset_shared_traffic_state_for_tests()
    stop = threading.Event()
    stop_timer = threading.Timer(a.seconds, stop.set)

    def fake(ts, orig, mod="id_"):
        turn = replay_turn.get()
        with lock:
            logical_turns.add(turn.turn_id if turn else orig)
            if "/fresh/" in orig and first_fresh_logical_ordinal[0] is None:
                first_fresh_logical_ordinal[0] = len(logical_turns)
        return f"http://127.0.0.1:{port}/{orig.split('example.net/', 1)[1]}/{mod}"

    operation_exception = None
    stopped_normally = False
    t_start[0] = time.perf_counter()
    stop_timer.start()
    with patch("archive_scout.downloads.downloader.replay_url", side_effect=fake):
        try:
            download_archive(cfg, db, run, stop, None, states=("pending", "error"),
                             scan_jobs=[ScanJob.create(run, "T", ["needle"])], allow_partial_inventory=True)
        except Stopped:
            stopped_normally = True
        except Exception as exc:
            operation_exception = repr(exc)
        finally:
            stop_timer.cancel()
    wall = time.perf_counter() - t_start[0]
    saved = db.execute("SELECT COUNT(*) FROM captures WHERE state IN ('downloaded','downloaded_unscanned') AND original_url LIKE '%/fresh/%'").fetchone()[0]
    independent_bad_hashes = []
    expected_sha256 = hashlib.sha256(BODY).hexdigest()
    for cid, original_url, timestamp, content_hash, bytes_saved in db.execute("""SELECT c.id,c.original_url,c.timestamp,e.content_hash,e.bytes_saved
        FROM captures c LEFT JOIN capture_payload_evidence e ON c.id=e.capture_id
        WHERE c.state IN ('downloaded','downloaded_unscanned') AND c.original_url LIKE '%/fresh/%'"""):
        path = capture_path(root, cid, timestamp, original_url)
        actual = hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None
        if actual != expected_sha256 or actual != content_hash or bytes_saved != len(BODY):
            independent_bad_hashes.append(cid)
    states = {f"{k}:{st}": n for k, st, n in db.execute("""SELECT CASE WHEN original_url LIKE '%/fresh/%' THEN 'fresh'
        WHEN original_url LIKE '%/residue/%' THEN 'residue' ELSE 'done' END, state, COUNT(*) FROM captures GROUP BY 1,2""")}
    errs = dict(db.execute("SELECT category,COUNT(*) FROM errors GROUP BY 1").fetchall())
    res = {"states": states, "errors": errs, "layout": a.layout, "wall_seconds": round(wall, 1), "fresh_saved": saved,
           "saves_per_second": round(saved / wall, 3), "residue_requests": hits["fail"], "fresh_requests": hits["ok"],
           "seconds_to_first_fresh_request": None if first_fresh[0] is None else round(first_fresh[0], 1),
           "request_to_save_ratio": round((hits["fail"] + hits["ok"]) / saved, 2) if saved else None,
           "params": vars(a), "operation_exception": operation_exception, "stopped_normally": stopped_normally,
           "first_fresh_request_ordinal": first_fresh_request_ordinal[0],
           "first_fresh_logical_turn_ordinal": first_fresh_logical_ordinal[0],
           "logical_turns": len(logical_turns), "first_requests": first_requests,
           "independent_bad_hashes": independent_bad_hashes,
           "assertions": {"no_operation_exception": operation_exception is None,
               "fresh_within_two_physical_starts": first_fresh_request_ordinal[0] is not None and first_fresh_request_ordinal[0] <= 2,
               "fresh_within_two_logical_starts": first_fresh_logical_ordinal[0] is not None and first_fresh_logical_ordinal[0] <= 2,
               "saved_files_and_evidence_match": not independent_bad_hashes,
               "historical_retries_drain": hits["fail"] > 0 if a.residue else True},
           "provenance": {"build": provenance, "command": [sys.executable, "-I", str(Path(__file__).resolve()), *sys.argv[1:]],
               "fixture_source": "user-supplied Archive_Scout_Audit/scripts/retry_head_starvation.py",
               "original_script_sha256": "b2e25d8605e025f4cb174179fb00cdbbea3af19f710f54e0e7959cc56779d4a3",
               "adapted_script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}}
    db.close()
server.shutdown()
print(json.dumps(res))
if a.out:
    Path(a.out).write_text(json.dumps(res, indent=1))

raise SystemExit(0 if all(res["assertions"].values()) else 1)
