"""Repeated SIGKILL / resume test of text acquisition + scanning through download_archive().

Parent: starts a loopback replay server (distinct body per capture with a valid
CDX SHA-1), creates an isolated project, then repeatedly launches a child that
runs acquisition and kills it with SIGKILL after a random 0.5-4 s, until all
captures are saved or the cycle limit is hit. Finally runs an uninterrupted
completion pass and checks exact invariants against an independent expected set.

Usage: python -I benchmark_kill_resume.py SRC --count 6000 --cycles 20 [--out f.json]
"""
# Adapted from user-supplied Archive_Scout_Audit/scripts/kill_resume_acquisition.py.
# Original SHA-256: 9c962904f40d92fe09a95a16b971ae9b783215c88d422d62401bc7bbe78ae2cb
# Original bodies/timing preserved; added read-only checkpoint inspection, exact identities, scans and provenance.
import argparse, base64, hashlib, json, os, random, signal, sqlite3, subprocess, sys, tempfile, threading, time
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from pathlib import Path

ap = argparse.ArgumentParser(); ap.add_argument("src"); ap.add_argument("--count", type=int, default=600)
ap.add_argument("--cycles", type=int, default=25); ap.add_argument("--out"); ap.add_argument("--child", nargs=2)
ap.add_argument("--port", type=int); ap.add_argument("--seed", type=int, default=7)
a = ap.parse_args()
sys.path.insert(0, str(Path(a.src).resolve()))


def body(n):
    return (f"<html><body>needle capture {n} ".encode() + hashlib.sha256(str(n).encode()).hexdigest().encode() * 40
            + b"</body></html>")


def sha1b32(b):
    return base64.b32encode(hashlib.sha1(b).digest()).decode()


def child(root, port):
    from unittest.mock import patch
    from archive_scout.config import ProjectConfig
    from archive_scout.database.connection import open_database
    from archive_scout.downloads.downloader import download_archive
    from archive_scout.scanning.jobs import ScanJob
    cfg = ProjectConfig(Path(root), targets=["example.net/*"], keywords=["needle"], cdx_delay=0,
                        download_delay=0.02, workers=8).normalized()
    cfg.network.trust_environment = False
    db = open_database(Path(root))
    run = int(open(Path(root) / "run_id").read())
    with patch("archive_scout.downloads.downloader.replay_url",
               side_effect=lambda ts, orig, mod="id_": f"http://127.0.0.1:{port}/{orig.rsplit('/', 1)[1]}"):
        download_archive(cfg, db, run, threading.Event(), None, states=("pending", "error"),
                         scan_jobs=[ScanJob.create(run, "T", ["needle"])], allow_partial_inventory=True)
    db.close()


if a.child:
    child(*a.child[:1], int(a.child[1])); sys.exit(0)

from archive_scout.build_info import build_provenance, source_provenance
from archive_scout.config import ProjectConfig  # noqa
from archive_scout.database.connection import open_database  # noqa
from archive_scout.database.repositories import get_or_create_target, upsert_captures, get_or_create_keyword_set, start_scan_run  # noqa
from archive_scout.cdx.parameters import cdx_query_signature  # noqa
from archive_scout.cdx.indexer import save_coverage_state  # noqa

requests = {"n": 0}
request_lock = threading.Lock()
provenance = build_provenance()
parent_started = time.monotonic()


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        n = int(self.path.strip("/").split("/")[0]); b = body(n)
        with request_lock:
            requests["n"] += 1
        time.sleep(0.05)
        self.send_response(200); self.send_header("Content-Type", "text/html")
        self.send_header("Memento-Datetime", "Sun, 07 Sep 2008 13:22:37 GMT")
        self.send_header("Content-Length", str(len(b))); self.end_headers()
        try:
            half = len(b) // 2; self.wfile.write(b[:half]); self.wfile.flush(); time.sleep(0.01); self.wfile.write(b[half:])
        except OSError:
            pass

    def log_message(self, *x):
        pass


class Quiet(ThreadingHTTPServer):
    def handle_error(self, request, client_address):
        pass


srv = Quiet(("127.0.0.1", 0), H); threading.Thread(target=srv.serve_forever, daemon=True).start()
root = Path(tempfile.mkdtemp(prefix="scout-killresume-"))
cfg = ProjectConfig(root, targets=["example.net/*"], keywords=["needle"]).normalized()
db = open_database(root); sig = cdx_query_signature(cfg); tid = get_or_create_target(db, "example.net/*")
with db:
    upsert_captures(db, (("20080907132237", f"http://example.net/{n}", "text/html", "200", sha1b32(body(n)), len(body(n)))
                         for n in range(a.count)), tid, sig)
    save_coverage_state(db, tid, sig, cfg.from_date, cfg.to_date, None, True, a.count, None)
ks = get_or_create_keyword_set(db, "T", ["needle"]); run = start_scan_run(db, ks, "kill", 1, "all", {}); db.commit()
expected_identities = {cid: (url, timestamp, hashlib.sha256(body(int(url.rsplit("/", 1)[1]))).hexdigest())
    for cid, url, timestamp in db.execute("SELECT id,original_url,timestamp FROM captures")}
expected_ids = set(expected_identities)
identity_manifest_sha256 = hashlib.sha256(json.dumps(expected_identities, sort_keys=True).encode()).hexdigest()
db.close()


def inspect_database():
    # Observation must not perform Scout's recovery. Only each restarted child
    # may recover pending work, receipts or an interrupted operation.
    connection = sqlite3.connect(f"file:{root / 'archive_scout.sqlite3'}?mode=ro", uri=True)
    return connection


committed_ids = set()
committed_documents = {}
checkpoint_problems = []

def checkpoint(cycle):
    chk = inspect_database()
    saved_rows = chk.execute("""SELECT c.id,c.original_url,c.timestamp,e.content_hash
        FROM captures c LEFT JOIN capture_payload_evidence e ON e.capture_id=c.id
        WHERE c.state IN ('downloaded','downloaded_unscanned')""").fetchall()
    saved_ids = {row[0] for row in saved_rows}
    lost = committed_ids - saved_ids
    bad = []
    from archive_scout.downloads.downloader import capture_path
    for cid, url, timestamp, recorded_hash in saved_rows:
        path = capture_path(root, cid, timestamp, url)
        actual = hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None
        if expected_identities.get(cid) != (url, timestamp, actual) or recorded_hash != actual:
            bad.append(cid)
    docs_now = {cid: (did, content_hash) for did, cid, content_hash in chk.execute("SELECT id,capture_id,content_hash FROM documents")}
    changed_docs = [cid for cid, identity in committed_documents.items() if docs_now.get(cid) != identity]
    bad_documents = [cid for cid, (_did, content_hash) in docs_now.items()
                     if cid not in expected_identities or content_hash != expected_identities[cid][2]]
    if lost or bad or changed_docs or bad_documents:
        checkpoint_problems.append({"cycle": cycle, "lost_committed_ids": sorted(lost),
            "bad_file_or_identity_ids": bad, "lost_or_changed_document_ids": changed_docs,
            "bad_document_hash_ids": bad_documents})
    committed_ids.update(saved_ids)
    committed_documents.update(docs_now)
    chk.close()
    return len(saved_ids)

(root / "run_id").write_text(str(run))
rng = random.Random(a.seed)
cycles = []
child_source_hashes = []
cmd = [sys.executable, "-I", __file__, a.src, "--child", str(root), str(srv.server_port)]
for c in range(a.cycles):
    child_source_hashes.append(source_provenance(Path(a.src))["source_tree_sha256"])
    p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    t = rng.uniform(0.5, 4.0)
    try:
        p.wait(timeout=t); killed = False
    except subprocess.TimeoutExpired:
        p.send_signal(signal.SIGKILL); p.wait(); killed = True
    stderr = p.stderr.read().decode(errors="replace") if p.stderr else ""
    if p.stderr:
        p.stderr.close()
    done = checkpoint(c)
    cycles.append({"cycle": c, "killed_after_s": round(t, 2), "killed": killed,
        "returncode": p.returncode, "saved_after": done, "stderr_tail": stderr[-1000:]})
    print(json.dumps({"cycle": c, "killed": killed, "returncode": p.returncode, "saved_after": done}), file=sys.stderr, flush=True)
    if done >= a.count and not killed:
        break
t0 = time.time()
child_source_hashes.append(source_provenance(Path(a.src))["source_tree_sha256"])
final = subprocess.run(cmd, capture_output=True, timeout=600)
final_seconds = time.time() - t0
checkpoint("final")
db = inspect_database()
states = {r[0]: r[1] for r in db.execute("SELECT state,COUNT(*) FROM captures GROUP BY 1").fetchall()}
docs = tuple(db.execute("SELECT COUNT(*),COUNT(DISTINCT capture_id) FROM documents").fetchone())
matches = tuple(db.execute("SELECT COUNT(*),COUNT(DISTINCT document_id) FROM document_matches WHERE scan_run_id=?", (run,)).fetchone())
bad_hash = 0; missing = 0
for cid, url, ts in db.execute("SELECT id,original_url,timestamp FROM captures"):
    from archive_scout.downloads.downloader import capture_path
    pth = capture_path(root, cid, ts, url)
    n = int(url.rsplit("/", 1)[1])
    if not pth.exists():
        missing += 1
    elif hashlib.sha256(pth.read_bytes()).digest() != hashlib.sha256(body(n)).digest():
        bad_hash += 1
leftovers = [str(p.name) for p in root.rglob("*.transfer")] + [str(p.name) for p in root.rglob("*.resume.json")]
final_ids = {row[0] for row in db.execute("SELECT id FROM captures WHERE state IN ('downloaded','downloaded_unscanned')")}
document_ids = {cid: did for did, cid in db.execute("SELECT id,capture_id FROM documents")}
scan_document_ids = {row[0] for row in db.execute("SELECT document_id FROM document_matches WHERE scan_run_id=? AND score>0", (run,))}
final_identity_mismatches = [cid for cid, url, timestamp in db.execute("SELECT id,original_url,timestamp FROM captures")
    if expected_identities.get(cid, (None, None))[:2] != (url, timestamp)]
foreign_key_errors = [tuple(row) for row in db.execute("PRAGMA foreign_key_check")]
unresolved = [tuple(r) for r in db.execute("SELECT category,COUNT(*) FROM errors WHERE resolved=0 GROUP BY 1").fetchall()]
db.close()
res = {"count": a.count, "cycles": cycles, "kills": sum(c["killed"] for c in cycles), "final_pass_seconds": round(final_seconds, 1),
       "final_states": states, "documents": docs, "matches": matches, "files_missing": missing, "files_bad_hash": bad_hash,
       "staging_leftovers": leftovers[:10], "unresolved_errors": unresolved, "server_requests": requests["n"],
       "request_amplification": round(requests["n"] / a.count, 3), "final_stderr_tail": final.stderr.decode()[-500:],
       "final_returncode": final.returncode, "wall_seconds": time.monotonic() - parent_started,
       "checkpoint_problems": checkpoint_problems, "independent_manifest_sha256": identity_manifest_sha256,
       "observed_committed_ids": len(committed_ids), "observed_committed_documents": len(committed_documents),
       "project_path": str(root), "params": vars(a),
       "assertions": {"all_requested_cycles_killed": len(cycles) == a.cycles and all(c["killed"] and c["returncode"] == -signal.SIGKILL for c in cycles),
           "successful_completion": final.returncode == 0,
           "exact_capture_id_set": final_ids == expected_ids,
           "exact_document_capture_id_set": set(document_ids) == expected_ids,
           "exact_scanned_document_id_set": scan_document_ids == set(document_ids.values()),
           "all_captures_scanned": states == {"downloaded": a.count},
           "runtime_source_unchanged_between_launches": set(child_source_hashes) == {provenance["source_tree_sha256"]},
           "unique_documents": docs[0] == docs[1] == a.count,
           "unique_scans": matches[0] == matches[1] == a.count,
           "identity_manifest_unchanged": not final_identity_mismatches,
           "no_lost_committed_identity_at_checkpoints": not checkpoint_problems,
           "all_file_hashes_match": missing == 0 and bad_hash == 0,
           "no_staging_leftovers": not leftovers, "no_unresolved_errors": not unresolved,
           "foreign_keys_intact": not foreign_key_errors},
       "provenance": {"build": provenance, "child_source_hashes": child_source_hashes,
           "command": [sys.executable, "-I", str(Path(__file__).resolve()), *sys.argv[1:]],
           "fixture_source": "user-supplied Archive_Scout_Audit/scripts/kill_resume_acquisition.py",
           "original_script_sha256": "9c962904f40d92fe09a95a16b971ae9b783215c88d422d62401bc7bbe78ae2cb",
           "adapted_script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}}
ok = all(res["assertions"].values())
res["verdict"] = "PASS" if ok else "FAIL"
print(json.dumps(res, indent=1))
if a.out:
    Path(a.out).write_text(json.dumps(res, indent=1))
srv.shutdown()

raise SystemExit(0 if ok else 1)
