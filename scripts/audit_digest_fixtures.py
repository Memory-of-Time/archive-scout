"""Controlled digest-validation fixtures for Archive Scout text acquisition.

Runs Scout's real download_archive() against a loopback server that emulates
Wayback id_ replay representations. Each case has an independent expected
verdict (accept / reject / unverifiable) derived from WARC/CDX semantics:
the CDX digest is base32 SHA-1 of the archived HTTP entity-body, i.e. after
transfer-decoding but INCLUDING any content-coding applied by the origin.

Usage: python -I audit_digest_fixtures.py /path/to/archive-scout-source [out.json]
Never contacts the network; never touches user projects.
"""
# Adapted from the user-supplied Archive_Scout_Audit/scripts/digest_fixtures.py.
# Original SHA-256: 09e0ff9836e3249479dd7cee1c67e9503c08352b427e828c0d98f5cff9b82e13
# Original 18 cases preserved; added independent file/evidence checks and provenance.
from __future__ import annotations
import base64, gzip, hashlib, json, sys, tempfile, threading, zlib, time
from collections import Counter
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from pathlib import Path
from unittest.mock import patch

SRC = Path(sys.argv[1]).resolve()
sys.path.insert(0, str(SRC))
from archive_scout.build_info import build_provenance
from archive_scout.config import ProjectConfig  # noqa: E402
from archive_scout.database.connection import open_database  # noqa: E402
from archive_scout.database.repositories import (get_or_create_target, upsert_captures,  # noqa: E402
                                                 get_or_create_keyword_set, start_scan_run)
from archive_scout.cdx.parameters import cdx_query_signature  # noqa: E402
from archive_scout.downloads.downloader import capture_path, download_archive  # noqa: E402
from archive_scout.downloads.rate_limit import reset_shared_traffic_state_for_tests  # noqa: E402
from archive_scout.scanning.jobs import ScanJob  # noqa: E402
from archive_scout.cdx.indexer import save_coverage_state  # noqa: E402

TS = "20080907132237"
MEMENTO = "Sun, 07 Sep 2008 13:22:37 GMT"
B = (b"<html><head><title>archived page</title></head><body>needle " + b"lorem ipsum " * 900 + b"</body></html>")
OTHER = B.replace(b"needle", b"NEEDLE")
GZ = gzip.compress(B, mtime=0)
GZ2 = gzip.compress(GZ, mtime=0)


def sha1(data):
    return base64.b32encode(hashlib.sha1(data).digest()).decode()


def chunked(data, size=1000):
    out = b""
    for i in range(0, len(data), size):
        part = data[i:i + size]
        out += b"%x\r\n" % len(part) + part + b"\r\n"
    return out + b"0\r\n\r\n"


# name: (headers, wire_body, cdx_digest, expected, note)
CASES = {
    "plain_correct": ({}, B, sha1(B), "accept", "identity body equals archived payload"),
    "plain_wrong_body": ({}, OTHER, sha1(B), "reject", "different bytes"),
    "transport_gzip_correct": ({"Content-Encoding": "gzip"}, GZ, sha1(B),
                               "accept", "Wayback compressed an uncompressed archived payload for transport"),
    "origin_gzip_correct": ({"Content-Encoding": "gzip"}, GZ, sha1(GZ),
                            "accept", "origin served gzip; CDX digest covers the compressed entity-body (WARC spec)"),
    "origin_gzip_wrong": ({"Content-Encoding": "gzip"}, gzip.compress(OTHER, mtime=0), sha1(GZ), "reject",
                          "compressed body of different content"),
    "origin_gzip_plus_transport_gzip": ({"Content-Encoding": "gzip, gzip"}, GZ2, sha1(GZ), "accept",
                                        "archived gzip, re-compressed for transport"),
    "origin_deflate_correct": ({"Content-Encoding": "deflate"}, zlib.compress(B), sha1(zlib.compress(B)), "accept",
                               "origin deflate; digest over deflated entity"),
    "missing_digest": ({}, B, "-", "accept_unverified", "no comparable digest: cannot verify"),
    "unsupported_digest_md5": ({}, B, "md5:" + hashlib.md5(B).hexdigest(), "accept_unverified",
                               "non-SHA1 digest: cannot verify"),
    "lowercase_sha1_prefix": ({}, B, "sha1:" + sha1(B).lower(), "accept", "case/prefix normalisation"),
    "chunked_correct": ({"Transfer-Encoding": "chunked"}, chunked(B), sha1(B), "accept", "chunked transfer is transport only"),
    "digest_over_chunked_framing": ({}, B, sha1(chunked(B)), "unverifiable",
                                    "Heritrix-style digest over chunk framing; not reproducible from replay"),
    "gzip_header_plain_body_matching": ({"Content-Encoding": "gzip"}, B, sha1(B), "accept",
                                        "observed Phoenix class with digest equal to served bytes"),
    "gzip_header_plain_body_nonmatching": ({"Content-Encoding": "gzip"}, B, sha1(GZ), "unverifiable",
                                           "observed Phoenix class: header says gzip, bytes are not, digest differs"),
    "rewritten_html": ({}, B.replace(b"<head>", b"<head><script src='/_static/js/wombat.js'></script>"), sha1(B),
                       "reject", "Wayback rewrite injected"),
    "truncated_content_length": ({"Content-Length": str(len(B) + 500)}, B, sha1(B), "reject", "short body"),
    "memento_datetime_substituted": ({"Memento-Datetime": "Mon, 08 Sep 2008 00:00:00 GMT"}, B, sha1(B),
                                     "reject", "another capture served"),
    "http_200_error_shell": ({}, b"<html><head><title>Wayback Machine</title></head><body>Hrm. The Wayback Machine has not archived that URL.</body></html>",
                             sha1(B), "reject", "error page with 200"),
}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        name = self.path.strip("/").split("/")[0]
        headers, body, _, _, _ = CASES[name]
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.send_header("Memento-Datetime", headers.get("Memento-Datetime", MEMENTO))
        if "Content-Encoding" in headers:
            self.send_header("Content-Encoding", headers["Content-Encoding"])
        if headers.get("Transfer-Encoding") == "chunked":
            self.send_header("Transfer-Encoding", "chunked")
        else:
            self.send_header("Content-Length", headers.get("Content-Length", str(len(body))))
        self.end_headers()
        try:
            self.wfile.write(body)
        except OSError:
            pass
        if "Content-Length" in headers:
            self.close_connection = True

    def log_message(self, *args):
        pass


def main():
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    port = server.server_port
    results = {}
    started = time.monotonic()
    provenance = build_provenance()
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        config = ProjectConfig(root, targets=["example.net/*"], keywords=["needle"], cdx_delay=0,
                               download_delay=0.0, max_attempts=1, retries=0).normalized()
        config.network.trust_environment = False
        config.network.backend = "httpx"
        db = open_database(root)
        sig = cdx_query_signature(config)
        target = get_or_create_target(db, "example.net/*")
        names = list(CASES)
        with db:
            upsert_captures(db, ((TS, f"http://example.net/{n}", "text/html", "200", CASES[n][2], len(B))
                                 for n in names), target, sig)
            save_coverage_state(db, target, sig, config.from_date, config.to_date, None, True, len(names), None)
        ks = get_or_create_keyword_set(db, "T", ["needle"])
        run_id = start_scan_run(db, ks, "fixture", 1, "all", {})
        db.commit()
        reset_shared_traffic_state_for_tests()

        def fake_replay(timestamp, original, modifier="id_"):
            return f"http://127.0.0.1:{port}/{original.rsplit('/', 1)[-1]}/{modifier}"

        with patch("archive_scout.downloads.downloader.replay_url", side_effect=fake_replay):
            try:
                download_archive(config, db, run_id, threading.Event(), None,
                                 scan_jobs=[ScanJob.create(run_id, "T", ["needle"])])
            except Exception as exc:  # report, keep per-case states
                results["_operation_exception"] = repr(exc)[:300]
        for row in db.execute("SELECT id,original_url,state,download_attempts,timestamp FROM captures"):
            name = row[1].rsplit("/", 1)[-1]
            err = db.execute("""SELECT category,retryable FROM errors WHERE capture_id=? ORDER BY id DESC LIMIT 1""",
                             (row[0],)).fetchone()
            routing = db.execute("SELECT routing FROM capture_routing WHERE capture_id=?", (row[0],)).fetchone()
            state = row[2]
            expected = CASES[name][3]
            accepted = state in ("downloaded", "downloaded_unscanned")
            if expected.startswith("accept"):
                verdict = "OK" if accepted else "FALSE_REJECTION"
            elif expected == "reject":
                verdict = "OK" if not accepted else "FALSE_ACCEPTANCE"
            else:  # unverifiable: must not be accepted as verified; should not be retried forever
                verdict = "OK" if not accepted else "ACCEPTED_UNVERIFIABLE"
            path = capture_path(root, row[0], row[4], row[1])
            # Every accepted case independently decodes to B. This oracle does
            # not call Scout's validation, hashing or representation helpers.
            actual = hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None
            expected_sha256 = hashlib.sha256(B).hexdigest() if expected.startswith("accept") else None
            evidence = db.execute("SELECT content_hash,bytes_saved FROM capture_payload_evidence WHERE capture_id=?", (row[0],)).fetchone()
            document = db.execute("SELECT content_hash,size_bytes FROM documents WHERE capture_id=?", (row[0],)).fetchone()
            independent = {
                "file_exists": path.is_file(), "actual_sha256": actual,
                "expected_sha256": expected_sha256,
                "saved_body_matches": actual == expected_sha256 if accepted else actual is None,
                "database_payload_evidence_matches": bool(evidence and actual == evidence[0] and path.stat().st_size == evidence[1]) if accepted else evidence is None,
                "document_matches": bool(document and actual == document[0] and path.stat().st_size == document[1]) if accepted else document is None,
                "cdx_comparability": "absent_or_unsupported" if expected == "accept_unverified" else "sha1",
            }
            proof_required = name in {"origin_gzip_correct", "origin_gzip_plus_transport_gzip", "origin_deflate_correct"}
            independent["representation_proof_required"] = proof_required
            independent["representation_proof_complete"] = True
            if proof_required:
                proof_row = db.execute("SELECT message FROM errors WHERE capture_id=? AND category='archived_encoding_proof' AND resolved=1 ORDER BY id DESC LIMIT 1", (row[0],)).fetchone()
                try:
                    proof_id = proof_row[0]
                    proof_folder = root / "captures" / ".replay-proof"
                    proof = json.loads((proof_folder / (proof_id + ".json")).read_text())
                    wire = (proof_folder / (proof_id + ".wire")).read_bytes()
                    layers = []
                    decoded = wire
                    for coding in [None, *reversed(proof["codings"])]:
                        if coding == "gzip":
                            decoded = gzip.decompress(decoded)
                        elif coding == "deflate":
                            decoded = zlib.decompress(decoded)
                        elif coding is not None:
                            raise ValueError("unexpected fixture coding")
                        layers.append({"bytes": len(decoded), "sha1": sha1(decoded),
                                       "sha256": hashlib.sha256(decoded).hexdigest()})
                    independent["representation_proof_complete"] = (
                        wire == CASES[name][1] and decoded == B and layers == proof["layers"]
                        and layers[proof["matching_layer"]]["sha1"] == CASES[name][2]
                        and proof["capture_id"] == row[0] and proof["original_url"] == row[1]
                        and proof["timestamp"] == row[4]
                        and hashlib.sha256(json.dumps(proof, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode()).hexdigest() == proof_id)
                except (OSError, ValueError, TypeError, KeyError, IndexError):
                    independent["representation_proof_complete"] = False
            if not all(independent[key] for key in ("saved_body_matches", "database_payload_evidence_matches", "document_matches", "representation_proof_complete")):
                verdict = "INDEPENDENT_EVIDENCE_FAILURE"
            results[name] = {"independent": independent, "expected": expected, "state": state, "error": err[0] if err else None,
                             "retryable": err[1] if err else None,
                             "routing": routing[0] if routing else None, "verdict": verdict,
                             "note": CASES[name][4]}
        db.close()
    server.shutdown()
    expected_counts = dict(Counter(case[3] for case in CASES.values()))
    assertions = {
        "case_count": len(CASES) == 18,
        "expected_matrix": expected_counts == {"accept": 8, "reject": 6, "accept_unverified": 2, "unverifiable": 2},
        "no_operation_exception": "_operation_exception" not in results,
        "all_case_verdicts_ok": all(results[name]["verdict"] == "OK" for name in CASES),
    }
    results["_summary"] = {"expected_counts": expected_counts, "assertions": assertions,
        "case_verdicts": dict(Counter(results[name]["verdict"] for name in CASES)),
        "wall_seconds": time.monotonic() - started, "verdict": "PASS" if all(assertions.values()) else "FAIL"}
    results["_provenance"] = {"build": provenance, "command": [sys.executable, "-I", str(Path(__file__).resolve()), *sys.argv[1:]],
        "fixture_source": "user-supplied Archive_Scout_Audit/scripts/digest_fixtures.py",
        "original_script_sha256": "09e0ff9836e3249479dd7cee1c67e9503c08352b427e828c0d98f5cff9b82e13",
        "adapted_script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "limitation": "Loopback fixture; accept_unverified preserves missing/unsupported CDX digest without asserting archived-byte identity."}
    print(json.dumps(results, indent=1))
    if len(sys.argv) > 2:
        Path(sys.argv[2]).write_text(json.dumps(results, indent=1))
    return 0 if all(assertions.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
