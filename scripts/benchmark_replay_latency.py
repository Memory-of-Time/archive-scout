"""Reproducible delayed localhost replay fixture; never live Wayback evidence.

Runs the real text acquisition and validation paths with fixed pacing, unique
bodies, deterministic latency and occasional 404s. Use separate processes and
--source-root to compare source revisions without sharing runtime state.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import math
import platform
import random
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch


def body_for(number: int, size: int) -> bytes:
    return (f"<html><body>needle capture {number} ".encode("ascii")
            + b"x" * size + b"</body></html>")


def run(args) -> dict:
    sys.path.insert(0, str(args.source_root.resolve()))
    from archive_scout.config import NetworkConfig, ProjectConfig
    from archive_scout.constants import VERSION
    from archive_scout.cdx.parameters import cdx_query_signature
    from archive_scout.cdx.indexer import save_coverage_state
    from archive_scout.database.connection import open_database
    from archive_scout.database.repositories import get_or_create_target, upsert_captures
    from archive_scout.downloads.downloader import download_archive
    from archive_scout.downloads.diagnostics import _process_memory
    from archive_scout.downloads.rate_limit import reset_shared_traffic_state_for_tests

    lock = threading.Lock()
    requests = []
    inflight = maximum_inflight = 0
    occupancy = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            nonlocal inflight, maximum_inflight
            number = int(self.path.rsplit("/", 1)[-1])
            with lock:
                inflight += 1
                maximum_inflight = max(maximum_inflight, inflight)
                requests.append((number, time.perf_counter()))
                occupancy.append((time.perf_counter(), inflight))
            try:
                delay = random.Random(args.seed + number).lognormvariate(math.log(args.median_seconds), 0.3)
                time.sleep(delay)
                missing = number > 0 and number % 79 == 0
                body = b"" if missing else body_for(number, args.body_bytes)
                self.send_response(404 if missing else 200)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.end_headers()
                self.wfile.write(body)
            finally:
                with lock:
                    inflight -= 1
                    occupancy.append((time.perf_counter(), inflight))

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    server.request_queue_size = 64
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with tempfile.TemporaryDirectory(prefix="scout-replay-latency-") as folder:
            root = Path(folder)
            config = ProjectConfig(
                root, ["example.test/*"], ["needle"], workers=args.workers,
                from_date="2001", to_date="2001", download_delay=0.125,
                network=NetworkConfig(backend="httpx", trust_environment=False),
            ).normalized()
            database = open_database(root)
            try:
                target = get_or_create_target(database, config.targets[0])
                signature = cdx_query_signature(config)
                with database:
                    upsert_captures(database, (
                        ("20010101000000", f"http://example.test/{number}", "text/html", "200",
                         base64.b32encode(hashlib.sha1(body_for(number, args.body_bytes)).digest()).decode("ascii"),
                         len(body_for(number, args.body_bytes)))
                        for number in range(args.count)
                    ), target, signature)
                    save_coverage_state(database, target, signature, config.from_date, config.to_date,
                                        None, True, args.count, None)
                samples = []
                resources = []
                expected_missing = sum(number > 0 and number % 79 == 0 for number in range(args.count))
                expected_saved = args.count - expected_missing
                started = time.perf_counter()
                cpu = time.process_time()

                def progress(event):
                    if event.stage != "download" or not event.detail:
                        return
                    saved = int(event.detail.get("new_saves", 0))
                    if not saved or (samples and saved == samples[-1][0]):
                        return
                    elapsed = time.perf_counter() - started
                    samples.append((saved, elapsed))
                    if len(resources) < 3 and saved >= (len(resources) + 1) * expected_saved // 3:
                        resources.append({
                            "saved": saved, "elapsed_seconds": elapsed,
                            "cpu_seconds": time.process_time() - cpu,
                            "threads": threading.active_count(), **_process_memory(),
                        })

                reset_shared_traffic_state_for_tests()
                with patch("archive_scout.downloads.downloader.replay_url", side_effect=
                           lambda stamp, url, modifier="id_": f"http://127.0.0.1:{server.server_port}/" + url.rsplit("/", 1)[-1]):
                    download_archive(config, database, 0, threading.Event(), progress, acquire_only=True)
                elapsed = time.perf_counter() - started
                saved = database.execute("SELECT COUNT(*) FROM captures WHERE state='downloaded_unscanned'").fetchone()[0]
                files = list((root / "captures").rglob("*.txt"))
                actual_hashes = {hashlib.sha256(path.read_bytes()).hexdigest() for path in files}
                expected_hashes = {
                    hashlib.sha256(body_for(number, args.body_bytes)).hexdigest()
                    for number in range(args.count) if not (number > 0 and number % 79 == 0)
                }
                assert saved == len(files) == expected_saved, (saved, len(files), expected_saved)
                assert actual_hashes == expected_hashes, "saved bytes do not match the exact fixture captures"
                assert sorted(number for number, _ in requests) == list(range(args.count)), "logical request identities changed"
                assert database.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
                phases = []
                for label, low, high in (("early", 0, saved // 3), ("middle", saved // 3, 2 * saved // 3), ("late", 2 * saved // 3, saved)):
                    start = next((t for n, t in samples if n >= low), 0.0) if low else 0.0
                    finish = next(t for n, t in samples if n >= high)
                    phases.append({"phase": label, "saves": high - low, "seconds": finish - start,
                                   "validated_saves_per_second": (high - low) / max(0.001, finish - start)})
                occupancy_seconds = sum((b[0] - a[0]) * a[1] for a, b in zip(occupancy, occupancy[1:]))
                return {
                    "scope": "Delayed localhost HTTP, synthetic captures, real digest validation; no live-service or endurance claim",
                    "version": VERSION, "python": platform.python_version(), "platform": platform.platform(),
                    "source_root": str(args.source_root.resolve()), "workers": config.workers,
                    "physical_spacing_seconds": config.download_delay, "median_fixture_latency_seconds": args.median_seconds,
                    "latency_sigma": 0.3, "seed": args.seed, "captures": args.count,
                    "validated_saves": saved, "expected_missing": expected_missing,
                    "physical_requests_received": len(requests), "elapsed_seconds": elapsed,
                    "validated_saves_per_second": saved / elapsed, "requests_per_second": len(requests) / elapsed,
                    "mean_server_in_flight": occupancy_seconds / elapsed, "max_server_in_flight": maximum_inflight,
                    "cpu_seconds": time.process_time() - cpu, "resource_samples": resources,
                    "segment_rates": phases, "sha256_all_saved_files_verified": True,
                    "sqlite_integrity_check": "ok",
                }
            finally:
                database.close()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)
        reset_shared_traffic_state_for_tests()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--workers", type=int, default=10)
    parser.add_argument("--count", type=int, default=240)
    parser.add_argument("--median-seconds", type=float, default=2.0)
    parser.add_argument("--body-bytes", type=int, default=46000)
    parser.add_argument("--seed", type=int, default=17)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not 1 <= args.workers <= 64 or args.count < 60 or args.median_seconds <= 0 or args.body_bytes < 0:
        parser.error("workers must be 1..64, count >= 60, median > 0, and body bytes >= 0")
    result = run(args)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
