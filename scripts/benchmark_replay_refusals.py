"""Local replay refusal/Stop fixture; never evidence of live-service capacity.

The socket hook routes selected dials to an actually closed loopback listener.
The resulting error is a native TCP connection refusal, not an HTTP error or a
fabricated exception. Optional refusal latency is explicitly simulated. Run
baseline and candidate in separate processes with identical arguments.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import platform
import random
import socket
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch


def payload(number: int) -> bytes:
    return f"<html><body>needle capture {number} ".encode() + b"x" * 2048 + b"</body></html>"


def run(args):
    sys.path.insert(0, str(args.source_root.resolve()))
    from archive_scout.cdx.indexer import save_coverage_state
    from archive_scout.cdx.parameters import cdx_query_signature
    from archive_scout.config import NetworkConfig, ProjectConfig
    from archive_scout.database.connection import open_database
    from archive_scout.database.repositories import (
        get_or_create_target, upsert_captures, get_or_create_keyword_set, start_scan_run,
    )
    from archive_scout.downloads.downloader import download_archive
    from archive_scout.downloads.diagnostics import _process_memory
    from archive_scout.downloads.rate_limit import reset_shared_traffic_state_for_tests
    from archive_scout.events import Stopped

    lock = threading.Lock()
    rng = random.Random(args.seed)
    dials, arrivals, accepted, saves, resources = [], [], [], [], []
    started = time.monotonic()
    stop = threading.Event()
    tcp_connect = socket.socket.connect

    class Server(ThreadingHTTPServer):
        daemon_threads = True
        request_queue_size = 64

        def get_request(self):
            pair = super().get_request()
            with lock:
                accepted.append(time.monotonic() - started)
            return pair

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            number = int(self.path.rsplit("/", 1)[-1])
            with lock:
                arrivals.append((number, time.monotonic() - started))
            time.sleep(args.latency)
            body = payload(number)
            try:
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                if not args.keepalive:
                    self.send_header("Connection", "close")
                    self.close_connection = True
                self.end_headers()
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass  # Expected when Stop cancels a response in flight.

        def log_message(self, *_):
            pass

    server = Server(("127.0.0.1", 0), Handler)
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()
    closed = socket.socket()
    closed.bind(("127.0.0.1", 0))
    closed.listen(1)
    refused_port = closed.getsockname()[1]
    closed.close()

    def connect(sock, address):
        if not (isinstance(address, tuple) and address[0] == "127.0.0.1"
                and address[1] == server.server_port):
            return tcp_connect(sock, address)
        now = time.monotonic()
        with lock:
            refuse = (now - started < args.outage_seconds if args.outage_seconds
                      else rng.random() < args.refusal_probability)
            item = {"at": now - started, "selected_refusal": refuse, "native_refusal": False}
            dials.append(item)
        try:
            return tcp_connect(sock, (address[0], refused_port) if refuse else address)
        except ConnectionRefusedError:
            with lock:
                item["native_refusal"] = True
            # Models occupied connect time; this is not a native Windows test.
            time.sleep(max(0.0, args.refusal_latency - (time.monotonic() - now)))
            raise

    def progress(event):
        detail = event.detail or {}
        if event.stage == "download" and detail.get("new_saves", 0):
            n = int(detail["new_saves"])
            if not saves or saves[-1][0] != n:
                saves.append((n, time.monotonic() - started))
        elapsed = time.monotonic() - started
        if len(resources) < 3 and elapsed >= (len(resources) + 1) * args.seconds / 3:
            resources.append({"at": elapsed, "threads": threading.active_count(), **_process_memory()})

    timer = None
    try:
        with tempfile.TemporaryDirectory(prefix="scout-refusal-") as folder:
            root = Path(folder)
            cfg = ProjectConfig(root, ["example.test/*"], ["needle"], workers=args.workers,
                from_date="2001", to_date="2001", download_delay=0.125,
                network=NetworkConfig(backend="httpx", trust_environment=False)).normalized()
            db = open_database(root)
            try:
                count = 10000
                target = get_or_create_target(db, cfg.targets[0])
                signature = cdx_query_signature(cfg)
                with db:
                    keyword_set = get_or_create_keyword_set(db, cfg.keyword_set_name, cfg.keywords)
                    scan_run = start_scan_run(db, keyword_set, "Refusal fixture", 0, "download")
                    upsert_captures(db, (("20010101000000", f"http://example.test/{n}", "text/html", "200",
                        base64.b32encode(hashlib.sha1(payload(n)).digest()).decode(), len(payload(n)))
                        for n in range(count)), target, signature)
                    save_coverage_state(db, target, signature, cfg.from_date, cfg.to_date,
                                        None, True, count, None)
                reset_shared_traffic_state_for_tests()
                started = time.monotonic()
                cpu = time.process_time()
                timer = threading.Timer(args.seconds, stop.set)
                timer.start()
                with patch.object(socket.socket, "connect", connect), patch(
                        "archive_scout.downloads.downloader.replay_url", side_effect=
                        lambda stamp, url, modifier="id_": f"http://127.0.0.1:{server.server_port}/" + url.rsplit("/", 1)[-1]):
                    try:
                        download_archive(cfg, db, scan_run, stop, progress, acquire_only=False)
                    except Stopped:
                        pass
                elapsed = time.monotonic() - started
                states = dict(db.execute("SELECT state,COUNT(*) FROM captures GROUP BY state"))
                rows = db.execute("SELECT original_url,state FROM captures WHERE state IN ('downloaded','downloaded_unscanned')").fetchall()
                files = list((root / "captures").rglob("*.txt"))
                actual = {hashlib.sha256(p.read_bytes()).hexdigest() for p in files}
                expected = {hashlib.sha256(payload(int(row[0].rsplit('/', 1)[-1]))).hexdigest() for row in rows}
                integrity = db.execute("PRAGMA integrity_check").fetchone()[0]
                if integrity != "ok" or not expected.issubset(actual):
                    raise AssertionError("Committed capture bytes/identity or SQLite integrity failed")
                # Interrupted publication may leave a receipt for restart. Report
                # it rather than silently calling that file a committed save.
                committed = len(rows)
                unique_received = {n for n, _ in arrivals}
                known_bodies = {hashlib.sha256(payload(n)).hexdigest() for n in unique_received}
                if not actual.issubset(known_bodies):
                    raise AssertionError("Saved bytes are not one of the independent expected payloads")
                fractions = []
                for phase in range(3):
                    low, high = phase * args.seconds / 3, (phase + 1) * args.seconds / 3
                    before = max((n for n, t in saves if t <= low), default=0)
                    after = max((n for n, t in saves if t <= high), default=before)
                    fractions.append({"phase": ("early", "middle", "late")[phase],
                        "reported_saves": after - before, "seconds": high - low})
                return {
                    "scope": "Linux loopback native refused TCP dials; optional simulated refusal duration; short scanner-enabled run, not live/endurance proof",
                    "source_root": str(args.source_root.resolve()), "python": platform.python_version(),
                    "platform": platform.platform(), "seed": args.seed, "workers": args.workers,
                    "pacing_seconds": 0.125, "measurement_seconds": args.seconds,
                    "total_seconds_including_stop_drain": elapsed,
                    "stop_drain_seconds": max(0.0, elapsed - args.seconds),
                    "refusal_probability": args.refusal_probability, "outage_seconds": args.outage_seconds,
                    "simulated_refusal_latency_seconds": args.refusal_latency,
                    "reply_latency_seconds": args.latency, "keepalive": args.keepalive,
                    "tcp_dial_attempts": len(dials), "native_refusals": sum(d['native_refusal'] for d in dials),
                    "accepted_tcp_connections": len(accepted), "http_requests_received": len(arrivals),
                    "committed_validated_saves": committed, "committed_saves_per_second": committed / elapsed,
                    "committed_scanned": states.get('downloaded', 0), "capture_states": states,
                    "scan_match_rows": db.execute('SELECT COUNT(*) FROM document_matches WHERE scan_run_id=?', (scan_run,)).fetchone()[0],
                    "retry_schedule_entries": db.execute('SELECT COUNT(*) FROM text_retry_schedule').fetchone()[0],
                    "retained_files": len(files), "retained_uncommitted_files": len(actual - expected),
                    "all_retained_file_hashes_verified": True, "sqlite_integrity_check": integrity,
                    "cpu_seconds": time.process_time() - cpu, "resources": resources,
                    "segment_saves": fractions, "dial_trace": dials,
                    "server_arrival_trace": arrivals,
                }
            finally:
                db.close()
    finally:
        stop.set()
        if timer is not None:
            timer.cancel()
            timer.join()
        server.shutdown()
        server.server_close()
        server_thread.join(timeout=3)
        reset_shared_traffic_state_for_tests()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--seconds", type=float, default=45)
    parser.add_argument("--workers", type=int, default=10)
    parser.add_argument("--seed", type=int, default=17)
    parser.add_argument("--refusal-probability", type=float, default=0.65)
    parser.add_argument("--refusal-latency", type=float, default=2.44)
    parser.add_argument("--outage-seconds", type=float, default=0)
    parser.add_argument("--latency", type=float, default=2)
    parser.add_argument("--keepalive", action="store_true")
    options = parser.parse_args()
    if (options.seconds <= 0 or not 0 <= options.refusal_probability <= 1
            or not 1 <= options.workers <= 64 or options.latency < 0
            or options.refusal_latency < 0 or not 0 <= options.outage_seconds < options.seconds):
        parser.error("invalid duration, worker, or refusal settings")
    result = run(options)
    options.output.parent.mkdir(parents=True, exist_ok=True)
    options.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({k: v for k, v in result.items() if not k.endswith('_trace')}, indent=2))
