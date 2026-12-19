"""Offline media-index comparison using the real scheduler, parser and append journal.

No external requests. Synthetic get() has a configurable local pacing clock
and service delay. Run from a source checkout on a disposable machine.
"""
from __future__ import annotations

import argparse
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import threading
import time
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from archive_scout.cdx import media_discovery as d
from archive_scout.cdx.media_pages import FIELDS
from archive_scout.cdx.media_stream import Stream
from archive_scout.downloads.rate_limit import FixedRateLimiter, SharedHostGate


class LegacyQueue:
    """Old due/ID priority, isolated from other protocol changes."""
    def __init__(self, db):
        self.db = db

    def take(self, busy, now):
        for job in self.db.execute(
                "SELECT * FROM domains WHERE state='pending' AND due<=? "
                "ORDER BY due,id LIMIT ?", (now, len(busy)+1)):
            if job["id"] not in busy:
                return job
        return None


class SyntheticClient:
    def __init__(self, sizes, spacing, latency):
        self.sizes, self.latency = sizes, latency
        self.stop = threading.Event()
        self.host_gate = SharedHostGate()
        self.limiter = FixedRateLimiter(spacing)
        self.lock = threading.Lock()
        self.calls = 0
        self.transport = self

    def snapshot(self):
        with self.lock:
            return {"physical_request_calls": self.calls}

    def get(self, url, max_bytes, accept):
        self.limiter.wait(self.stop)
        with self.lock:
            self.calls += 1
        if self.latency:
            self.stop.wait(self.latency)
        q = parse_qs(urlsplit(url).query)
        domain = q["url"][0]
        start = int(q.get("resumeKey", ["0"])[0])
        count = self.sizes[domain]
        end = min(count, start+int(q["limit"][0]))
        rows = [[f"{domain}/{i:08d}", "20010101000000",
                 f"https://{domain}/{i:08d}.mp4" if i % 100 == 0 else f"https://{domain}/{i:08d}.html",
                 "video/mp4" if i % 100 == 0 else "text/html", "200"]
                for i in range(start, end)]
        data = [FIELDS, *rows]
        if end < count:
            data.extend([[], [str(end)]])
        # Baseline reader conservatively refuses exact full terminal pages.
        # Fixture sizes are chosen to avoid that ambiguous framing.
        return {"status": 200, "data": json.dumps(data).encode(), "final_url": url}


def execute(sizes, policy, limit, spacing, latency, workers):
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        with closing(sqlite3.connect(root/"private.db")) as db, closing(
                Stream(db, root/"indexed_urls.txt", "offline")) as stream:
            with db:
                db.executemany("INSERT INTO domains(domain,page_limit) VALUES (?,?)",
                               ((domain, limit) for domain in sizes))
            client = SyntheticClient(sizes, spacing, latency)
            milestones = {}
            start = time.monotonic()

            def report(event):
                stats = event.detail["media_snapshot"]
                for pct in (10, 50, 90, 100):
                    if stats["done"]*100 >= pct*len(sizes) and pct not in milestones:
                        milestones[pct] = {"seconds": time.monotonic()-start,
                                           "calls": client.calls, "records": stats["records"]}

            with patch.object(d, "FairQueue", LegacyQueue if policy == "legacy_order" else d.FairQueue), \
                    patch.object(d, "WORKERS", workers):
                progress = d.MediaProgress(db, stream, report, "20010101000000",
                                           "20011231235959", "videos", spacing)
                transition = progress.transition

                def record_transition(job, changes, *, page=False):
                    transition(job, changes, page=page)
                    for pct in (10, 50, 90, 100):
                        if progress.counts["done"]*100 >= pct*len(sizes) and pct not in milestones:
                            milestones[pct] = {"seconds": time.monotonic()-start,
                                               "calls": client.calls, "records": progress.rows}
                progress.transition = record_transition
                d._scan(db, stream, client, progress.start, progress.end, "videos",
                        client.stop, report, lambda: None, progress)
                progress.active = 0
                progress.emit(force=True, phase="finished")
            duration = time.monotonic()-start
            counts = d._counts(db)
            expected_rows = sum(sizes.values())
            expected = sorted(f"https://{domain}/{i:08d}.mp4"
                              for domain, count in sizes.items() for i in range(0,count,100))
            actual = sorted(stream.path.read_text(encoding="utf-8").splitlines())
            if not counts["complete_scope"] or counts["records"] != expected_rows or actual != expected:
                raise AssertionError(f"Coverage mismatch for {policy}, limit={limit}")
            return dict(policy=policy, limit=limit, spacing_seconds=spacing,
                        workers=workers, elapsed_seconds=duration, physical_calls=client.calls,
                        completed=counts["complete"], records=counts["records"],
                        output_sha256=hashlib.sha256("\n".join(actual).encode()).hexdigest(),
                        milestones=milestones, failed_tasks=progress.failures,
                        commit_seconds=progress.commit_seconds)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--domains", type=int, default=40)
    parser.add_argument("--spacing", type=float, default=0.,
                        help="Synthetic request spacing. Use 0.75 or 2.5 to measure fixed pacing.")
    parser.add_argument("--latency", type=float, default=0.)
    parser.add_argument("--workers", type=int, choices=(2,4), default=4)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if not (1 <= args.domains <= 35525 and args.spacing >= 0 and args.latency >= 0
            and 1 <= args.repeats <= 10):
        parser.error("Invalid workload")
    # Non-multiple tails keep the terminal proof unambiguous.
    sizes = {f"d{i:05d}.test": (18501 if i % 20 == 0 else 13001 if i % 5 == 0 else 61)
             for i in range(args.domains)}
    profiles = [("legacy_order",5000),("fair",5000),("fair",10000),("fair",20000)]
    for trial in range(args.repeats):
        for policy, limit in (profiles if trial % 2 == 0 else reversed(profiles)):
            result = execute(sizes, policy, limit, args.spacing, args.latency, args.workers)
            result["repeat"] = trial+1
            print(json.dumps(result), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
