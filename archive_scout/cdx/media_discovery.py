"""Resumable CDX-only media URL inventory for a domain-list file."""

from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import closing
from datetime import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
import threading
import time

from ..constants import VERSION
from ..database.lease import project_lease
from ..domains import canonical_host
from ..downloads.rate_limit import SharedFixedRateLimiter, shared_host_gate
from ..events import ProgressEvent, Stopped
from ..utils import normalize_cdx_date
from .client import (
    HttpClient, PermanentRequestError, RateLimitDeferred,
    TransientRequestError, summarize_cdx_error,
)
from .discovery import _import_chunk, _stamp
from .media_formats import MEDIA_KINDS
from .media_pages import PAGE_BYTES, VERIFIED_WIDTH, collect
from .media_stream import Stream

WORKERS = 4
BUFFER_BUDGET = 32 * 1024 * 1024



def _media_domain(line: bytes) -> str:
    value = line.decode("utf-8-sig").strip()
    if not value.startswith("*.") or not value.endswith("/*"):
        return ""
    host = value[2:-2]
    if host != host.strip() or any(char in host for char in ":/@*?&#[]\\"):
        return ""
    return canonical_host(host)


def _failure(db, job, error, gate):
    state = "pending"
    failures = job["failures"]
    limit = job["page_limit"]
    delay = max(1., gate.remaining())
    if isinstance(error, PermanentRequestError):
        state = "blocked" if error.category in {"robots_blocked", "wayback_excluded"} else "deferred"
    elif isinstance(error, RateLimitDeferred) or gate.remaining() > 0:
        # The HTTP owner already recorded this shared deadline.
        delay = max(delay, float(getattr(error, "waited", 0) or 0))
        if delay > 300:
            state = "deferred"
    else:
        failures += 1
        delay = min(120., 2. ** min(7, failures))
        if (not VERIFIED_WIDTH and limit > 100 and (error.status == 504 or error.read_timed_out
                or "budget" in str(error).lower())):
            limit = max(100, limit // 2)
        elif failures >= 4:
            state = "deferred"
    with db:
        db.execute("""UPDATE domains SET state=?,failures=?,due=?,reason=?,page_limit=?,generation=generation+1
            WHERE id=? AND generation=? AND state='pending'""",
            (state, failures, time.time() + delay, summarize_cdx_error(error), limit, job["id"], job["generation"]))


def _scan(db, stream, client, start, end, kind, stop, callback, check_input):
    # A future retains its byte reservation until commit/discard. Only one
    # per domain, so a missing frontier can never be displaced by successors.
    capacity = min(WORKERS, BUFFER_BUDGET // PAGE_BYTES)
    active = {}
    lines = processed = retries = 0
    last_update = 0.
    with ThreadPoolExecutor(max_workers=capacity, thread_name_prefix="scout-media-index") as pool:
        while not stop.is_set():
            check_input()
            gate = client.host_gate
            pause = gate.remaining()
            if pause > 300 and not active:
                return
            if not pause and len(active) < capacity:
                busy = {job["id"] for job in active.values()}
                pending = db.execute("""SELECT * FROM domains WHERE state='pending' AND due<=?
                    ORDER BY due,id LIMIT ?""", (time.time(), capacity)).fetchall()
                for job in pending:
                    if job["id"] in busy:
                        continue
                    future = pool.submit(collect, client, job, start, end, kind, VERIFIED_WIDTH)
                    active[future] = job
                    if len(active) >= capacity:
                        break
            if callback and time.monotonic() - last_update >= 2:
                callback(ProgressEvent("discovery",
                    f"{processed:,} CDX rows checked, {lines:,} candidate lines written, "
                    f"{retries:,} failed requests, {len(active)} in flight. Shared wait {pause:.1f}s."))
                last_update = time.monotonic()
            if not active:
                due = db.execute("SELECT MIN(due) FROM domains WHERE state='pending'").fetchone()[0]
                if due is None:
                    return
                stop.wait(min(1., max(.05, pause, due - time.time())))
                continue
            ready, pending = wait(active, timeout=.25, return_when=FIRST_COMPLETED)
            for task in sorted(ready, key=lambda f: active[f]["id"]):
                job = active.pop(task)
                if stop.is_set():
                    raise Stopped
                check_input()
                try:
                    changes, data = task.result()
                except (TransientRequestError, PermanentRequestError) as error:
                    _failure(db, job, error, gate)
                    retries += 1
                else:
                    stream.commit(job, changes, data)
                    lines += changes.get("lines", job["lines"]) - job["lines"]
                    processed += changes.get("records", job["records"]) - job["records"]
                    del data
            # Drop completed Future references before admitting more pages.
            ready.clear()
            pending.clear()
            task = future = None
    raise Stopped


def _counts(db):
    counts = dict(db.execute("SELECT state,COUNT(*) FROM domains GROUP BY state"))
    done = counts.pop("done", 0)
    left = sum(counts.values())
    lines, rows, overflow = db.execute("SELECT SUM(lines),SUM(records),SUM(overflow) FROM domains").fetchone()
    counts.update(matches=lines, records=rows, carry_overflow=overflow, complete=done, unfinished_domains=left,
                  input_read_to_end=True, complete_scope=not left, exhaustive_video_coverage_verified=False,
                  inventory_method="cdx_metadata_numbered" if VERIFIED_WIDTH else "cdx_metadata_cursor")
    if left:
        counts["first_unresolved"] = db.execute(
            "SELECT reason FROM domains WHERE state!='done' ORDER BY id LIMIT 1").fetchone()[0]
    return counts



def run_media_discovery(domain_file, output_dir, media_kind, from_date="1996", to_date=None,
                        *, requests_per_second=1.0, stop_event=None, callback=None):
    if media_kind not in MEDIA_KINDS:
        raise ValueError("Choose Images or Videos.")
    start = normalize_cdx_date(from_date, end=False)
    end = normalize_cdx_date(to_date or str(datetime.now().year), end=True)
    if start > end:
        raise ValueError("The start date must be on or before the end date.")
    if not math.isfinite(requests_per_second) or not 0 < requests_per_second <= 8:
        raise ValueError("Requests per second must be above zero and at most 8.")
    stop = stop_event or threading.Event()
    source_path = Path(domain_file).expanduser().resolve(strict=True)
    if source_path.suffix.casefold() != ".txt" or not source_path.is_file():
        raise ValueError("Select a text file with one *.example.com/* pattern per line.")
    with source_path.open("rb") as source:
        stamp = _stamp(os.fstat(source.fileno()))
        contents = hashlib.sha256()
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            if stop.is_set():
                raise Stopped
            contents.update(chunk)
        scope = json.dumps(["domain-media-v3", contents.hexdigest(), media_kind, start, end, VERIFIED_WIDTH])
        root = Path(output_dir).expanduser().resolve() / hashlib.sha256(scope.encode()).hexdigest()[:20]
        paths = {"urls": root / "indexed_urls.txt"}

        def check_input():
            current = os.fstat(source.fileno())
            if _stamp(current) != stamp or not os.path.samestat(current, source_path.stat()):
                raise ValueError("Domain list changed. Restart with the updated file.")

        with (project_lease(root), closing(sqlite3.connect(root / "media_discovery.sqlite3")) as db,
              closing(Stream(db, paths["urls"], scope)) as stream):
            check_input()
            if callback:
                callback(ProgressEvent("discovery", "Checking *.example.com/* entries in the domain list."))
            while _import_chunk(db, source, stamp, stop, parse_domain=_media_domain, strict=True):
                pass
            if not db.execute("SELECT 1 FROM domains LIMIT 1").fetchone():
                raise ValueError("The domain list has no *.example.com/* entries.")
            check_input()
            with db:
                db.execute("UPDATE domains SET state='pending',failures=0 WHERE state='deferred'")
            if db.execute("SELECT 1 FROM domains WHERE state='pending' LIMIT 1").fetchone():
                client = HttpClient(
                    SharedFixedRateLimiter(1 / requests_per_second), 1, 45,
                    f"ArchiveScout/{VERSION} public web archive research client", stop,
                    connect_timeout=15, read_timeout=45, pool_size=WORKERS,
                    host_gate=shared_host_gate(), rate_limit_attempts=1, rate_limit_max_wait=300,
                    coordinated_connection_recovery=True,
                )
                try:
                    _scan(db, stream, client, start, end, media_kind, stop, callback, check_input)
                finally:
                    client.close()
            check_input()
            stream.check()
            counts = _counts(db)
    return paths, counts
