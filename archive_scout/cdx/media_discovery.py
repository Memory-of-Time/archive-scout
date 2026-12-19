"""Resumable CDX-only media URL inventory for a domain-list file."""

from __future__ import annotations

from collections import Counter
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import closing
from datetime import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
import tempfile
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
    TransientRequestError, MalformedCDXResponse, ResponseByteBudgetExceeded,
    DecodedByteBudgetExceeded,
)
from .discovery import _import_chunk, _stamp
from .media_formats import MEDIA_KINDS
from .media_pages import PAGE_BYTES, VERIFIED_WIDTH, collect
from .media_stream import Stream, FRESH, CONTINUATION, RETRY

WORKERS = 4
BUFFER_BUDGET = 32 * 1024 * 1024
DEFAULT_SPACING = 0.75
DEFAULT_REQUESTS_PER_SECOND = 1 / DEFAULT_SPACING
ROTATION = ((FRESH, 'media_fresh_ready'), (CONTINUATION, 'media_cont_ready'),
            (FRESH, 'media_fresh_ready'), (RETRY, 'media_retry_ready'))



def _media_domain(line: bytes) -> str:
    value = line.decode("utf-8-sig").strip()
    if not value.startswith("*.") or not value.endswith("/*"):
        return ""
    host = value[2:-2]
    if host != host.strip() or any(char in host for char in ":/@*?&#[]\\"):
        return ""
    return canonical_host(host)


def _failure_category(error):
    if isinstance(error, RateLimitDeferred):
        return "host_control"
    if isinstance(error, PermanentRequestError):
        return error.category
    if isinstance(error, (ResponseByteBudgetExceeded, DecodedByteBudgetExceeded)):
        return "byte_overflow"
    if isinstance(error, MalformedCDXResponse):
        return "invalid_cdx"
    causes = []
    current = error
    while current is not None and len(causes) < 8:
        causes.append(type(current).__name__)
        current = current.__cause__ or current.__context__
    if "PoolTimeout" in causes or "EmptyPoolError" in causes:
        return "pool_timeout"
    if error.status == 504:
        return "http_504"
    if error.connection_failed:
        return "connection"
    if error.read_timed_out:
        return "read_timeout"
    if error.timed_out:
        return "timeout"
    if error.status:
        return f"http_{error.status}"
    return "transient"


def _failure(db, job, error, gate):
    state = "pending"
    failures = job["failures"]
    limit = job["page_limit"]
    pressure = job["pressure_streak"]
    category = _failure_category(error)
    now = time.time()
    due = max(job["due"], now + max(1., gate.remaining()))
    if isinstance(error, PermanentRequestError):
        state = "blocked" if error.category in {"robots_blocked", "wayback_excluded"} else "deferred"
        pressure = 0
    elif isinstance(error, RateLimitDeferred):
        # waited is historical duration; the absolute provider deadline is
        # authoritative. Unsent admission deferrals do not spend local retries.
        due = max(due, float(error.not_before_epoch or 0))
        if due - now > 300:
            state = "deferred"
    else:
        # A concurrent host pause must not erase this independent failure.
        failures += 1
        due = max(due, now + min(120., 2. ** min(7, failures)))
        pressure = pressure + 1 if category in {"http_504", "read_timeout"} else 0
        if not VERIFIED_WIDTH and limit > 100 and (category == "byte_overflow" or pressure >= 2):
            limit = max(100, limit // 2)
            pressure = 0
        if failures >= 4:
            state = "deferred"
    reason = category
    if isinstance(error, MalformedCDXResponse) and category == "invalid_cdx":
        message = str(error)
        # Fixed reader messages only. Never include raw rows or cursor text.
        if message in {"CDX response empty", "Invalid CDX JSON", "Unexpected CDX header",
                       "Unproven terminal page", "Out-of-scope original", "Unordered CDX rows",
                       "Invalid or repeated cursor", "Repeated CDX cursor cycle",
                       "Repeated CDX page", "Backwards page boundary",
                       "CDX redirect changed metadata scope", "CDX effective URL changed metadata scope",
                       "Invalid key or timestamp", "Invalid original or timestamp",
                       "Invalid status", "Malformed CDX row or continuation"}:
            reason += ": " + message
    changes = dict(state=state, failures=failures, due=due, reason=reason,
                   page_limit=limit, healthy_pages=0, pressure_streak=pressure)
    with db:
        sql = "UPDATE domains SET generation=generation+1," + ",".join(k+"=?" for k in changes)
        if db.execute(sql + " WHERE id=? AND generation=? AND state='pending'",
                      (*changes.values(), job["id"], job["generation"])).rowcount != 1:
            raise ValueError("Stale failed media page")
    return changes, category


def _classify(job):
    if job["state"] != "pending":
        return job["state"]
    if job["failures"] or job["reason"]:
        return "retry"
    if job["pos"] or job["cursor"] or job["blocks"] is not None:
        return "continuing"
    return "fresh"


class FairQueue:
    """A bounded seek per work class, with rotation advanced on admission."""
    def __init__(self, db):
        self.db = db
        self.position = 0

    def take(self, busy, now):
        for step in range(len(ROTATION)):
            index = (self.position + step) % len(ROTATION)
            predicate, name = ROTATION[index]
            rows = self.db.execute(
                f"SELECT * FROM domains INDEXED BY {name} WHERE {predicate} AND due<=? "
                "ORDER BY due,id LIMIT ?", (now, len(busy) + 1))
            for job in rows:
                if job["id"] not in busy:
                    self.position = (index + 1) % len(ROTATION)
                    return job
        return None


class MediaProgress:
    """Coordinator-owned cumulative totals and bounded session counters."""
    def __init__(self, db, stream, callback, start, end, kind, spacing):
        self.db, self.stream, self.callback = db, stream, callback
        self.started = self.last_page = time.monotonic()
        self.last_update = 0.
        self.counts = Counter()
        self.rows = self.lines = self.pages = 0
        for state, size, rows, lines, pages in db.execute(
                "SELECT state,COUNT(*),SUM(records),SUM(lines),SUM(pos) FROM domains GROUP BY state"):
            self.counts[state] = size
            self.rows += rows
            self.lines += lines
            self.pages += pages
        self.total = sum(self.counts.values())
        for predicate, name in ((FRESH, "fresh"), (CONTINUATION, "continuing"), (RETRY, "retry")):
            self.counts[name] = db.execute(f"SELECT COUNT(*) FROM domains WHERE {predicate}").fetchone()[0]
        self.session_rows = self.session_lines = self.session_pages = 0
        self.tasks = self.failures = self.controls = 0
        self.errors = Counter()
        self.measured = Counter()
        self.measurement_counts = Counter()
        self.task_seconds = self.commit_seconds = 0.
        self.client = None
        self.active = 0
        self.last_snapshot = None
        self.sampled_wait_seconds = 0.0
        self.last_gate_sample = self.started
        self.was_paused = False
        self.start, self.end, self.kind, self.spacing = start, end, kind, spacing

    def transition(self, job, changes, *, page=False):
        old = _classify(job)
        updated = dict(job)
        if page:
            updated.update(failures=0, reason="")
        updated.update(changes)
        new = _classify(updated)
        if old != new:
            self.counts[old] -= 1
            self.counts[new] += 1
        if page:
            rows = updated["records"] - job["records"]
            lines = updated["lines"] - job["lines"]
            self.rows += rows
            self.lines += lines
            self.pages += updated["pos"] - job["pos"]
            self.session_rows += rows
            self.session_lines += lines
            self.session_pages += 1
            self.last_page = time.monotonic()

    def observe_pause(self, pause):
        now = time.monotonic()
        if self.was_paused:
            self.sampled_wait_seconds += now - self.last_gate_sample
        self.last_gate_sample = now
        self.was_paused = pause > 0

    def emit(self, *, force=False, phase="indexing"):
        now = time.monotonic()
        if not force and now - self.last_update < 2:
            return
        gate, transport = {}, {}
        if self.client is not None:
            gate = self.client.host_gate.snapshot() if hasattr(self.client.host_gate, "snapshot") else {}
            transport = self.client.transport.snapshot() if hasattr(self.client, "transport") else {}
            gate = gate if isinstance(gate, dict) else {}
            transport = transport if isinstance(transport, dict) else {}
        elapsed = max(.001, now - self.started)
        due = self.db.execute(
            "SELECT MIN(due) FROM domains INDEXED BY media_retry_ready WHERE " + RETRY).fetchone()[0]
        offset = self.db.execute("SELECT offset FROM stream WHERE id=1").fetchone()[0]
        snapshot = dict(
            phase=phase, as_of_epoch=time.time(), output=str(self.stream.path),
            committed_offset=offset, from_date=self.start, to_date=self.end,
            media_kind=self.kind, spacing_seconds=self.spacing,
            total_domains=self.total, done=self.counts["done"], fresh=self.counts["fresh"],
            continuing=self.counts["continuing"], retry=self.counts["retry"],
            deferred=self.counts["deferred"], blocked=self.counts["blocked"],
            records=self.rows, matches=self.lines, committed_frontiers=self.pages,
            session_rows=self.session_rows, session_lines=self.session_lines,
            session_pages=self.session_pages, logical_tasks=self.tasks,
            failed_tasks=self.failures, control_deferrals=self.controls, failure_categories=dict(self.errors),
            elapsed_seconds=round(elapsed, 2), rows_per_second=round(self.session_rows/elapsed, 2),
            seconds_since_page=round(now-self.last_page, 2), outstanding_tasks=self.active,
            oldest_retry_due_epoch=due, task_seconds_sum=round(self.task_seconds, 2),
            commit_seconds_sum=round(self.commit_seconds, 2),
            measured_totals={k: round(v, 3) for k, v in self.measured.items()},
            measurement_counts=dict(self.measurement_counts),
            physical_request_calls=transport.get("physical_request_calls"),
            physical_backend_attempts=transport.get("physical_backend_attempts"),
            response_headers_received=transport.get("response_headers_received"),
            host_wait_seconds=gate.get("remaining_pause", 0),
            sampled_shared_wait_seconds=round(self.sampled_wait_seconds, 2),
            host_wait_reason=gate.get("reason"), recovery_probe=gate.get("recovery_probe"),
        )
        message = (f"{snapshot['done']:,}/{self.total:,} domains complete | "
                   f"{self.rows:,} CDX rows, {self.lines:,} candidate lines | "
                   f"{snapshot['rows_per_second']:.1f} session rows/s | "
                   f"{snapshot['fresh']:,} fresh, {snapshot['continuing']:,} continuing, "
                   f"{snapshot['retry']:,} retry, {snapshot['deferred']:,} deferred, "
                   f"{snapshot['blocked']:,} blocked | {self.session_pages:,} session pages, "
                   f"{self.failures:,} failed tasks, {self.controls:,} control deferrals, "
                   f"{self.active} outstanding. Shared wait {snapshot['host_wait_seconds']:.1f}s.")
        self.last_snapshot = snapshot
        if self.callback:
            self.callback(ProgressEvent("discovery", message, self.counts["done"], self.total,
                                        detail={"media_snapshot": snapshot}))
        self.last_update = now


def _scan(db, stream, client, start, end, kind, stop, callback, check_input, progress=None):
    capacity = min(WORKERS, BUFFER_BUDGET // PAGE_BYTES)
    queue = FairQueue(db)
    active = {}
    probe_task = None
    progress = progress or MediaProgress(db, stream, callback, start, end, kind, DEFAULT_SPACING)
    progress.client = client
    with ThreadPoolExecutor(max_workers=capacity, thread_name_prefix="scout-media-index") as pool:
        while not stop.is_set():
            check_input()
            gate = client.host_gate
            pause = gate.remaining()
            progress.observe_pause(pause)
            if pause > 300 and not active:
                return
            available = capacity - len(active)
            slots = gate.dispatch_slots(available) if hasattr(gate, "dispatch_slots") else available
            if not isinstance(slots, int):
                slots = available
            gate_state = gate.snapshot() if slots == 1 and hasattr(gate, "snapshot") else {}
            probing = isinstance(gate_state, dict) and gate_state.get("probe_required")
            if probing and probe_task in active:
                slots = 0
            if not pause and slots > 0:
                busy = {job["id"] for job, _, _ in active.values()}
                for _ in range(min(available, slots)):
                    job = queue.take(busy, time.time())
                    if job is None:
                        break
                    metrics = {}
                    future = pool.submit(collect, client, job, start, end, kind, VERIFIED_WIDTH, metrics)
                    active[future] = (job, time.monotonic(), metrics)
                    busy.add(job["id"])
                    progress.tasks += 1
                    if probing:
                        probe_task = future
                        break
            progress.active = len(active)
            progress.emit()
            if not active:
                due = db.execute("SELECT MIN(due) FROM domains WHERE state='pending'").fetchone()[0]
                if due is None:
                    return
                stop.wait(min(1., max(.1, pause, due - time.time())))
                continue
            ready, pending = wait(active, timeout=.25, return_when=FIRST_COMPLETED)
            for task in sorted(ready, key=lambda f: active[f][0]["id"]):
                job, submitted, metrics = active.pop(task)
                progress.task_seconds += time.monotonic() - submitted
                for key, value in metrics.items():
                    progress.measured[key] += value
                    progress.measurement_counts[key] += 1
                if stop.is_set():
                    raise Stopped
                check_input()
                try:
                    changes, data = task.result()
                except (TransientRequestError, PermanentRequestError) as error:
                    changes, category = _failure(db, job, error, gate)
                    progress.errors[category] += 1
                    progress.transition(job, changes)
                    if isinstance(error, RateLimitDeferred):
                        progress.controls += 1
                    else:
                        progress.failures += 1
                    if isinstance(error, PermanentRequestError) and error.category == "invalid_index_parameters":
                        raise ValueError("CDX rejected the media query parameters. Checkpoint retained.") from None
                else:
                    before = time.monotonic()
                    stream.commit(job, changes, data)
                    progress.commit_seconds += time.monotonic() - before
                    progress.transition(job, changes, page=True)
                    del data
            ready.clear()
            pending.clear()
            task = future = None
    raise Stopped


def write_media_snapshot(snapshot):
    """Export the coordinator's last committed counters without reading the TXT."""
    target = Path(snapshot["output"]).parent / "media_index_snapshot.json"
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", newline="\n",
                                         dir=target.parent, prefix=".media-report-", delete=False) as out:
            temporary = Path(out.name)
            json.dump(snapshot, out, ensure_ascii=False, indent=2)
            out.write("\n")
            out.flush()
        os.replace(temporary, target)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return target


def _counts(db):
    counts = dict(db.execute("SELECT state,COUNT(*) FROM domains GROUP BY state"))
    done = counts.pop("done", 0)
    left = sum(counts.values())
    lines, rows, overflow = db.execute("SELECT COALESCE(SUM(lines),0),COALESCE(SUM(records),0),COALESCE(SUM(overflow),0) FROM domains").fetchone()
    counts.update(matches=lines, records=rows, carry_overflow=overflow, complete=done, unfinished_domains=left,
                  input_read_to_end=True, complete_scope=not left, exhaustive_video_coverage_verified=False,
                  inventory_method="cdx_metadata_numbered" if VERIFIED_WIDTH else "cdx_metadata_cursor")
    if left:
        counts["first_unresolved"] = db.execute(
            "SELECT reason FROM domains WHERE state!='done' ORDER BY (reason=''),id LIMIT 1").fetchone()[0]
    return counts



def run_media_discovery(domain_file, output_dir, media_kind, from_date="1996", to_date=None,
                        *, requests_per_second=DEFAULT_REQUESTS_PER_SECOND, stop_event=None, callback=None):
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
            progress = MediaProgress(db, stream, callback, start, end, media_kind, 1 / requests_per_second)
            progress.emit(force=True)
            if db.execute("SELECT 1 FROM domains WHERE state='pending' LIMIT 1").fetchone():
                client = HttpClient(
                    SharedFixedRateLimiter(1 / requests_per_second), 1, 45,
                    f"ArchiveScout/{VERSION} public web archive research client", stop,
                    connect_timeout=15, read_timeout=45, pool_size=WORKERS,
                    host_gate=shared_host_gate(), rate_limit_attempts=1, rate_limit_max_wait=300,
                    coordinated_connection_recovery=True,
                )
                try:
                    _scan(db, stream, client, start, end, media_kind, stop, callback, check_input, progress)
                except Stopped:
                    progress.active = 0
                    progress.emit(force=True, phase="stopped")
                    raise
                finally:
                    client.close()
            check_input()
            stream.check()
            counts = _counts(db)
            progress.active = 0
            progress.emit(force=True, phase="complete" if counts["complete_scope"] else "incomplete")
            counts["diagnostics"] = progress.last_snapshot
    return paths, counts
