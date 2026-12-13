from __future__ import annotations

import json
import threading
import time
from time import perf_counter as _request_clock
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import nullcontext
from dataclasses import dataclass

from ..events import Stopped
from .endpoint_health import EndpointAdmissionDeferred


@dataclass(slots=True)
class RequestResult:
    value: object
    error: BaseException | None
    elapsed: float
    ticket: object


class TargetQueue:
    """One database owner, a bounded number of ordinary requests, and a disk-backed delay queue."""

    def __init__(self, database, config, tasks, workers, stop, on_idle, endpoint_health=None):
        self.db = database
        self.config = config
        self.tasks = iter(tasks)
        self.workers = workers
        self.stop = stop
        self.on_idle = on_idle
        self.last_idle_due = None
        self.endpoint_health = endpoint_health
        self.last_request_seconds = 0.0
        self.logical_turns = {"answered": 0, "connection_failed": 0, "failed": 0}
        self.request_wall_seconds = 0.0
        self.cancel = threading.Event()
        self.pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="cdx-domain")
        self.pending = {}
        self.barrier = None
        self.source_open = True
        self.prefer_fresh = True
        self.queued = 0
        self.suspended = 0
        self.cooling = 0
        self.retrying = 0
        self.deferred_targets = 0
        self.db.execute("""CREATE TEMP TABLE IF NOT EXISTS normal_index_queue(
            id INTEGER PRIMARY KEY, due REAL, target TEXT, target_id INTEGER, kind TEXT,
            year INTEGER, start TEXT, end TEXT, signature TEXT)""")
        self.db.execute("CREATE INDEX IF NOT EXISTS temp.normal_index_due ON normal_index_queue(due,id)")
        self.db.execute("CREATE TEMP TABLE IF NOT EXISTS normal_index_turns(key TEXT PRIMARY KEY, state TEXT) WITHOUT ROWID")
        self.db.execute("CREATE TEMP TABLE IF NOT EXISTS normal_index_deferred(target TEXT PRIMARY KEY) WITHOUT ROWID")
        self.db.execute("CREATE TEMP TABLE IF NOT EXISTS normal_index_spent(target TEXT PRIMARY KEY, seconds REAL, expired INTEGER) WITHOUT ROWID")
        with self.db:
            for table in ("normal_index_queue", "normal_index_turns", "normal_index_deferred", "normal_index_spent"):
                self.db.execute(f"DELETE FROM {table}")

    def remember(self, key, completed, extra, budget, histories):
        if not (completed or extra or budget.attempts or histories or
                getattr(budget, "request_wall_seconds", 0.0) or getattr(budget, "stall_revisits", 0)):
            return
        cursors = [[start, end, [item.hex() for item in history.recent]]
                   for (start, end), history in histories.items() if history.recent]
        with self.db:
            self.db.execute("INSERT INTO normal_index_turns VALUES(?,?)",
                (key, json.dumps([completed, extra, budget.attempts, budget.elapsed, cursors,
                    getattr(budget, "request_wall_seconds", 0.0), getattr(budget, "stall_revisits", 0)])))
        self.suspended += 1
        self.retrying += int(bool(budget.attempts))

    def recall(self, key):
        if self.suspended:
            row = self.db.execute("SELECT state FROM normal_index_turns WHERE key=?", (key,)).fetchone()
            if row:
                with self.db:
                    self.db.execute("DELETE FROM normal_index_turns WHERE key=?", (key,))
                self.suspended -= 1
                saved = json.loads(row[0])
                self.retrying -= int(bool(saved[2]))
                return saved
        return 0, 0, 0, 0.0, [], 0.0, 0

    def defer_target(self, target):
        with self.db:
            added = self.db.execute("INSERT OR IGNORE INTO normal_index_deferred VALUES(?)", (target,)).rowcount
        self.deferred_targets += added

    def was_deferred(self, target):
        return self.deferred_targets and self.db.execute(
            "SELECT 1 FROM normal_index_deferred WHERE target=?", (target,)).fetchone()

    def __bool__(self):
        return bool(self.pending or self.barrier or self.queued or self.source_open)

    def append(self, task, due=0.0):
        target, _, target_id, kind, year, start, end, _, signature = task
        with self.db:
            self.db.execute("INSERT INTO normal_index_queue VALUES(NULL,?,?,?,?,?,?,?,?)",
                            (due, target, target_id, kind, year, start, end, signature))
        self.queued += 1
        self.cooling += int(due > 0)

    def _first_waiting(self):
        if self.queued:
            return self.db.execute("SELECT * FROM normal_index_queue ORDER BY due,id LIMIT 1").fetchone()
        return None

    def counts(self):
        now = time.monotonic()
        due = self.db.execute("SELECT COUNT(*) FROM normal_index_queue WHERE due<=?", (now,)).fetchone()[0]
        waiting = bool(self.endpoint_health and self.endpoint_health.open)
        return {"queue_unit": "saved_windows", "queued_windows": self.queued,
                "queued_due_now": 0 if waiting else due,
                "queued_cooling": self.queued - due,
                "endpoint_waiting": due if waiting else 0,
                "in_flight": len(self.pending),
                "logical_turns": dict(self.logical_turns),
                "request_wall_seconds": self.request_wall_seconds}

    def take(self):
        while self:
            stopping = self.stop.is_set()
            if stopping and not self.pending:
                raise Stopped
            permitted = self.endpoint_health is None or self.endpoint_health.can_admit()
            if self.barrier is not None and not self.pending and permitted:
                task, self.barrier = self.barrier, None
                return task, None
            first = self._first_waiting()
            if not stopping and permitted and self.barrier is None and len(self.pending) < self.workers:
                if first and first["due"] <= time.monotonic() and (first["due"] < 0 or not self.source_open or not self.prefer_fresh):
                    self.prefer_fresh = True
                    with self.db:
                        self.db.execute("DELETE FROM normal_index_queue WHERE id=?", (first["id"],))
                    self.queued -= 1
                    self.cooling -= int(first["due"] > 0)
                    start, end, target = first["start"], first["end"], first["target"]
                    return (target, self.config.index_settings(target), first["target_id"], first["kind"],
                            first["year"], start, end, [(start, end)], first["signature"]), None
                if self.source_open:
                    task = next(self.tasks, None)
                    if task is not None:
                        self.prefer_fresh = False
                        return task, None
                    self.source_open = False
            if self.pending:
                done, _ = wait(self.pending, timeout=0.15, return_when=FIRST_COMPLETED)
                if done:
                    future = next(iter(done))
                    task, started = self.pending.pop(future)
                    return task, (future, started)
            elif not permitted:
                remaining = max(0.05, self.endpoint_health.wait_seconds())
                if self.endpoint_health.next_probe_at != self.last_idle_due:
                    self.last_idle_due = self.endpoint_health.next_probe_at
                    self.on_idle(remaining)
                self.stop.wait(min(0.15, remaining))
            elif first:
                remaining = first["due"] - time.monotonic()
                if remaining > 0 and first["due"] != self.last_idle_due:
                    self.last_idle_due = first["due"]
                    self.on_idle(remaining)
                if remaining > 0:
                    self.stop.wait(min(5.0, remaining))
        return None, None

    def _run_request(self, client, request, scoped, target, current, ticket):
        # Durations use the high-resolution monotonic clock. Absolute due times
        # and deadlines elsewhere remain in time.monotonic()'s clock domain.
        started = _request_clock()
        try:
            context = getattr(client, "cancellation_scope", None)
            with context(self.cancel) if callable(context) else nullcontext():
                value = request(client, scoped, target, current)
            return RequestResult(value, None, _request_clock() - started, ticket)
        except BaseException as exc:
            return RequestResult(None, exc, _request_clock() - started, ticket)

    def _consume(self, result):
        self.last_request_seconds = result.elapsed
        self.request_wall_seconds += result.elapsed
        if self.endpoint_health is not None:
            self.endpoint_health.finish(result.ticket, result.error)
        outcome = ("connection_failed" if getattr(result.error, "connection_failed", False)
                   else "failed" if result.error is not None else "answered")
        self.logical_turns[outcome] += 1
        if result.error is not None:
            raise result.error
        return result.value

    def result(self, future):
        return self._consume(future.result())

    def request(self, task, client, request, current):
        ticket = self.endpoint_health.begin() if self.endpoint_health is not None else None
        if self.endpoint_health is not None and ticket is None:
            raise EndpointAdmissionDeferred("CDX endpoint recovery probe is not eligible")
        return self._consume(self._run_request(client, request, task[1], task[0], current, ticket))

    def submit(self, task, client, request, current):
        ticket = self.endpoint_health.begin() if self.endpoint_health is not None else None
        if self.endpoint_health is not None and ticket is None:
            self.append(task, -1.0)
            return
        started = time.monotonic()
        self.pending[self.pool.submit(self._run_request, client, request, task[1], task[0], current, ticket)] = (task, started)

    def close(self):
        self.cancel.set()
        self.pool.shutdown(wait=True, cancel_futures=True)
