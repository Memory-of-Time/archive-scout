"""Bounded evidence of gaps in independently observed process activity.

An observation gap does not identify sleep, suspension or scheduler starvation.
The acquisition watchdog and active transport workers share this monitor so the
first thread to resume can record a gap before another thread handles an error.
"""
from __future__ import annotations

import threading
import time
from collections import deque


class PauseMonitor:
    def __init__(self, *, clock=None, wall_clock=None, threshold=30.0, callback=None):
        self.clock = clock or time.monotonic
        self.wall_clock = wall_clock or time.time
        self.threshold = max(1.0, float(threshold))
        self.callback = callback
        self.lock = threading.Lock()
        self.active = False
        self.last_observation = None
        self.last_wall = None
        self.incidents = deque(maxlen=16)
        self.count = 0

    def start(self):
        with self.lock:
            if not self.active:
                self.last_observation = self.clock()
                self.last_wall = self.wall_clock()
                self.active = True

    def close(self):
        with self.lock:
            self.active = False

    def observe(self):
        record = None
        with self.lock:
            if not self.active:
                return None
            now, wall = self.clock(), self.wall_clock()
            previous = self.last_observation
            if previous is not None and now - previous > self.threshold:
                self.count += 1
                record = {
                    'incident_id': self.count,
                    'started_monotonic': previous,
                    'ended_monotonic': now,
                    'started_at_epoch': self.last_wall,
                    'ended_at_epoch': wall,
                    'seconds': now - previous,
                    'wall_seconds': max(0.0, wall - self.last_wall),
                    'kind': 'process_observation_gap',
                    'notice': 'No watchdog or transport activity was observed during this interval; '
                              'the cause of the gap is not established.',
                }
                self.incidents.append(record)
            self.last_observation, self.last_wall = now, wall
        if record is not None and self.callback is not None:
            try:
                self.callback(dict(record))
            except Exception:
                pass  # Optional diagnostic output must not affect acquisition.
        return dict(record) if record is not None else None

    def overlapping(self, started, ended):
        self.observe()
        with self.lock:
            for record in reversed(self.incidents):
                if record['started_monotonic'] < ended and record['ended_monotonic'] > started:
                    return dict(record)
        return None

    def snapshot(self):
        with self.lock:
            return {
                'process_pause_count': self.count,
                'last_process_pause': dict(self.incidents[-1]) if self.incidents else None,
            }
