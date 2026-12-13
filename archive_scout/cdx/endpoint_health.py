"""Operation-local CDX setup recovery, independent of HTTP service embargoes.

Only classified connection-setup failures enter this circuit. It controls
admission, not the physical pacing contract or the archive's HostGate.
"""
from __future__ import annotations

from dataclasses import dataclass
import time
from urllib.parse import urlsplit


class EndpointAdmissionDeferred(RuntimeError):
    """A network turn was not started because the route owns its probe."""


@dataclass(frozen=True, slots=True)
class EndpointTicket:
    started: float
    generation: int
    probe: bool


class EndpointHealth:
    """Single-owner circuit shared by all CDX paths on one network route."""

    def __init__(self, endpoint, *, threshold=3, retry_seconds=3.0, route="", clock=None):
        parsed = urlsplit(endpoint)
        self.key = (parsed.scheme, parsed.hostname, parsed.port or (443 if parsed.scheme == "https" else 80), route)
        self.clock = clock or time.monotonic
        self.threshold = max(2, int(threshold))
        self.retry_seconds = max(0.05, float(retry_seconds))
        self.streak = 0
        self.generation = 0
        self.incidents = 0
        self.open = False
        self.probe_active = False
        self.next_probe_at = 0.0
        self.probe_failures = 0
        self.last_success = float("-inf")
        self.setup_failures = 0
        self.probes = 0

    def wait_seconds(self):
        return max(0.0, self.next_probe_at - self.clock()) if self.open else 0.0

    def can_admit(self):
        return not self.open or (not self.probe_active and self.wait_seconds() <= 0)

    def begin(self):
        if not self.can_admit():
            return None
        probe = self.open
        if probe:
            self.probe_active = True
            self.probes += 1
        return EndpointTicket(self.clock(), self.generation, probe)

    def finish(self, ticket, error=None):
        if ticket is None:
            return
        connection_failed = bool(getattr(error, "connection_failed", False))
        # A response timeout after connection, malformed body, or HTTP error
        # proves a reachable route. Cancellation/local errors do not.
        reachable = error is None or (not connection_failed and not getattr(error, "cached", False) and (
            getattr(error, "status", None) is not None
            or getattr(error, "read_timed_out", False)
            or getattr(error, "response_started", False)))
        if reachable:
            self.last_success = self.clock()
            self.streak = 0
            self.open = False
            self.probe_active = False
            self.probe_failures = 0
            self.next_probe_at = 0.0
            self.generation += 1
            return
        if not connection_failed:
            if ticket.probe and ticket.generation == self.generation:
                self.probe_active = False
                self.next_probe_at = self.clock() + self.retry_seconds
            return
        self.setup_failures += 1
        # Late results from requests admitted before a newer answered turn do
        # not revoke that evidence or extend a new recovery incident.
        if ticket.started < self.last_success or ticket.generation != self.generation:
            return
        self.streak += 1
        if self.open:
            if ticket.probe:
                self.probe_active = False
                self.probe_failures += 1
                self.next_probe_at = self.clock() + min(60.0, self.retry_seconds * 2 ** min(6, self.probe_failures))
        elif self.streak >= self.threshold:
            self.open = True
            self.incidents += 1
            self.generation += 1
            self.next_probe_at = self.clock() + self.retry_seconds

    def snapshot(self):
        return {"endpoint_origin": f"{self.key[0]}://{self.key[1]}:{self.key[2]}",
                "endpoint_open": self.open, "endpoint_probe_in_flight": self.probe_active,
                "endpoint_retry_seconds": self.wait_seconds(), "endpoint_incidents": self.incidents,
                "endpoint_setup_failures": self.setup_failures, "endpoint_probes": self.probes}
