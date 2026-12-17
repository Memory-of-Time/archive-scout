from __future__ import annotations

import contextlib
import os
import random  # retained for historical mock compatibility; no adaptive jitter applied
import threading
import time
from dataclasses import dataclass


_shared_rate_lock = threading.Lock()
_store_path = None
_shared_rate_states: dict[str, tuple[threading.Condition, list[float]]] = {}
_shared_host_gates: dict[str, "SharedHostGate"] = {}

from .cooldown import BARE_503_REASON, CooldownStore
from ..events import Stopped
from ..network.replay_turn import replay_timeout


class FixedRateLimiter:
    """A fixed, user-controlled minimum delay between request starts."""

    def __init__(self, delay: float) -> None:
        self.delay = max(0.0, float(delay))
        self.condition = threading.Condition()
        self.next_request = 0.0

    @contextlib.contextmanager
    def slot(self, stop_event: threading.Event):
        while True:
            with self.condition:
                if stop_event.is_set():
                    raise Stopped
                now = time.monotonic()
                wait = max(0.0, self.next_request - now)
                if wait <= 0:
                    replay_timeout()
                    self.next_request = now + self.delay
                    break
                self.condition.wait(timeout=replay_timeout(min(max(wait, 0.05), 0.5)))
        yield

    def wait(self, stop_event: threading.Event) -> None:
        with self.slot(stop_event):
            return


class SharedFixedRateLimiter(FixedRateLimiter):
    """Process-wide request-start spacing for one remote host.

    Each client keeps its own configured delay, but all clients targeting the
    same host advance a single shared next-request clock. This prevents several
    simultaneous projects from multiplying traffic from one machine/VPS IP.
    """

    def __init__(self, delay: float, key: str = "web.archive.org") -> None:
        self.delay = max(0.0, float(delay))
        self.key = str(key or "web.archive.org").casefold()
        with _shared_rate_lock:
            state = _shared_rate_states.get(self.key)
            if state is None:
                state = (threading.Condition(), [0.0])
                _shared_rate_states[self.key] = state
        self.condition, self._next_request_box = state

    @property
    def next_request(self) -> float:
        return self._next_request_box[0]

    @next_request.setter
    def next_request(self, value: float) -> None:
        self._next_request_box[0] = float(value)



@dataclass(frozen=True, slots=True)
class HostPermit:
    generation: int
    probe: bool = False


class SharedHostGate:
    """Coordinates HTTP 429 pauses without rewriting the user's speed settings.

    A 429 response closes a host-wide circuit. Every worker waits for the same
    Retry-After/backoff period. When that period ends, exactly one request is
    allowed through as a recovery probe; the normal queue reopens only after
    that probe receives a non-rate-limited response. This prevents both a
    thundering herd and a cascade of per-URL 429 errors.
    """

    # No deadline is shortened. Require sustained, mostly clean, *validated*
    # current-generation replay responses, with a small absolute failure cap.
    DECAY_SUCCESSES = 60
    DECAY_MIN_SECONDS = 45.0
    DECAY_WINDOW_SECONDS = 120.0
    DECAY_MAX_503_SHARE = 0.10
    DECAY_MAX_503 = 2

    def __init__(
        self,
        base_pause: float = 5.0,
        max_pause: float = 5.0,
        coalesce_seconds: float = 2.0,
        decay_seconds: float = 300.0,
        *, store: CooldownStore | None = None,
    ) -> None:
        self.base_pause = max(1.0, float(base_pause))
        self.max_pause = max(self.base_pause, float(max_pause))
        self.coalesce_seconds = max(0.1, float(coalesce_seconds))
        self.decay_seconds = max(self.coalesce_seconds, float(decay_seconds))
        self.condition = threading.Condition()
        self.blocked_until = 0.0
        self.last_signal = 0.0
        self.incidents = 0
        self.reason = ""
        self.generation = 0
        self.probe_required = False
        self.probe_inflight = False
        self.waiting_workers = 0
        self.connection_failures: dict[str, float] = {}
        self.replay_unavailable: dict[str, float] = {}
        self.last_reachable = time.monotonic()
        self.store = store
        self._saved = None
        self._lease = 0
        self._ramp = None
        self._unpersisted_until = 0.0
        self._unpersisted_reason = ""
        self._persistence_failures = 0
        self._persistence_error_type = ""
        self._decay_started = None
        self._decay_successes = 0
        self._decay_503s = 0
        self.level_decays = 0
        self._decay_write_failures = 0
        self._refresh()

    def _reset_decay_evidence(self):
        self._decay_started = None
        self._decay_successes = self._decay_503s = 0

    def _refresh(self):
        """Import a changed host deadline without moving a running monotonic timer."""
        if self.store is None:
            return
        state = self.store.read()
        if state == self._saved:
            return
        old = self._saved
        self._saved = state
        until, level, lease, reason, recovered = state
        self._reset_decay_evidence()
        self.incidents = level
        if until:
            self.generation += 1
            self._lease = 0
            self.probe_inflight = False
            self.probe_required = True
            self.reason = reason
            self.blocked_until = time.monotonic() + max(0, max(until, lease) - time.time())
        else:
            # A level-only CAS from another owner must not invalidate permits
            # or restart its ramp. A new recovery epoch must fence old turns,
            # even if this process missed the intervening closed row.
            if old and (old[0] or old[4] != recovered):
                self.generation += 1
                self.probe_inflight = self.probe_required = False
                self._lease = 0
                self.reason = ""
                self.blocked_until = 0
            if recovered and (old is None or old[4] != recovered):
                self._ramp = 1 if time.time() - recovered < 60 else None
        if self._unpersisted_until:
            # A stale/cleared journal cannot erase a real control whose write
            # failed. Only this process knows that observation. Preserve its
            # monotonic deadline and require a current recovery probe after it.
            if self._unpersisted_until >= self.blocked_until:
                self.blocked_until = self._unpersisted_until
                self.reason = self._unpersisted_reason
            self.probe_required = True

    def connection_success(self) -> None:
        with self.condition:
            self.last_reachable = time.monotonic()
            self.connection_failures.clear()

    def connection_failed(self, url: str, threshold: int = 3, pause_seconds: float = 3.0) -> bool:
        """Only distinct requests failing host setup can close the gate.

        This optional hook is inert when networking is healthy and the caller
        does not enable it. Never classifies HTTP 404/403 or body timeouts as
        a host-level outage.
        """
        now = time.monotonic()
        with self.condition:
            self.connection_failures = {k: v for k, v in self.connection_failures.items() if now-v <= 15.0}
            self.connection_failures.setdefault(url, now)
            if now-self.last_reachable < 5.0 or len(self.connection_failures) < threshold:
                return False
            self.connection_failures.clear()
        self.pause_for_rate_limit(retry_after=pause_seconds, reason="host connection failure")
        return True

    def note_response_headers(self, permit: HostPermit, status: int) -> None:
        """Preserve the existing bare-503 cluster reset, not ramp credit."""
        if not 200 <= status < 300:
            return
        with self.condition:
            if permit.generation == self.generation:
                self.replay_unavailable.clear()

    def _decay_eligible(self):
        return (self.store is not None and self._saved is not None
                and self._saved[0] == self._saved[2] == 0
                and self._saved[1] > 0 and self._saved[3] == BARE_503_REASON
                and self._saved[4] > 0 and not self.probe_required
                and not self.probe_inflight and not self._unpersisted_until
                and self.blocked_until <= time.monotonic()
                and os.environ.get("ARCHIVE_SCOUT_503_DECAY", "1") != "0")

    def _record_decay_evidence(self, success):
        """Fixed, bounded evidence window; caller owns condition lock."""
        if not self._decay_eligible():
            self._reset_decay_evidence()
            return
        now = time.monotonic()
        if self._decay_started is None or now-self._decay_started > self.DECAY_WINDOW_SECONDS:
            self._reset_decay_evidence()
            self._decay_started = now
        if success:
            self._decay_successes = min(self._decay_successes + 1, 1000)
        else:
            self._decay_503s = min(self._decay_503s + 1, self.DECAY_MAX_503 + 1)
        if (not success or self._decay_successes < self.DECAY_SUCCESSES
                or now-self._decay_started < self.DECAY_MIN_SECONDS
                or self._decay_503s > self.DECAY_MAX_503
                or self._decay_503s > self.DECAY_MAX_503_SHARE *
                    (self._decay_successes + self._decay_503s)):
            return
        expected = self._saved
        self._reset_decay_evidence()
        try:
            if self.store.decay(expected):
                # Adopt exactly our successful CAS, never a later row read.
                # A competing control is imported at the next admission.
                self._saved = (0, expected[1]-1, 0, expected[3], expected[4])
                self.incidents = expected[1]-1
                self.level_decays += 1
        except Exception:
            # A failed optional optimization cannot erase a restriction or
            # turn a valid replay into a failed capture.
            self._decay_write_failures += 1

    def note_service_response(self, permit: HostPermit, status: int) -> None:
        """One qualified logical replay outcome, never raw redirect headers.

        The caller qualifies and deduplicates completed 2xx or attributable
        capture-specific 404 outcomes. Only verified 2xx earn decay evidence;
        404 contributes to responsiveness/ramp, never to saved captures.
        """
        if permit.probe or not (200 <= status < 300 or status == 404):
            return
        with self.condition:
            if self._ramp is None and not self._decay_eligible():
                return
            try:
                self._refresh()
            except Exception:
                self._reset_decay_evidence()
                return
            if (permit.generation != self.generation or self.probe_required
                    or self.probe_inflight or self.blocked_until > time.monotonic()):
                return
            if self._ramp is not None:
                self._ramp += 1
                if self._ramp >= 100:
                    self._ramp = None
            if 200 <= status < 300:
                self._record_decay_evidence(True)

    def replay_service_unavailable(self, permit: HostPermit, url: str) -> float:
        """Escalate clustered bare 503s only when distinct captures fail together."""
        now = time.monotonic()
        with self.condition:
            if permit.generation != self.generation:
                return 0.0
            if not permit.probe:
                self._record_decay_evidence(False)
            self.replay_unavailable = {key: seen for key, seen in self.replay_unavailable.items()
                                       if now - seen <= 10.0}
            self.replay_unavailable[url] = now
            if not permit.probe and len(self.replay_unavailable) < 3:
                return 0.0
            self.replay_unavailable.clear()
            return self.pause_for_rate_limit(reason=BARE_503_REASON)

    def snapshot(self) -> dict[str, object]:
        """Include the latest shared cooldown in stall diagnostics."""
        with self.condition:
            self._refresh()
            return {"waiting_workers": self.waiting_workers,
                    "throttle_level": self.incidents,
                    "throttle_level_decays": self.level_decays,
                    "cooldown_decay_write_failures": self._decay_write_failures,
                    "cooldown_decay_successes": self._decay_successes,
                    "cooldown_decay_bare_503s": self._decay_503s,
                    "recovery_successes": self._ramp,
                    "recovery_probe": self.probe_inflight,
                    "probe_required": self.probe_required,
                    "remaining_pause": max(0.0, self.blocked_until-time.monotonic()),
                    "cooldown_persistence_failures": self._persistence_failures,
                    "cooldown_persistence_unconfirmed": bool(self._unpersisted_until),
                    "cooldown_persistence_error_type": self._persistence_error_type or None,
                    "reason": self.reason}

    def dispatch_slots(self, slots: int) -> int:
        with self.condition:
            self._refresh()
            if self.blocked_until > time.monotonic() or self.probe_inflight:
                return 0
            if self.probe_required:
                return min(slots, 1)
            # Gradually restore text concurrency after a throttle. The user's
            # fixed physical request spacing remains a hard minimum.
            if self._ramp is not None:
                return min(slots, 1 + self._ramp // 4)
            return slots

    def acquire_request(self, stop_event: threading.Event, *, deadline: float | None = None,
                        wait: bool = True) -> HostPermit | None:
        while True:
            with self.condition:
                if stop_event.is_set():
                    raise Stopped
                self._refresh()
                now = time.monotonic()
                remaining = self.blocked_until - now
                if not wait and (remaining > 0 or self.probe_inflight):
                    return None
                if deadline is not None and ((remaining > 0 and self.blocked_until >= deadline)
                        or (now >= deadline and self.probe_inflight)):
                    from ..cdx.client import RateLimitDeferred
                    raise RateLimitDeferred('Shared Wayback cooldown exceeds this request turn; checkpoint retained',
                                            status=429, waited=0)
                if remaining > 0:
                    self.waiting_workers += 1
                    try:
                        self.condition.wait(timeout=min(max(remaining, 0.05), 0.5))
                    finally:
                        self.waiting_workers -= 1
                    continue
                if self.probe_required:
                    if not self.probe_inflight:
                        if self.store is not None and self._saved[0]:
                            self._lease = self.store.claim(time.time(), self._saved[0])
                            if not self._lease:
                                self._refresh()
                                if not wait:
                                    return None
                                self.condition.wait(timeout=0.1)
                                continue
                            self._saved = (*self._saved[:2], self._lease, *self._saved[3:])
                        self.probe_inflight = True
                        return HostPermit(self.generation, True)
                    self.waiting_workers += 1
                    try:
                        self.condition.wait(timeout=0.5)
                    finally:
                        self.waiting_workers -= 1
                    continue
                return HostPermit(self.generation, False)

    def permit_is_current(self, permit: HostPermit) -> bool:
        with self.condition:
            self._refresh()
            if permit.generation != self.generation:
                return (permit.probe and self.generation == permit.generation + 1
                        and not self.probe_required and self.blocked_until <= time.monotonic())
            if self.blocked_until > time.monotonic():
                return False
            if permit.probe:
                return self.probe_required and self.probe_inflight
            return not self.probe_required

    def finish_request(self, permit: HostPermit, recovered: bool) -> None:
        if not permit.probe:
            return
        with self.condition:
            if permit.generation != self.generation:
                return
            self.probe_inflight = False
            if self._lease:
                self.store.finish(self._lease, recovered, time.time())
                if recovered:
                    self._unpersisted_until = 0.0
                    self._unpersisted_reason = ""
                self._refresh()
                return
            if recovered:
                self._unpersisted_until = 0.0
                self._unpersisted_reason = ""
                self.probe_required = False
                self.blocked_until = 0.0
                self.incidents = 0
                self.reason = ""
                self.generation += 1
            self.condition.notify_all()

    def wait(self, stop_event: threading.Event) -> None:
        """Compatibility wait that observes only the active closed period."""
        while True:
            with self.condition:
                if stop_event.is_set():
                    raise Stopped
                self._refresh()
                remaining = self.blocked_until - time.monotonic()
                if remaining <= 0:
                    return
                self.condition.wait(timeout=min(max(remaining, 0.05), 0.5))

    def pause_for_rate_limit(
        self,
        retry_after: float | None = None,
        reason: str = "HTTP 429",
    ) -> float:
        now = time.monotonic()
        with self.condition:
            if self.store is not None and reason in {
                    "HTTP 429", "HTTP 503", "HTTP 503 across replay requests"}:
                try:
                    self.store.pause(time.time(), retry_after, reason, self.base_pause, self.max_pause)
                    self._refresh()
                except Exception as exc:
                    # The condition lock prevents another local admission
                    # during persistence. Before releasing it on failure,
                    # install the observed service deadline in memory. Keep
                    # the original error visible; this is not durable proof
                    # and cannot coordinate a different process or restart.
                    pause = (max(1.0, float(retry_after)) if retry_after is not None
                             and retry_after > 0 else self.base_pause)
                    self._unpersisted_until = max(self._unpersisted_until,
                                                  self.blocked_until, now + pause)
                    self._unpersisted_reason = reason
                    self.blocked_until = self._unpersisted_until
                    self.reason = reason
                    self.probe_required = True
                    self.probe_inflight = False
                    self._lease = 0
                    self.generation += 1
                    self._reset_decay_evidence()
                    self._persistence_failures += 1
                    self._persistence_error_type = type(exc).__name__
                    self.condition.notify_all()
                    raise
                self.condition.notify_all()
                return max(0.0, self.blocked_until - now)
            new_incident = now - self.last_signal > self.coalesce_seconds
            if now - self.last_signal > self.decay_seconds:
                self.incidents = 0
            if new_incident:
                self.incidents += 1
            self.last_signal = now

            if retry_after is not None and retry_after > 0:
                pause = max(1.0, float(retry_after))
            else:
                # Constant response-side fallback, not a learned/adaptive pause.
                pause = self.base_pause

            self.blocked_until = max(self.blocked_until, now + pause)
            self.reason = reason
            self.probe_required = True
            self.probe_inflight = False
            self.generation += 1
            self._reset_decay_evidence()
            self.condition.notify_all()
            return max(0.0, self.blocked_until - now)

    def remaining(self) -> float:
        with self.condition:
            self._refresh()
            return max(0.0, self.blocked_until - time.monotonic())

    def configure(self, base_pause: float, max_pause: float) -> None:
        """Adopt the more conservative pause settings from another client."""
        with self.condition:
            requested_base = max(1.0, float(base_pause))
            requested_max = max(requested_base, float(max_pause))
            self.base_pause = max(self.base_pause, requested_base)
            self.max_pause = max(self.max_pause, requested_max)


def shared_host_gate(
    base_pause: float = 30.0,
    max_pause: float = 300.0,
    key: str = "web.archive.org",
) -> SharedHostGate:
    """Return the process-wide Wayback host gate used by every project."""
    normalized = str(key or "web.archive.org").casefold()
    with _shared_rate_lock:
        gate = _shared_host_gates.get(normalized)
        if gate is None:
            store = CooldownStore(_store_path) if normalized == "web.archive.org" else None
            gate = SharedHostGate(base_pause, max_pause, store=store)
            _shared_host_gates[normalized] = gate
        else:
            gate.configure(base_pause, max_pause)
        return gate


def reset_shared_traffic_state_for_tests() -> None:
    """Test-only reset for process-wide coordinator state."""
    global _store_path
    from ..network.replay_recovery import reset_replay_routes_for_tests
    reset_replay_routes_for_tests()
    with _shared_rate_lock:
        # Never erase the user's durable restriction when resetting fixtures.
        _store_path = ":memory:"
        for gate in _shared_host_gates.values():
            if gate.store is not None:
                gate.store.close()
        _shared_rate_states.clear()
        _shared_host_gates.clear()
