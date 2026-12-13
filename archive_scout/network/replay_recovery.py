"""Bounded, process-wide replay setup recovery without adaptive rate control.

These credits authorize logical turns, not sockets or successful downloads.
HTTP restrictions remain owned by SharedHostGate. A lease is never replaced
while its worker might still be sending: its owner must finish or cancel and
drain the worker before releasing it.
"""
from __future__ import annotations

import threading
import time
import weakref
from collections import OrderedDict
from dataclasses import dataclass
from urllib.parse import urlsplit


@dataclass(frozen=True, slots=True)
class RoutePermit:
    route: "ReplayRoute"
    generation: int
    serial: int
    probe: bool = False


@dataclass(slots=True)
class _Credit:
    permit: RoutePermit
    started: bool = False
    replied: bool = False
    qualified: bool = False
    refused: bool = False


def endpoint_key(url: str) -> tuple[str, str, int]:
    parsed = urlsplit(url)
    scheme = parsed.scheme.casefold()
    return scheme, (parsed.hostname or "").casefold(), parsed.port or (443 if scheme == "https" else 80)


class ReplayRoute:
    """One endpoint's setup evidence and atomically reserved worker credits.

Mixed availability keeps the user's existing concurrency. Only an observed
period without replies closes admission. This deliberately does not infer
that reducing concurrency will improve an independent refusal probability.
"""

    OBSERVATION_SECONDS = 10.0
    RECENT_REPLY_SECONDS = 30.0
    REFUSAL_THRESHOLD = 6
    CONFIRMATIONS = 2

    def __init__(self):
        self.lock = threading.Lock()
        self.generation = self.serial = self.incidents = 0
        self.credits: dict[int, _Credit] = {}
        self.owners = weakref.WeakSet()
        self.confirmations = 0
        self.not_before = 0.0
        self.retry_seconds = 3.0
        self.failed_probes = 0
        self.first_refusal_at: float | None = None
        self.refusals = 0
        self.last_reply_at: float | None = None
        self.last_direct_refusal: tuple[tuple[str, str, int], float] | None = None
        self.stale_observations = self.closed_generations = 0
        self.released_credits = self.started_calls = self.control_invalidations = 0
        self.correlated_curl_suppressions = 0
        self.registry_overflow = False

    def configure(self, retry_seconds: float) -> None:
        with self.lock:
            self.retry_seconds = max(1.0, float(retry_seconds))

    def attach(self, owner):
        with self.lock:
            self.owners.add(owner)

    def detach(self, owner):
        with self.lock:
            self.owners.discard(owner)

    def _current(self, permit: RoutePermit) -> _Credit | None:
        credit = self.credits.get(permit.serial)
        if (permit.route is self and permit.generation == self.generation
                and credit is not None and credit.permit is permit):
            return credit
        return None

    def valid(self, permit: RoutePermit) -> bool:
        with self.lock:
            return self._current(permit) is not None

    def _ceiling(self, ceiling: int, now: float) -> int:
        if self.confirmations:
            if now < self.not_before:
                return 0
            return min(max(0, int(ceiling)), 1)
        return max(0, int(ceiling))

    def ceiling(self, ceiling: int) -> int:
        with self.lock:
            return self._ceiling(ceiling, time.monotonic())

    def reserve(self, count: int, ceiling: int) -> list[RoutePermit]:
        with self.lock:
            available = self._ceiling(ceiling, time.monotonic()) - len(self.credits)
            result = []
            for _ in range(max(0, min(int(count), available))):
                self.serial += 1
                permit = RoutePermit(self, self.generation, self.serial, bool(self.confirmations))
                self.credits[permit.serial] = _Credit(permit)
                result.append(permit)
            return result

    def started(self, permit: RoutePermit) -> bool:
        with self.lock:
            credit = self._current(permit)
            if credit is None:
                return False
            credit.started = True
            self.started_calls += 1
            return True

    def _close(self, now: float) -> None:
        self.generation += 1
        self.incidents += 1
        self.closed_generations += 1
        self.confirmations = self.CONFIRMATIONS
        self.not_before = now + self.retry_seconds
        self.failed_probes = 0
        self.first_refusal_at = None
        self.refusals = 0

    def control(self) -> None:
        """Revoke unsent credits after a hard HTTP restriction, even if stale."""
        with self.lock:
            self.control_invalidations += 1
            self._close(time.monotonic())

    def header(self, permit: RoutePermit, status: int) -> None:
        with self.lock:
            credit = self._current(permit)
            if credit is None:
                self.stale_observations += 1
                return
            # Controls are applied before this callback by the host authority.
            # Redirects prove reachability but cannot certify recovery.
            if status in {429, 503}:
                return
            credit.replied = True
            credit.qualified |= 200 <= status < 300 or status == 404
            self.last_reply_at = time.monotonic()
            self.first_refusal_at = None
            self.refusals = 0

    def refused(self, permit: RoutePermit, *, direct_endpoint=None) -> None:
        with self.lock:
            now = time.monotonic()
            credit = self._current(permit)
            if credit is None:
                self.stale_observations += 1
                return
            if direct_endpoint is not None:
                self.last_direct_refusal = (direct_endpoint, now)
            if credit.refused:
                return
            credit.refused = True
            if permit.probe:
                return  # The sole lease's owner completes the transition.
            if self.first_refusal_at is None:
                self.first_refusal_at = now
            self.refusals = min(self.REFUSAL_THRESHOLD, self.refusals + 1)
            if (self.refusals >= self.REFUSAL_THRESHOLD
                    and now - self.first_refusal_at >= self.OBSERVATION_SECONDS
                    and (self.last_reply_at is None
                         or now - self.last_reply_at > self.RECENT_REPLY_SECONDS)):
                self._close(now)

    def correlated_direct_refusal(self, destination) -> bool:
        with self.lock:
            prior = self.last_direct_refusal
            result = bool(prior is not None and prior[0] == destination
                          and 0 <= time.monotonic() - prior[1] <= 10.0)
            if result:
                self.correlated_curl_suppressions += 1
            return result

    def release(self, permit: RoutePermit) -> None:
        with self.lock:
            credit = self.credits.get(permit.serial)
            if credit is None or credit.permit is not permit:
                return
            del self.credits[permit.serial]
            self.released_credits += 1
            if permit.generation != self.generation or not permit.probe:
                return
            now = time.monotonic()
            if not credit.started:
                return  # No candidate/rollback/cancellation before dispatch.
            if credit.qualified and not credit.refused:
                self.confirmations = max(0, self.confirmations - 1)
                self.not_before = 0.0
                if not self.confirmations:
                    self.failed_probes = 0
                    self.first_refusal_at = None
                    self.refusals = 0
            else:
                # An ambiguous/redirect-only probe cannot open the route.
                # It also does not become a fabricated definite-refusal vote.
                self.confirmations = self.CONFIRMATIONS
                self.failed_probes = min(6, self.failed_probes + 1)
                self.not_before = now + min(60.0, self.retry_seconds * (2 ** self.failed_probes))
            self.generation += 1

    def evictable(self) -> bool:
        with self.lock:
            return not self.credits and not self.confirmations and not self.owners

    def snapshot(self) -> dict:
        with self.lock:
            now = time.monotonic()
            return {
                'route_generation': self.generation,
                'route_active_credits': len(self.credits),
                'route_started_calls': self.started_calls,
                'route_stale_observations': self.stale_observations,
                'route_released_credits': self.released_credits,
                'route_control_invalidations': self.control_invalidations,
                'route_correlated_curl_suppressions': self.correlated_curl_suppressions,
                'route_registry_overflow': self.registry_overflow,
                'route_recovery_policy': 'outage-only; no adaptive worker cuts',
                'replay_recovery_incidents': self.incidents,
                'replay_confirmations_remaining': self.confirmations,
                'replay_probe_delay_seconds': round(max(0.0, self.not_before - now), 3),
                'route_probe_inflight': any(c.permit.probe for c in self.credits.values()),
                'last_replay_answer_age_seconds': (None if self.last_reply_at is None else
                    round(max(0.0, now - self.last_reply_at), 3)),
            }


_registry_lock = threading.Lock()
_routes: OrderedDict[tuple[str, str, int], ReplayRoute] = OrderedDict()
_MAX_ROUTES = 128
_overflow_route = ReplayRoute()
_overflow_route.registry_overflow = True


def _shared_route_locked(url: str) -> ReplayRoute:
    key = endpoint_key(url)
    route = _routes.get(key)
    if route is not None:
        _routes.move_to_end(key)
        return route
    if len(_routes) >= _MAX_ROUTES:
        old = next((k for k, value in _routes.items() if value.evictable()), None)
        if old is None:
            return _overflow_route
        del _routes[old]
    route = ReplayRoute()
    _routes[key] = route
    return route


def shared_replay_route(url: str, owner=None) -> ReplayRoute:
    """Unknown/proxy-dependent routes share the endpoint conservatively.

No proxy credentials or original archived URLs are retained. Restricted or
active entries are never evicted. At the hard bound, uncommon new endpoints
share one conservative overflow coordinator instead of growing the registry.
"""
    with _registry_lock:
        route = _shared_route_locked(url)
        if owner is not None:
            route.attach(owner)
        return route


def reserve_shared_replay_route(url: str, ceiling: int, retry_seconds: float) -> list[RoutePermit]:
    # Lookup and first reservation are atomic with respect to registry eviction.
    # Otherwise a new unbound client could retain an evicted open coordinator.
    with _registry_lock:
        route = _shared_route_locked(url)
        route.configure(retry_seconds)
        return route.reserve(1, ceiling)


def reset_replay_routes_for_tests() -> None:
    global _overflow_route
    with _registry_lock:
        _routes.clear()
        _overflow_route = ReplayRoute()
        _overflow_route.registry_overflow = True
