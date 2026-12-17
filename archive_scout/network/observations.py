"""Bounded transport observations, distinct from validated capture outcomes.

Connect counters describe instrumented library connection operations, not SYN
packets or proof of a wire send. A pooled connection use is observed at the
instrumented socket/stream; its reuse is never inferred from a missing dial.
curl reports successful new connections when its write-out is available, but
does not expose an exact count of failed connection attempts through this API.
"""
from __future__ import annotations

import threading
import time
from collections import Counter, deque


class BackendObservations:
    """Four backend buckets and at most 31 one-second buckets per backend."""

    BACKENDS = frozenset({'httpx', 'urllib3', 'curl'})
    EVENTS = frozenset({
        'request_calls', 'response_headers',
        'tcp_connect_attempts', 'tcp_connect_succeeded',
        'connection_uses', 'new_connection_uses', 'reused_connection_uses',
        'connection_use_unobserved_headers',
        'curl_process_calls', 'curl_connections_reported',
        'curl_connection_reports', 'curl_connection_reports_unavailable',
        'headers_connection_close', 'headers_connection_keep_alive',
        'headers_keep_alive_present',
        'drain_skipped', 'drain_attempts', 'drain_completed', 'drain_bytes', 'drain_elapsed_ms',
        'tcp_connect_elapsed_ms', 'tcp_connect_failed_elapsed_ms', 'header_latency_ms',
        'body_phase_ms', 'body_phase_samples', 'backend_fallbacks_started',
    })
    FAILURE_PHASES = frozenset({
        'connection_refused', 'connection_setup', 'connect_timeout', 'dns',
        'pool', 'response_timeout', 'tls_or_proxy', 'response_transfer',
        'representation', 'transport_other',
        'redirect_policy', 'interrupted_by_pause', 'replay_deadline', 'other',
    })

    def __init__(self):
        self.lock = threading.Lock()
        self.totals: dict[str, Counter] = {}
        self.recent: dict[str, deque] = {}

    def note(self, backend: str, event: str, amount: int = 1) -> None:
        backend = backend if backend in self.BACKENDS else 'other'
        if event.startswith('headers_') and event[8:].isdigit():
            if len(event[8:]) != 3 or not 200 <= int(event[8:]) <= 599:
                return
        elif event.startswith('failure_'):
            if event[8:] not in self.FAILURE_PHASES:
                event = 'failure_other'
        elif event not in self.EVENTS:
            return
        if type(amount) is not int or amount < 0:
            return
        with self.lock:
            now = int(time.monotonic())
            total = self.totals.setdefault(backend, Counter())
            total[event] += amount
            buckets = self.recent.setdefault(backend, deque(maxlen=31))
            if not buckets or buckets[-1][0] != now:
                buckets.append((now, Counter()))
            buckets[-1][1][event] += amount

    @staticmethod
    def _detail(counts: Counter) -> dict:
        # No fabricated rates when no corresponding instrumented operation
        # exists (for example warm keepalive traffic, or curl failures).
        dials = counts['tcp_connect_attempts']
        uses = counts['connection_uses']
        return {
            **dict(counts),
            'response_headers_by_status': {
                key[8:]: value for key, value in counts.items()
                if key.startswith('headers_') and key[8:].isdigit()
            },
            'refusals_per_instrumented_connect_attempt': (
                counts['failure_connection_refused'] / dials if dials else None),
            'mean_tcp_connect_ms': counts['tcp_connect_elapsed_ms'] / dials if dials else None,
            'mean_header_latency_ms': counts['header_latency_ms'] / counts['response_headers'] if counts['response_headers'] else None,
            'mean_body_phase_ms': counts['body_phase_ms'] / counts['body_phase_samples'] if counts['body_phase_samples'] else None,
            'mean_drain_ms': counts['drain_elapsed_ms'] / counts['drain_attempts'] if counts['drain_attempts'] else None,
            'reuse_fraction_of_observed_connection_uses': (
                counts['reused_connection_uses'] / uses if uses else None),
        }

    def snapshot(self) -> dict:
        cutoff = int(time.monotonic()) - 30
        with self.lock:
            recent = {}
            for backend, buckets in self.recent.items():
                while buckets and buckets[0][0] <= cutoff:
                    buckets.popleft()
                counts = Counter()
                for _, values in buckets:
                    counts.update(values)
                recent[backend] = self._detail(counts)
            return {
                'by_backend': {name: self._detail(values)
                               for name, values in self.totals.items()},
                'recent_30s': recent,
                'connection_counter_scope': (
                    'Instrumented library connect operations and observed pooled '
                    'connection uses; not wire sends or SYN counts. curl failed '
                    'dial counts are unknown. Header counts are not validated saves. '
                    'Header latency includes connection, TLS and response wait; body phase includes local read/decode/write. '
                    'Recent event ratios can cross call/window boundaries and are '
                    'not failure probabilities.'),
            }
