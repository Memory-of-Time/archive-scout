"""Faults exercise request evidence, recovery admission and pause races offline."""
from __future__ import annotations

import errno
import json
import os
import signal
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import Mock, patch

import httpx
import urllib3

from archive_scout.network.pause import PauseMonitor
from archive_scout.network.replay_turn import (
    ReplayDispatchDeferred, ReplayPauseInterrupted, ReplayTurn, ReplayTurnExpired, replay_turn,
)
from archive_scout.network.transports import (
    CurlTransportError, PermitRevoked, ResilientTransport, TransportExhaustedError,
    TransportFileResponse, TransportResponse, _backend_attempted,
    _backend_received_headers, _pace_redirect_hop, is_transport_connection_refused,
)


class RefusalEvidenceTests(unittest.TestCase):
    def transport(self, connect_timeout=1):
        transport = ResilientTransport(pool_size=4, connect_timeout=connect_timeout, read_timeout=2,
                                       mode='httpx', trust_env=False)
        self.addCleanup(transport.close)
        transport.backends['alternate'] = Mock()
        transport.order.append('alternate')
        return transport

    def test_only_explicit_refusals_suppress_fallback(self):
        refused = [
            ConnectionRefusedError(errno.ECONNREFUSED, 'refused'),
            httpx.ConnectError('[WinError 10061] The target machine actively refused it'),
            urllib3.exceptions.NewConnectionError(None, '[Errno 111] Connection refused'),
            CurlTransportError(7, 'curl: (7) Failed to connect: Connection refused'),
        ]
        other = [
            CurlTransportError(7, 'Failed to connect to host: Could not connect to server'),
            CurlTransportError(35, 'TLS connection reset'),
            ssl.SSLError('certificate verify failed'),
            httpx.ConnectTimeout('connect timeout'),
            httpx.RemoteProtocolError('Connection refused in response body'),
        ]
        for error in refused:
            self.assertTrue(is_transport_connection_refused(error), repr(error))
        for error in other:
            self.assertFalse(is_transport_connection_refused(error), repr(error))
        responded = ConnectionRefusedError(errno.ECONNREFUSED, 'refused')
        responded.response_started = True
        self.assertFalse(is_transport_connection_refused(responded))

    def test_numeric_only_refusal_uses_native_errno(self):
        # Simulate native errno values even on a single-platform test runner.
        # A wrapped error can lose both the original exception and strerror.
        for native in (111, 61, 10061):
            with self.subTest(native=native), patch.object(errno, 'ECONNREFUSED', native):
                for error in (httpx.ConnectError(f'[Errno {native}] Connect call failed'),
                              urllib3.exceptions.NewConnectionError(None, f'[Errno {native}] setup failed')):
                    self.assertTrue(is_transport_connection_refused(error), repr(error))
                self.assertFalse(is_transport_connection_refused(httpx.ConnectError('[Errno 54] reset')))
                self.assertFalse(is_transport_connection_refused(httpx.ConnectTimeout(f'[Errno {native}] timeout')))
                if native != 111:
                    self.assertFalse(is_transport_connection_refused(httpx.ConnectError('[Errno 111] unknown setup error')))

    def test_request_and_download_use_one_backend_for_explicit_refusal(self):
        for method in ('request', 'download'):
            with self.subTest(method=method):
                transport = self.transport()
                def fail(url, *_args, **_kwargs):
                    _backend_attempted(url)
                    raise ConnectionRefusedError(errno.ECONNREFUSED, 'fixture refusal')
                with patch.object(transport.backends['httpx'], method, side_effect=fail), \
                     tempfile.TemporaryDirectory() as folder:
                    arguments = ('http://fixture.test/', {}, 1024, threading.Event())
                    if method == 'download':
                        arguments = (*arguments[:2], Path(folder) / 'capture', *arguments[2:])
                    turn = ReplayTurn(20)
                    token = replay_turn.set(turn)
                    try:
                        with self.assertRaises(TransportExhaustedError) as caught:
                            getattr(transport, method)(*arguments)
                        self.assertTrue(caught.exception.proven_no_request_sent)
                        self.assertEqual(caught.exception.turn_id, turn.turn_id)
                    finally:
                        replay_turn.reset(token)
                getattr(transport.backends['alternate'], method).assert_not_called()
                state = transport.snapshot()
                self.assertEqual(state['physical_backend_attempts'], 1)
                self.assertEqual(state['physical_request_calls'], 1)
                self.assertEqual(state['proven_unsent_failures'], 1)
                self.assertEqual(state['response_headers_received'], {})

    def test_ambiguous_curl_setup_and_tls_failures_keep_fallback(self):
        for error in (CurlTransportError(7, 'Could not connect to server'),
                      ssl.SSLError('TLS handshake failed'), httpx.RemoteProtocolError('illegal status')):
            with self.subTest(error=repr(error)):
                transport = self.transport()
                transport.backends['alternate'].request.return_value = TransportResponse(
                    200, {}, 'https://fixture.test/', b'ok', 'alternate', 0)
                with patch.object(transport.backends['httpx'], 'request', side_effect=error):
                    result = transport.request('https://fixture.test/', {}, 1024, threading.Event())
                self.assertEqual(result.backend, 'alternate')
                transport.backends['alternate'].request.assert_called_once()

    def test_refusal_after_redirect_is_not_a_refundable_capture_attempt(self):
        transport = self.transport()
        def redirected(url, *_args, **_kwargs):
            _backend_attempted(url)
            _backend_received_headers(302)
            _pace_redirect_hop(threading.Event())
            _backend_attempted(url + 'destination')
            raise ConnectionRefusedError(errno.ECONNREFUSED, 'destination refusal')
        token = replay_turn.set(ReplayTurn(20))
        try:
            with patch.object(transport.backends['httpx'], 'request', side_effect=redirected):
                with self.assertRaises(TransportExhaustedError) as caught:
                    transport.request('http://fixture.test/', {}, 1024, threading.Event())
            self.assertFalse(caught.exception.proven_no_request_sent)
            state = transport.snapshot()
            self.assertEqual(state['physical_request_calls'], 2)
            self.assertEqual(state['response_headers_received'], {'302': 1})
        finally:
            replay_turn.reset(token)

    def test_real_refused_loopback_dial_has_no_response_and_is_refundable(self):
        # Closing the listener creates a genuinely closed local TCP port.
        # A bound but non-listening socket has platform-dependent behavior;
        # allow Windows enough time to return its actual refusal, not timeout.
        transport = self.transport(connect_timeout=10)
        transport.backends['alternate'].request.side_effect = AssertionError('unexpected refusal fallback')
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as unused:
            unused.bind(('127.0.0.1', 0))
            unused.listen(1)
            url = f'http://127.0.0.1:{unused.getsockname()[1]}/'
        token = replay_turn.set(ReplayTurn(20))
        try:
            with self.assertRaises(TransportExhaustedError) as caught:
                transport.request(url, {}, 1024, threading.Event())
            self.assertTrue(caught.exception.proven_no_request_sent, str(caught.exception))
            self.assertEqual(transport.snapshot()['physical_request_calls'], 1)
            self.assertEqual(transport.snapshot()['response_headers_received'], {})
            transport.backends['alternate'].request.assert_not_called()
        finally:
            replay_turn.reset(token)

    def test_host_embargo_still_prevents_a_refusal_retry_start(self):
        transport = self.transport()
        with patch.object(transport.backends['httpx'], 'request') as request:
            with self.assertRaises(PermitRevoked):
                transport.request('https://fixture.test/', {}, 1024, threading.Event(),
                                  permit_checker=lambda: False)
        request.assert_not_called()
        self.assertEqual(transport.snapshot()['physical_backend_attempts'], 0)

    def test_a_response_in_an_earlier_call_prevents_whole_turn_refund(self):
        transport = self.transport()
        def response_then_failure(url, *_args, **_kwargs):
            _backend_attempted(url)
            _backend_received_headers(200)
            raise httpx.ReadError('body reset')
        def refusal(url, *_args, **_kwargs):
            _backend_attempted(url)
            raise ConnectionRefusedError(errno.ECONNREFUSED, 'refused')
        turn = ReplayTurn(20)
        token = replay_turn.set(turn)
        try:
            for failure in (response_then_failure, refusal):
                with patch.object(transport.backends['httpx'], 'request', side_effect=failure):
                    with self.assertRaises(TransportExhaustedError) as caught:
                        transport.request('http://fixture.test/', {}, 1024, threading.Event())
                self.assertFalse(caught.exception.proven_no_request_sent)
        finally:
            replay_turn.reset(token)

    def test_redirect_header_counters_agree_across_real_backends(self):
        from archive_scout.downloads.rate_limit import FixedRateLimiter
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path == '/redirect':
                    self.send_response(302)
                    self.send_header('Location', '/final')
                    self.send_header('Content-Length', '0')
                    self.end_headers()
                else:
                    self.send_response(200)
                    self.send_header('Content-Length', '2')
                    self.end_headers()
                    self.wfile.write(b'ok')
            def log_message(self, *_args):
                pass
        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        for backend in ('httpx', 'urllib3', 'curl'):
            if backend == 'curl' and not shutil.which('curl'):
                continue
            for method in ('request', 'download'):
                with self.subTest(backend=backend, method=method), tempfile.TemporaryDirectory() as folder:
                    transport = ResilientTransport(pool_size=1, connect_timeout=1, read_timeout=2,
                                                   mode=backend, trust_env=False)
                    transport.physical_pacer = FixedRateLimiter(0)
                    try:
                        url = f'http://127.0.0.1:{server.server_port}/redirect'
                        arguments = (url, {}, 1024, threading.Event())
                        if method == 'download':
                            arguments = (*arguments[:2], Path(folder) / 'capture', *arguments[2:])
                        response = getattr(transport, method)(*arguments)
                        self.assertEqual(response.status, 200)
                        state = transport.snapshot()
                        self.assertEqual(state['physical_request_calls'], 2)
                        self.assertEqual(state['response_headers_received'], {'302': 1, '200': 1})
                    finally:
                        transport.close()


class OutageAdmissionTests(unittest.TestCase):
    def setUp(self):
        self.clock = [100.0]
        self.time_patch = patch('archive_scout.network.transports.time.monotonic',
                                side_effect=lambda: self.clock[0])
        self.time_patch.start()
        self.addCleanup(self.time_patch.stop)
        self.transport = ResilientTransport(pool_size=4, connect_timeout=1, read_timeout=2,
                                            mode='httpx', trust_env=False)
        self.addCleanup(self.transport.close)
        self.transport.backends['alternate'] = Mock()
        self.transport.order.append('alternate')
        self.transport.replay_route_recovery = True
        self.transport.BACKEND_RECOVERY_SECONDS = 3
        self.stop = threading.Event()

    def fail_all(self):
        for name in self.transport.backend_names:
            for _ in range(self.transport.CONNECTION_FAILURE_THRESHOLD):
                self.transport._backend_result(self.transport._await_backend(name, self.stop, wait=False), False)

    def test_recent_answers_do_not_start_full_outage_recovery(self):
        self.transport._backend_reachable(self.transport._await_backend('httpx', self.stop, wait=False))
        self.fail_all()
        self.assertEqual(self.transport.snapshot()['replay_recovery_incidents'], 0)
        self.clock[0] += 3
        self.transport._backend_reachable(self.transport._await_backend('httpx', self.stop, wait=False))
        self.assertEqual(self.transport.dispatch_slots(10), 10)

    def test_complete_outage_owns_one_probe_and_one_interval_across_backends(self):
        self.fail_all()
        self.assertEqual(self.transport.dispatch_slots(10), 0)
        self.assertEqual(self.transport.snapshot()['replay_recovery_incidents'], 1)
        self.clock[0] += 3
        probe = self.transport._await_backend('httpx', self.stop, wait=False)
        self.assertTrue(probe.probe)
        self.assertIsNone(self.transport._await_backend('alternate', self.stop, wait=False))
        self.transport._backend_result(probe, False)
        self.assertIsNone(self.transport._await_backend('alternate', self.stop, wait=False))
        self.clock[0] += 3
        probe = self.transport._await_backend('alternate', self.stop, wait=False)
        self.transport._backend_reachable(probe)
        self.assertEqual(self.transport.dispatch_slots(10), 1)
        self.transport._backend_reachable(self.transport._await_backend('alternate', self.stop, wait=False))
        self.assertEqual(self.transport.dispatch_slots(10), 10)

    def test_late_pre_incident_failure_cannot_reset_confirmation(self):
        self.fail_all()
        self.clock[0] += 3
        probe = self.transport._await_backend('httpx', self.stop, wait=False)
        self.transport._backend_reachable(probe)
        from archive_scout.network.transports import _BackendTurn
        old = _BackendTurn('alternate', self.transport.backend_generations['alternate'],
                           replay_recovery_incident=None)
        self.transport._backend_result(old, False)
        self.assertEqual(self.transport.snapshot()['replay_confirmations_remaining'], 1)
        self.assertEqual(self.transport.snapshot()['replay_probe_delay_seconds'], 0)

    def test_open_backend_confirmation_still_has_one_shared_probe_lease(self):
        self.fail_all()
        self.clock[0] += 3
        self.transport._backend_reachable(self.transport._await_backend('httpx', self.stop, wait=False))
        self.assertNotIn('httpx', self.transport.cooldown_until)
        self.assertEqual(self.transport.snapshot()['replay_confirmations_remaining'], 1)
        barrier = threading.Barrier(8)
        def competing_waiter(_):
            barrier.wait(3)
            return self.transport._await_backend('httpx', self.stop, ['alternate'], wait=False)
        with ThreadPoolExecutor(max_workers=8) as pool:
            turns = list(pool.map(competing_waiter, range(8)))
        owned = [turn for turn in turns if turn is not None]
        self.assertEqual(len(owned), 1)
        self.assertTrue(owned[0].probe)
        self.assertEqual(self.transport.snapshot()['recovery_probes'], 1)
        self.transport._backend_reachable(owned[0])
        self.assertEqual(self.transport.dispatch_slots(10), 10)

    def test_late_success_cannot_release_a_newer_probe(self):
        old = self.transport._await_backend('httpx', self.stop, wait=False)
        self.fail_all()
        self.clock[0] += 3
        probe = self.transport._await_backend('httpx', self.stop, wait=False)
        self.transport._backend_reachable(old)
        self.assertEqual(self.transport.snapshot()['recovery_probes'], 1)
        self.assertEqual(self.transport.snapshot()['replay_confirmations_remaining'], 2)
        self.assertIsNone(self.transport._await_backend('httpx', self.stop, ['alternate'], wait=False))
        self.transport._backend_reachable(probe)
        self.assertEqual(self.transport.snapshot()['replay_confirmations_remaining'], 1)
        next_probe = self.transport._await_backend('httpx', self.stop, wait=False)
        self.transport._backend_reachable(probe)  # Duplicate/late prior-generation result.
        self.assertEqual(self.transport.snapshot()['recovery_probes'], 1)
        self.assertEqual(self.transport.snapshot()['replay_confirmations_remaining'], 1)
        self.transport._backend_reachable(next_probe)
        self.assertEqual(self.transport.dispatch_slots(10), 10)


class ProcessPauseTests(unittest.TestCase):
    def setUp(self):
        self.clock = [0.0]
        self.records = []
        self.monitor = PauseMonitor(clock=lambda: self.clock[0], wall_clock=lambda: 1000 + self.clock[0],
                                    callback=self.records.append)
        self.monitor.start()
        self.time_patch = patch('archive_scout.network.replay_turn.time.monotonic',
                                side_effect=lambda: self.clock[0])
        self.time_patch.start()
        self.addCleanup(self.time_patch.stop)

    def test_worker_detects_gap_before_watchdog_and_records_it_once(self):
        first, second = (ReplayTurn(20, pause_monitor=self.monitor) for _ in range(2))
        first.start()
        second.start()
        self.clock[0] = 185
        for turn in (first, second):
            with self.assertRaises(ReplayPauseInterrupted) as caught:
                turn.remaining()
            self.assertEqual(caught.exception.pause['incident_id'], 1)
        self.monitor.observe()  # Watchdog finally wakes after the two workers.
        self.assertEqual(len(self.records), 1)
        self.assertEqual(self.records[0]['seconds'], 185)

    def test_normal_deadline_and_heartbeat_gap_without_overdue_turn_are_not_refunded(self):
        turn = ReplayTurn(20, pause_monitor=self.monitor)
        turn.start()
        for second in (5, 10, 15, 25):
            self.clock[0] = second
            self.monitor.observe()
        with self.assertRaises(ReplayTurnExpired):
            turn.remaining()
        self.assertEqual(self.records, [])
        other = ReplayTurn(200, pause_monitor=self.monitor)
        other.start()
        self.clock[0] = 60
        self.assertEqual(other.remaining(), 165)
        self.assertEqual(len(self.records), 1)

    def test_inactive_monitor_does_not_convert_idle_time_into_process_pause(self):
        self.monitor.close()
        self.clock[0] = 200
        self.monitor.start()
        turn = ReplayTurn(20, pause_monitor=self.monitor)
        turn.start()
        self.assertEqual(self.records, [])

    def test_paused_transport_preserves_cause_without_starting_route_recovery(self):
        transport = ResilientTransport(pool_size=1, connect_timeout=1, read_timeout=2,
                                       mode='httpx', trust_env=False)
        self.addCleanup(transport.close)
        transport.replay_route_recovery = True
        transport.CONNECTION_FAILURE_THRESHOLD = 1
        original = ConnectionRefusedError(errno.ECONNREFUSED, 'resume-time refusal')
        def failed(url, *_args, **_kwargs):
            _backend_attempted(url)
            self.clock[0] = 185
            raise original
        turn = ReplayTurn(20, pause_monitor=self.monitor)
        token = replay_turn.set(turn)
        try:
            with tempfile.TemporaryDirectory() as folder, \
                 patch.object(transport.backends['httpx'], 'download', side_effect=failed):
                with self.assertRaises(ReplayPauseInterrupted) as caught:
                    transport.download('https://fixture.test/', {}, Path(folder) / 'capture',
                                       1024, threading.Event())
            self.assertIs(caught.exception.__cause__, original)
            self.assertEqual(caught.exception.turn_id, turn.turn_id)
            snapshot = transport.snapshot()
            self.assertEqual(snapshot['connection_failure_streaks'], {})
            self.assertEqual(snapshot['replay_recovery_incidents'], 0)
            self.assertEqual(snapshot['interrupted_by_pause'], 1)
            self.assertEqual(snapshot['backend_failures'], {'connection_refused': 1})
            self.assertEqual(len(self.records), 1)
        finally:
            replay_turn.reset(token)

    def test_deadline_wrapper_after_pause_keeps_raw_timeout_in_journal(self):
        transport = ResilientTransport(pool_size=1, connect_timeout=1, read_timeout=2,
                                       mode='httpx', trust_env=False)
        self.addCleanup(transport.close)
        transport.error_run = Mock()
        timeout = TimeoutError('socket read timed out while process was suspended')
        expired = ReplayTurnExpired('active deadline expired')
        expired.__cause__ = timeout
        def failed(url, *_args, **_kwargs):
            _backend_attempted(url)
            self.clock[0] = 185
            raise expired
        token = replay_turn.set(ReplayTurn(20, pause_monitor=self.monitor))
        try:
            with tempfile.TemporaryDirectory() as folder, \
                 patch.object(transport.backends['httpx'], 'download', side_effect=failed):
                with self.assertRaises(ReplayPauseInterrupted) as caught:
                    transport.download('http://fixture.test/', {}, Path(folder) / 'capture',
                                       1024, threading.Event())
            self.assertIs(caught.exception.__cause__, expired)
            self.assertIs(caught.exception.__cause__.__cause__, timeout)
            transport.error_run.backend_failure.assert_called_once()
            args, kwargs = transport.error_run.backend_failure.call_args
            self.assertEqual(args[3], 'replay_deadline')
            self.assertIs(args[4], expired)
            self.assertEqual(kwargs['interruption']['incident_id'], 1)
            self.assertEqual(kwargs['turn_id'], caught.exception.turn_id)
            self.assertEqual(transport.snapshot()['connection_failure_streaks'], {})
        finally:
            replay_turn.reset(token)


class PauseThrottleEvidenceTests(unittest.TestCase):
    def test_observed_control_status_survives_pause_and_preserves_host_embargo(self):
        from archive_scout.cdx.client import HttpClient, RateLimitDeferred
        from archive_scout.downloads.rate_limit import FixedRateLimiter, SharedHostGate
        from archive_scout.network import transports

        requests = []
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                requests.append(self.path)
                self.send_response(int(self.path[1:]))
                self.send_header('Retry-After', '600')
                # The body is intentionally unusable: the explicit control
                # response must reach HostGate before body/clock validation.
                self.send_header('Content-Encoding', 'gzip')
                self.send_header('Content-Length', '1000000')
                self.end_headers()
                try:
                    self.wfile.write(b'not a gzip body')
                except OSError:
                    pass
            def log_message(self, *_args):
                pass
        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        backends = ['httpx', 'urllib3'] + (['curl'] if shutil.which('curl') else [])
        for backend in backends:
            for status in (429, 503):
                for method in ('get', 'download_to_path'):
                    with self.subTest(backend=backend, status=status, method=method):
                        clock, pauses = [100.0], []
                        monitor = PauseMonitor(clock=lambda: clock[0], wall_clock=lambda: clock[0],
                                               callback=pauses.append)
                        monitor.start()
                        original_headers = transports._backend_received_headers
                        def paused_headers(received_status):
                            original_headers(received_status)
                            clock[0] += 150
                            monitor.observe()
                        with tempfile.TemporaryDirectory() as folder, \
                                patch('archive_scout.network.replay_turn.time.monotonic',
                                      side_effect=lambda: clock[0]):
                            gate = SharedHostGate()
                            client = HttpClient(FixedRateLimiter(0), 1, 2, 'fixture', threading.Event(),
                                network_backend=backend, trust_environment=False, host_gate=gate,
                                rate_limit_attempts=1)
                            turn = ReplayTurn(20, pause_monitor=monitor)
                            token = replay_turn.set(turn)
                            before = len(requests)
                            try:
                                url = f'http://127.0.0.1:{server.server_port}/{status}'
                                destination = Path(folder) / 'capture'
                                with patch.object(transports, '_backend_received_headers', paused_headers), \
                                        self.assertRaises(RateLimitDeferred) as caught:
                                    if method == 'get':
                                        client.get(url, 1024)
                                    else:
                                        client.download_to_path(url, destination, 1024, retain_partial=False)
                                self.assertEqual(caught.exception.status, status)
                                self.assertEqual(len(pauses), 1)
                                self.assertFalse(turn.proven_no_request_sent)
                                self.assertEqual(gate.snapshot()['reason'], f'HTTP {status}')
                                # Restriction starts when headers arrive. The
                                # simulated 150 s pause must not restart it.
                                self.assertEqual(gate.snapshot()['remaining_pause'], 450)
                                self.assertTrue(gate.snapshot()['probe_required'])
                                self.assertEqual(gate.dispatch_slots(10), 0)
                                later = replay_turn.set(ReplayTurn(20, pause_monitor=monitor))
                                try:
                                    with self.assertRaises(ReplayDispatchDeferred):
                                        client.download_to_path(url, destination, 1024, retain_partial=False)
                                finally:
                                    replay_turn.reset(later)
                                self.assertEqual(len(requests) - before, 1)
                                state = client.transport.snapshot()
                                self.assertEqual(state['physical_request_calls'], 1)
                                self.assertEqual(state['response_headers_received'], {str(status): 1})
                                self.assertEqual(state['interrupted_by_pause'], 0)
                                self.assertEqual(state['proven_unsent_failures'], 0)
                                self.assertEqual(state['replay_recovery_incidents'], 0)
                            finally:
                                replay_turn.reset(token)
                                client.close()


@unittest.skipUnless(os.name == 'posix', 'SIGSTOP/SIGCONT fixture requires POSIX')
class ActualProcessSuspendTests(unittest.TestCase):
    def test_short_real_process_suspend_interrupts_without_connectivity_penalty(self):
        # Scale only the detection threshold/budget. The OS actually suspends
        # every child thread; no fake clock or monkeypatched wait is used.
        source = r'''
import errno, json, sys, threading, time
from pathlib import Path
from unittest.mock import patch
from archive_scout.network.pause import PauseMonitor
from archive_scout.network.replay_turn import ReplayPauseInterrupted, ReplayTurn, replay_turn
from archive_scout.network.transports import ResilientTransport, _backend_attempted
marker = Path(sys.argv[1])
records = []
monitor = PauseMonitor(threshold=1.0, callback=records.append)
monitor.start()
done = threading.Event()
def heartbeat():
    while not done.wait(.05):
        monitor.observe()
thread = threading.Thread(target=heartbeat, daemon=True)
thread.start()
transport = ResilientTransport(pool_size=1, connect_timeout=1, read_timeout=2,
                              mode='httpx', trust_env=False)
transport.replay_route_recovery = True
transport.CONNECTION_FAILURE_THRESHOLD = 1
def failed(url, *args, **kwargs):
    _backend_attempted(url)
    print('READY', flush=True)
    while not marker.exists():
        done.wait(.01)
    raise ConnectionRefusedError(errno.ECONNREFUSED, 'controlled resume-time failure')
token = replay_turn.set(ReplayTurn(.2, pause_monitor=monitor))
try:
    with patch.object(transport.backends['httpx'], 'download', side_effect=failed):
        try:
            transport.download('http://fixture.invalid/', {}, marker.parent / 'capture',
                               1024, threading.Event())
            raise AssertionError('turn was not interrupted')
        except ReplayPauseInterrupted as exc:
            result = {'count': len(records), 'kind': exc.pause['kind'],
                      'streaks': transport.snapshot()['connection_failure_streaks'],
                      'incidents': transport.snapshot()['replay_recovery_incidents']}
    print(json.dumps(result), flush=True)
finally:
    done.set()
    thread.join(1)
    replay_turn.reset(token)
    transport.close()
'''
        with tempfile.TemporaryDirectory() as folder:
            marker = Path(folder) / 'resume'
            process = subprocess.Popen([sys.executable, '-u', '-c', source, str(marker)],
                cwd=Path(__file__).resolve().parents[2], stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True)
            try:
                import select
                ready, _, _ = select.select([process.stdout], [], [], 10)
                self.assertTrue(ready, 'child never reached the controlled transport call')
                self.assertEqual(process.stdout.readline().strip(), 'READY')
                process.send_signal(signal.SIGSTOP)
                marker.touch()
                time.sleep(1.7)
                process.send_signal(signal.SIGCONT)
                stdout, stderr = process.communicate(timeout=10)
                self.assertEqual(process.returncode, 0, stderr)
                result = json.loads(stdout)
                self.assertEqual(result, {'count': 1, 'kind': 'process_observation_gap',
                                          'streaks': {}, 'incidents': 0})
            finally:
                if process.poll() is None:
                    process.send_signal(signal.SIGCONT)
                    process.kill()
                    process.communicate(timeout=5)


if __name__ == '__main__':
    unittest.main()
