"""Real local connections verify observability without claiming live capacity."""
from __future__ import annotations

import base64
import hashlib
import http.server
import json
import shutil
import socket
import tempfile
import threading
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

from archive_scout.network.observations import BackendObservations
from archive_scout.network.replay_turn import ReplayTurn, replay_turn
from archive_scout.network.transports import (
    CurlBackend, HttpxBackend, Urllib3Backend, _BackendControls,
    _backend_attempted, _backend_controls, _backend_received_headers,
    _backend_response_headers, response_diagnostic,
)


BODY = b'Archive Scout local connection observation fixture.\n' * 32
DIGEST = base64.b32encode(hashlib.sha1(BODY).digest()).decode('ascii')


class _Server(http.server.ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self):
        super().__init__(('127.0.0.1', 0), _Handler)
        self.accepted = 0
        self.requests = []
        self.lock = threading.Lock()

    def get_request(self):
        sock, address = super().get_request()
        with self.lock:
            self.accepted += 1
        return sock, address


class _Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *args):
        pass

    def do_GET(self):
        with self.server.lock:
            self.server.requests.append(self.path)
        redirect = self.path == '/redirect'
        self.send_response(302 if redirect else 200)
        if redirect:
            self.send_header('Location', '/keep')
        self.send_header('Content-Length', str(0 if redirect else len(BODY)))
        self.send_header('Content-Type', 'text/plain')
        if self.path == '/close':
            self.send_header('Connection', 'close')
            self.close_connection = True
        else:
            self.send_header('Connection', 'keep-alive')
            self.send_header('Keep-Alive', 'timeout=10')
        self.end_headers()
        if not redirect:
            self.wfile.write(BODY)
            self.wfile.flush()


@contextmanager
def _observe(name, observations=None, **kwargs):
    observations = observations or BackendObservations()
    controls = _BackendControls(None, None, None,
        connection_callback=lambda event, amount: observations.note(name, event, amount), **kwargs)
    token = _backend_controls.set(controls)
    try:
        yield observations, controls
    finally:
        _backend_controls.reset(token)


class ConnectionObservabilityTests(unittest.TestCase):
    def setUp(self):
        self.server = _Server()
        self.thread = threading.Thread(target=self.server.serve_forever,
                                       kwargs={'poll_interval': .01}, daemon=True)
        self.thread.start()
        self.url = f'http://127.0.0.1:{self.server.server_port}'
        self.addCleanup(self._close_server)

    def _close_server(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    def _backend(self, cls):
        backend = cls(pool_size=2, connect_timeout=10, read_timeout=2, trust_env=False)
        self.addCleanup(backend.close)
        return backend

    def test_pooled_backends_observe_reuse_and_server_close_separately(self):
        for cls in (HttpxBackend, Urllib3Backend):
            for path, connections, reused in (('/keep', 1, 2), ('/close', 3, 0)):
                with self.subTest(backend=cls.name, path=path):
                    backend = self._backend(cls)
                    accepted_before = self.server.accepted
                    with tempfile.TemporaryDirectory() as folder, _observe(cls.name) as (metrics, _):
                        for i in range(3):
                            destination = Path(folder) / str(i)
                            response = backend.download(self.url + path, {}, destination,
                                len(BODY) + 1, threading.Event(), expected_digest=DIGEST)
                            self.assertEqual(destination.read_bytes(), BODY)
                            self.assertEqual(response.candidate_digest, DIGEST)
                        detail = metrics.snapshot()['by_backend'][cls.name]
                    self.assertEqual(detail['request_calls'], 3)
                    self.assertEqual(detail['response_headers'], 3)
                    self.assertEqual(detail['response_headers_by_status'], {'200': 3})
                    self.assertEqual(detail['tcp_connect_attempts'], connections)
                    self.assertEqual(detail['tcp_connect_succeeded'], connections)
                    self.assertEqual(detail['connection_uses'], 3)
                    self.assertEqual(detail['new_connection_uses'], 3 - reused)
                    self.assertEqual(detail.get('reused_connection_uses', 0), reused)
                    self.assertEqual(self.server.accepted - accepted_before, connections)
                    self.assertNotIn('connection_use_unobserved_headers', detail)
                    if path == '/keep':
                        self.assertEqual(detail['headers_connection_keep_alive'], 3)
                        self.assertEqual(detail['headers_keep_alive_present'], 3)
                    else:
                        self.assertEqual(detail['headers_connection_close'], 3)
                    backend.close()

    def test_real_refusal_counts_connect_operation_without_fabricating_success_or_reuse(self):
        sock = socket.socket()
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
        sock.close()
        for cls in (HttpxBackend, Urllib3Backend):
            with self.subTest(backend=cls.name):
                backend = self._backend(cls)
                with _observe(cls.name) as (metrics, _):
                    with self.assertRaises(Exception):
                        backend.request(f'http://127.0.0.1:{port}/', {}, 1024, threading.Event())
                    detail = metrics.snapshot()['by_backend'][cls.name]
                self.assertEqual(detail['request_calls'], 1)
                self.assertEqual(detail['tcp_connect_attempts'], 1)
                self.assertEqual(detail.get('tcp_connect_succeeded', 0), 0)
                self.assertEqual(detail.get('response_headers', 0), 0)
                self.assertEqual(detail.get('connection_uses', 0), 0)
                self.assertIsNone(detail['reuse_fraction_of_observed_connection_uses'])

    def test_redirect_hops_observed_once_even_without_pacer(self):
        for cls in (HttpxBackend, Urllib3Backend):
            with self.subTest(backend=cls.name):
                backend = self._backend(cls)
                starts = []
                with _observe(cls.name, before_request=starts.append) as (metrics, _):
                    response = backend.request(self.url + '/redirect', {}, len(BODY) + 1,
                                               threading.Event())
                    detail = metrics.snapshot()['by_backend'][cls.name]
                self.assertEqual(response.data, BODY)
                self.assertEqual(starts, [self.url + '/redirect', self.url + '/keep'])
                self.assertEqual(detail['request_calls'], 2)
                self.assertEqual(detail['response_headers'], 2)
                self.assertEqual(detail['response_headers_by_status'], {'302': 1, '200': 1})

    @unittest.skipUnless(shutil.which('curl'), 'curl unavailable')
    def test_curl_reports_new_connections_without_inventing_failed_dial_count(self):
        backend = CurlBackend(10, 2, trust_env=False)
        with _observe('curl') as (metrics, _):
            for _ in range(2):
                response = backend.request(self.url + '/keep', {}, len(BODY) + 1,
                                           threading.Event())
                self.assertEqual(response.data, BODY)
            detail = metrics.snapshot()['by_backend']['curl']
        self.assertEqual(detail['curl_process_calls'], 2)
        self.assertEqual(detail['curl_connection_reports'], 2)
        self.assertEqual(detail['curl_connections_reported'], 2)
        self.assertEqual(detail['request_calls'], 2)
        self.assertEqual(detail['response_headers'], 2)
        self.assertNotIn('tcp_connect_attempts', detail)
        self.assertNotIn('reused_connection_uses', detail)
        self.assertIsNone(detail['refusals_per_instrumented_connect_attempt'])

    def test_first_headers_apply_controls_before_route_callbacks_once(self):
        order = []
        with _observe('httpx',
                response_headers_callback=lambda status, fields: order.append(('control', status, fields)),
                response_callback=lambda status: order.append(('legacy', status)),
                headers_callback=lambda status: order.append(('route', status))) as (metrics, controls):
            _backend_attempted(self.url)
            _backend_response_headers(503, {'Retry-After': '15', 'Authorization': 'secret',
                                           'Connection': 'close'})
            _backend_received_headers(503)
            self.assertEqual(controls.headers_received, 1)
            detail = metrics.snapshot()['by_backend']['httpx']
        self.assertEqual(order, [('control', 503, {'retry-after': '15', 'connection': 'close'}),
                                 ('legacy', 503), ('route', 503)])
        self.assertEqual(detail['response_headers'], 1)
        self.assertEqual(detail['headers_503'], 1)

    def test_control_callback_failure_retains_header_fact_without_recovery_vote(self):
        def failed_control(_status, _fields):
            raise OSError('fixture persistence failure')
        route_votes = []
        turn = ReplayTurn(20)
        token = replay_turn.set(turn)
        try:
            with _observe('httpx', response_headers_callback=failed_control,
                          headers_callback=route_votes.append) as (metrics, controls):
                _backend_attempted(self.url)
                with self.assertRaisesRegex(OSError, 'persistence failure'):
                    _backend_response_headers(429, {'Retry-After': '60'})
                self.assertEqual(controls.headers_received, 1)
                self.assertEqual(turn.response_headers_received, 1)
                self.assertFalse(turn.proven_no_request_sent)
                self.assertEqual(metrics.snapshot()['by_backend']['httpx']['headers_429'], 1)
                self.assertEqual(route_votes, [])
        finally:
            replay_turn.reset(token)


class BoundedObservationTests(unittest.TestCase):
    def test_buckets_and_backend_names_are_bounded_and_empty_rates_unknown(self):
        metrics = BackendObservations()
        with patch('archive_scout.network.observations.time.monotonic') as clock:
            for i in range(1000):
                clock.return_value = i
                metrics.note('untrusted-' + str(i), 'request_calls')
                metrics.note('httpx', 'request_calls')
                metrics.note('httpx', 'headers_200')
            self.assertEqual(len(metrics.recent['httpx']), 31)
            self.assertEqual(set(metrics.totals), {'httpx', 'other'})
            snapshot = metrics.snapshot()
            self.assertEqual(snapshot['by_backend']['httpx']['request_calls'], 1000)
            self.assertIsNone(snapshot['by_backend']['httpx']['refusals_per_instrumented_connect_attempt'])
            self.assertEqual(snapshot['recent_30s']['httpx']['request_calls'], 30)
            clock.return_value = 2000
            later = metrics.snapshot()['recent_30s']['httpx']
            self.assertNotIn('request_calls', later)
            self.assertIsNone(later['reuse_fraction_of_observed_connection_uses'])
        json.dumps(snapshot, allow_nan=False)

    def test_selected_connection_headers_are_bounded_and_other_headers_not_exposed(self):
        result = response_diagnostic(200, {'Connection': 'keep-alive', 'Keep-Alive': 'x' * 1000,
                                          'Authorization': 'secret'}, 'http://fixture/')
        self.assertEqual(result['response_headers']['connection'], 'keep-alive')
        self.assertEqual(len(result['response_headers']['keep-alive']), 500)
        self.assertNotIn('authorization', result['response_headers'])


if __name__ == '__main__':
    unittest.main()
