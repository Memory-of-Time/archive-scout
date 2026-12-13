"""A failed cooldown journal write must not reopen local admission."""
from __future__ import annotations

import http.server
import sqlite3
import threading
import unittest
from unittest.mock import patch

from archive_scout.cdx.client import HttpClient
from archive_scout.downloads.cooldown import CooldownStore
from archive_scout.downloads.rate_limit import FixedRateLimiter, SharedHostGate
from archive_scout.network.transports import exception_chain


class EmbargoPersistenceTests(unittest.TestCase):
    def make_gate(self):
        store = CooldownStore(':memory:')
        self.addCleanup(store.close)
        return store, SharedHostGate(store=store)

    def test_failed_write_stays_closed_across_stale_and_cleared_store_refresh(self):
        clock = [100.0]
        with patch('archive_scout.downloads.rate_limit.time.monotonic', side_effect=lambda: clock[0]), \
                patch('archive_scout.downloads.rate_limit.time.time', side_effect=lambda: clock[0] + 1000):
            store, gate = self.make_gate()
            old = gate.acquire_request(threading.Event(), wait=False)
            error = sqlite3.OperationalError('fixture journal locked')
            with patch.object(store, 'pause', side_effect=error):
                with self.assertRaises(sqlite3.OperationalError) as caught:
                    gate.pause_for_rate_limit(60, 'HTTP 429')
            self.assertIs(caught.exception, error)
            self.assertFalse(gate.permit_is_current(old))
            self.assertEqual(gate.dispatch_slots(10), 0)
            self.assertIsNone(gate.acquire_request(threading.Event(), wait=False))
            self.assertEqual(gate.remaining(), 60)
            self.assertTrue(gate.snapshot()['cooldown_persistence_unconfirmed'])
            # Another process can write/clear older, shorter evidence. It has
            # never observed our failed write and cannot cancel this deadline.
            store.db.execute("UPDATE cooldown SET until_utc=1105,level=1,reason='HTTP 503'")
            self.assertEqual(gate.remaining(), 60)
            store.db.execute("UPDATE cooldown SET until_utc=0,level=0,reason=''")
            self.assertEqual(gate.remaining(), 60)
            self.assertEqual(gate.snapshot()['reason'], 'HTTP 429')
            clock[0] = 159
            self.assertEqual(gate.dispatch_slots(10), 0)
            clock[0] = 161
            self.assertEqual(gate.dispatch_slots(10), 1)
            probe = gate.acquire_request(threading.Event(), wait=False)
            self.assertTrue(probe.probe)
            self.assertIsNone(gate.acquire_request(threading.Event(), wait=False))
            gate.finish_request(old, recovered=True)
            self.assertTrue(gate.snapshot()['probe_required'])
            gate.finish_request(probe, recovered=True)
            state = gate.snapshot()
            self.assertEqual(gate.dispatch_slots(10), 10)
            self.assertFalse(state['cooldown_persistence_unconfirmed'])
            self.assertEqual(state['cooldown_persistence_failures'], 1)
            self.assertEqual(state['cooldown_persistence_error_type'], 'OperationalError')

    def test_failed_shorter_control_never_shortens_existing_deadline(self):
        with patch('archive_scout.downloads.rate_limit.time.monotonic', return_value=100.0), \
                patch('archive_scout.downloads.rate_limit.time.time', return_value=1100.0):
            store, gate = self.make_gate()
            gate.pause_for_rate_limit(120, 'HTTP 429')
            with patch.object(store, 'pause', side_effect=OSError('fixture disk failure')):
                with self.assertRaises(OSError):
                    gate.pause_for_rate_limit(5, 'HTTP 503')
            self.assertEqual(gate.remaining(), 120)
            self.assertEqual(gate.dispatch_slots(10), 0)
            self.assertTrue(gate.snapshot()['cooldown_persistence_unconfirmed'])

    def test_failure_after_commit_keeps_error_and_local_safety_without_claiming_durability(self):
        with patch('archive_scout.downloads.rate_limit.time.monotonic', return_value=100.0), \
                patch('archive_scout.downloads.rate_limit.time.time', return_value=1100.0):
            store, gate = self.make_gate()
            original = store.pause
            error = sqlite3.OperationalError('fixture readback failed')

            def write_then_fail(*args):
                original(*args)
                raise error

            with patch.object(store, 'pause', side_effect=write_then_fail):
                with self.assertRaises(sqlite3.OperationalError) as caught:
                    gate.pause_for_rate_limit(60, 'HTTP 429')
            self.assertIs(caught.exception, error)
            self.assertEqual(store.read()[0], 1160.0)
            self.assertEqual(gate.remaining(), 60)
            self.assertEqual(gate.dispatch_slots(10), 0)
            self.assertTrue(gate.snapshot()['cooldown_persistence_unconfirmed'])

    def test_real_control_headers_keep_gate_closed_when_journal_fails(self):
        requests = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                requests.append(self.path)
                self.send_response(429)
                self.send_header('Retry-After', '60')
                self.send_header('Content-Length', '0')
                self.end_headers()

            def log_message(self, *args):
                pass

        server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, kwargs={'poll_interval': .01}, daemon=True).start()
        store, gate = self.make_gate()
        client = HttpClient(FixedRateLimiter(0), 1, 2, 'fixture', threading.Event(),
            network_backend='httpx', trust_environment=False, host_gate=gate,
            rate_limit_attempts=1)
        self.addCleanup(client.close)
        error = sqlite3.OperationalError('fixture journal locked')
        with patch.object(store, 'pause', side_effect=error):
            with self.assertRaises(Exception) as caught:
                client.get(f'http://127.0.0.1:{server.server_port}/control', 1024)
        self.assertIn(error, list(exception_chain(caught.exception)))
        self.assertEqual(requests, ['/control'])
        self.assertEqual(gate.dispatch_slots(10), 0)
        self.assertGreater(gate.remaining(), 50)
        self.assertIsNone(gate.acquire_request(threading.Event(), wait=False))
        transport = client.transport.snapshot()
        self.assertEqual(transport['physical_request_calls'], 1)
        observations = transport['connection_observations']['by_backend']['httpx']
        self.assertEqual(observations['response_headers_by_status'], {'429': 1})
        self.assertEqual(transport['proven_unsent_failures'], 0)


if __name__ == '__main__':
    unittest.main()
