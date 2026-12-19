"""Deterministic shared admission checks. No public traffic."""
from contextlib import ExitStack
from types import SimpleNamespace
from archive_scout.cdx.client import _qualified_missing_replay
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from archive_scout.downloads.cooldown import BARE_503_REASON, CooldownStore
from archive_scout.downloads.rate_limit import SharedHostGate


class Admission(unittest.TestCase):
    def setUp(self):
        self.now = 1000.
        self.stop = threading.Event()
        self.enterContext(patch("time.monotonic", side_effect=lambda: self.now))
        self.enterContext(patch("time.time", side_effect=lambda: self.now))

    def enter_local_stores(self):
        self.stores = ExitStack()
        return self.stores

    def gate(self, path, base=60):
        store = CooldownStore(path)
        self.stores.callback(store.close)
        return SharedHostGate(base, 600, store=store)

    def test_failed_probe_and_stale_generation(self):
        gate = SharedHostGate()
        old = gate.acquire_request(self.stop)
        self.now += 61
        for i in range(20):
            gate.replay_service_unavailable(old, str(i))
        self.assertFalse(gate.permit_is_current(old))
        self.assertEqual(0, gate.dispatch_slots(10))
        self.now += 31
        probe = gate.acquire_request(self.stop, wait=False)
        self.assertTrue(probe.probe)
        self.now += 61
        self.assertIsNone(gate.acquire_request(self.stop, wait=False))
        gate.replay_service_unavailable(probe, "failed")
        gate.finish_request(probe, True)
        self.assertEqual(30, gate.remaining())
        self.now += 30
        current = gate.acquire_request(self.stop, wait=False)
        gate.finish_request(current, True)
        self.assertEqual(10, gate.dispatch_slots(10))

    def test_mixed_clusters(self):
        for base in (5, 60):
            gate = SharedHostGate(base, 600)
            for _ in range(50):
                permit = gate.acquire_request(self.stop, wait=False)
                for i in range(5):
                    gate.replay_service_unavailable(permit, str(i))
                gate.note_response_headers(permit, 200)
                self.now += 5
                self.assertEqual(gate.remaining(), 0)

    def test_deadline_survives_other_owner_and_restart(self):
        with tempfile.TemporaryDirectory() as d, self.subTest():
            path = Path(d) / 'state.db'
            with self.enter_local_stores():
                a, b = self.gate(path), self.gate(path)
                old = b.acquire_request(self.stop)
                a.pause_for_rate_limit(120)
                b.note_response_headers(old, 200)
                b.finish_request(old, True)
                b.pause_for_rate_limit(2, "HTTP 503")
                self.assertEqual(self.gate(path).remaining(), 120)
                self.assertFalse(a.permit_is_current(old))
                self.now += 120
                probe = b.acquire_request(self.stop, wait=False)
                self.assertIsNone(a.acquire_request(self.stop, wait=False))
                b.finish_request(probe, True)
                self.assertEqual(10, a.dispatch_slots(10))

    def test_proxy_404(self):
        response = SimpleNamespace(headers={"x-app-server": "proxy"},
            final_url="https://web.archive.org/web/20010911103000id_/http://example.com/")
        rejection = SimpleNamespace(status=404, category="missing_capture")
        self.assertFalse(_qualified_missing_replay(response, rejection))
        response.headers["X-Archive-Wayback-Runtime-Error"] = "URL not archived"
        self.assertTrue(_qualified_missing_replay(response, rejection))
        response.headers["Retry-After"] = "120"
        self.assertFalse(_qualified_missing_replay(response, rejection))

    def test_migration(self):
        for reason in (BARE_503_REASON, BARE_503_REASON + " (non-bare escalation history)", "HTTP 429", ""):
            with tempfile.TemporaryDirectory() as d, self.enter_local_stores():
                path = Path(d) / 'state.db'
                store = CooldownStore(path)
                store.db.execute("UPDATE cooldown SET until_utc=?,level=3,reason=?", (self.now+120, reason))
                store.close()
                self.assertEqual(self.gate(path).remaining(), 0 if reason == BARE_503_REASON else 120)
