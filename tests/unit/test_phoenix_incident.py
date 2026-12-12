"""Regression checks for the December Phoenix acquisition incident."""
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from archive_scout.downloads import rate_limit as rate
from archive_scout.downloads.cooldown import CooldownStore
from archive_scout.events import Stopped


class PhoenixTests(unittest.TestCase):
    def setUp(self):
        self.now = 10000.0
        self.stop = threading.Event()
        clock = SimpleNamespace(time=lambda: self.now, monotonic=lambda: self.now)
        fake = patch.object(rate, "time", clock)
        fake.start()
        self.addCleanup(fake.stop)
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "gate.sqlite3"

    def gate(self):
        store = CooldownStore(self.path)
        self.addCleanup(store.close)
        return rate.SharedHostGate(60, 600, store=store)

    def test_one_probe_across_clients_and_gradual_reopening(self):
        a, b = self.gate(), self.gate()
        old = b.acquire_request(self.stop)
        a.pause_for_rate_limit()
        self.assertFalse(b.permit_is_current(old))
        self.assertIsNone(b.acquire_request(self.stop, wait=False))
        self.now += 60
        probe = a.acquire_request(self.stop, wait=False)
        self.assertTrue(probe.probe)
        self.assertIsNone(b.acquire_request(self.stop, wait=False))
        a.finish_request(probe, True)
        self.assertEqual(b.dispatch_slots(10), 1)
        for _ in range(3):
            b.note_service_response(b.acquire_request(self.stop), 200)
        self.assertEqual(b.dispatch_slots(10), 2)
        self.assertEqual(b.pause_for_rate_limit(), 120)
        self.assertEqual(a.dispatch_slots(10), 0)

    def test_unexpired_header_survives_restart_and_shorter_signal(self):
        for delay in (300, 1800, 21600):
            gate = self.gate()
            self.assertEqual(gate.pause_for_rate_limit(delay), delay)
            gate.store.close()
            self.now += 1
            other = self.gate()
            self.assertEqual(other.pause_for_rate_limit(5), delay - 1)
            self.assertEqual(other.dispatch_slots(10), 0)
            self.now += delay
            permit = other.acquire_request(self.stop, wait=False)
            self.assertTrue(permit.probe)
            other.finish_request(permit, True)

    def test_no_header_backoff_coalesces_and_caps(self):
        gate = self.gate()
        for delay in [60, 120, 240, 480, 600, 600]:
            self.assertEqual(gate.pause_for_rate_limit(), delay)
            self.assertEqual(gate.pause_for_rate_limit(), delay)
            self.now += delay
        probe = gate.acquire_request(self.stop, wait=False)
        gate.finish_request(probe, True)
        self.now += 301
        self.assertEqual(gate.pause_for_rate_limit(), 60)

    def test_abandoned_probe_expires_and_late_success_cannot_reopen(self):
        a, b = self.gate(), self.gate()
        a.pause_for_rate_limit(10)
        self.now += 10
        first = a.acquire_request(self.stop, wait=False)
        self.assertEqual(b.dispatch_slots(10), 0)
        self.now += 301
        self.assertTrue(b.acquire_request(self.stop, wait=False).probe)
        b.pause_for_rate_limit(1800)
        a.finish_request(first, True)
        self.assertEqual(a.remaining(), 1800)
        self.stop.set()
        with self.assertRaises(Stopped):
            a.acquire_request(self.stop)

    def test_throttled_probe_followed_by_bare_503_releases_lease(self):
        a, b = self.gate(), self.gate()
        a.pause_for_rate_limit(60)
        self.now += 60
        probe = a.acquire_request(self.stop, wait=False)
        self.assertEqual(a.replay_service_unavailable(probe, "fixture"), 120)
        self.assertEqual(b.remaining(), 120)
        self.now += 120
        self.assertTrue(b.acquire_request(self.stop, wait=False).probe)

    def test_one_legacy_walk_for_two_targets_and_exact_scope_counts(self):
        from archive_scout.cdx.parameters import cdx_query_signature
        from archive_scout.config import ProjectConfig
        from archive_scout.database.connection import open_database
        from archive_scout.database.repositories import get_or_create_target, upsert_captures
        from archive_scout.downloads.downloader import _capture_progress_counts
        from archive_scout.scanning.pending import _reconcile_legacy_pending, reconciliation_done

        cfg = ProjectConfig(self.path.parent, ["a.test/*", "b.test/*"], ["needle"],
                            from_date="2001", to_date="2003").normalized()
        db = open_database(cfg.output_dir)
        self.addCleanup(db.close)
        with db:
            for name in [*cfg.targets, "outside.test/*"]:
                tid = get_or_create_target(db, name)
                signature = cdx_query_signature(cfg.for_target(name))
                upsert_captures(db, [(stamp, "http://" + name[:-1], "text/html", "200", "", 32)
                                     for stamp in ("20020101000000", "20050101000000")], tid, signature)
            db.execute("UPDATE captures SET state='downloaded'")
        trace = []
        db.set_trace_callback(trace.append)
        _reconcile_legacy_pending(db, cfg, self.stop)
        self.assertTrue(reconciliation_done(db, cfg))
        self.assertEqual(sum("SELECT c.id FROM captures c NOT INDEXED" in s for s in trace), 2)
        self.assertEqual(db.execute("SELECT count(*) FROM captures WHERE state='downloaded'").fetchone()[0], 4)
        self.assertEqual(_capture_progress_counts(db, cfg), {"downloaded_unscanned": 2})
        self.assertTrue(any("errors_capture_lookup_idx" in s for s in trace))
