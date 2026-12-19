"""Deterministic fixed cooldown regressions and durable cross-process races."""
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from archive_scout.downloads import rate_limit as rate
from archive_scout.downloads.cooldown import BARE_503_REASON, CooldownStore


class Clock:
    now = 1000.0

    def monotonic(self):
        return self.now

    def time(self):
        return 1_800_000_000 + self.now


class ConsolidatedGateTests(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        self.enterContext(patch.object(rate, 'time', self.clock))
        self.tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(self.tmp) / 'cooldown.sqlite3'
        self.stop = threading.Event()
        self.gate = self.new_gate()

    def new_gate(self):
        store = CooldownStore(self.path)
        self.addCleanup(store.close)
        return rate.SharedHostGate(60, 600, store=store)

    def trip(self, g=None):
        g = g or self.gate
        self.clock.now += g.OUTAGE_AGE + 1
        p = g.acquire_request(self.stop, wait=False)
        self.assertIsNotNone(p)
        for n in range(19):
            self.assertEqual(g.replay_service_unavailable(p, str(n)), 0)
        return round(g.replay_service_unavailable(p, '19'))

    def recover(self, g=None):
        g = g or self.gate
        self.clock.now += g.remaining() + .01
        p = g.acquire_request(self.stop, wait=False)
        self.assertIsNotNone(p)
        self.assertTrue(p.probe)
        g.note_response_headers(p, 200)
        g.finish_request(p, True)
        return p

    def test_sustained_cluster_and_immediate_reopening(self):
        g = self.gate
        self.assertEqual(self.trip(), 30)
        self.assertEqual(g.dispatch_slots(10), 0)
        p = self.recover()
        self.assertTrue(g.permit_is_current(p))
        self.assertEqual(g.dispatch_slots(10), 10)
        self.assertEqual(g.snapshot()['service_failures'], 0)
        self.assertEqual(self.trip(), 30)
        self.assertFalse(g.permit_is_current(p))

    def test_failure_bursts_require_minimum_outage_age(self):
        g = self.gate
        p = g.acquire_request(self.stop, wait=False)
        for i in range(80):
            self.assertEqual(g.replay_service_unavailable(p, str(i)), 0)
        self.clock.now += g.OUTAGE_AGE - 1
        self.assertEqual(g.replay_service_unavailable(p, 'early'), 0)
        self.clock.now += 1
        self.assertEqual(g.replay_service_unavailable(p, 'sustained'), 30)

    def test_healthy_headers_and_attributed_404_clear_failure_streak(self):
        g = self.gate
        p = g.acquire_request(self.stop, wait=False)
        for status, observer in ((200, g.note_response_headers),
                                 (404, g.note_service_response)):
            self.clock.now += 61
            for i in range(19):
                self.assertEqual(g.replay_service_unavailable(p, str(i)), 0)
            observer(p, status)
            self.assertEqual(g.snapshot()['service_failures'], 0)
            self.assertEqual(g.snapshot()['seconds_since_good'], 0)
            self.assertEqual(g.dispatch_slots(10), 10)

    def test_stale_and_nonqualifying_status_cannot_clear_failure_streak(self):
        g = self.gate
        g.pause_for_rate_limit(30)
        self.recover()
        p = g.acquire_request(self.stop, wait=False)
        self.clock.now += 61
        for i in range(19):
            g.replay_service_unavailable(p, str(i))
        g.note_service_response(rate.HostPermit(g.generation - 1), 200)
        for status in (302, 403, 429, 500, 503):
            g.note_service_response(p, status)
        self.assertEqual(g.snapshot()['service_failures'], 19)
        self.assertEqual(g.replay_service_unavailable(p, 'last'), 30)

    def test_hard_lineage_and_deadline_survive_bare_control(self):
        g = self.gate
        g.pause_for_rate_limit(1200, 'HTTP 429')
        self.clock.now += 10
        g.pause_for_rate_limit(30, 'sustained HTTP 503')
        self.assertEqual(round(g.remaining()), 1190)
        other = self.new_gate()
        self.assertEqual(round(other.remaining()), 1190)
        self.assertEqual(other.snapshot()['reason'], 'HTTP 429')
        self.recover(other)
        self.assertEqual(g.dispatch_slots(10), 10)
        self.assertEqual(self.trip(), 30)

    def test_new_owner_sees_pause_and_recovery(self):
        a = self.gate
        old = a.acquire_request(self.stop, wait=False)
        b = self.new_gate()
        self.assertEqual(self.trip(b), 30)
        self.assertFalse(a.permit_is_current(old))
        self.assertEqual(a.dispatch_slots(10), 0)
        self.recover(b)
        self.assertEqual(a.dispatch_slots(10), 10)
        self.assertFalse(a.permit_is_current(old))

    def test_cas_active_lease_and_intervening_incident(self):
        a, b = self.gate, self.new_gate()
        self.trip(a)
        self.clock.now += a.remaining() + .01
        p = a.acquire_request(self.stop, wait=False)
        self.assertTrue(p.probe)
        self.assertIsNone(b.acquire_request(self.stop, wait=False))
        self.clock.now += 1
        b.pause_for_rate_limit(400, 'HTTP 429')
        active = b.store.read()
        a.finish_request(p, True)
        self.assertEqual(a.store.read(), active)
        self.assertEqual(round(a.remaining()), 400)
        self.recover(b)
        self.assertEqual(a.dispatch_slots(10), 10)

    def test_missed_recovery_epoch_invalidates_old_permit(self):
        a = self.gate
        p = a.acquire_request(self.stop, wait=False)
        b = self.new_gate()
        self.trip(b)
        self.recover(b)
        self.assertFalse(a.permit_is_current(p))
        self.assertEqual(a.dispatch_slots(10), 10)

    def test_pause_write_failure_is_conservative(self):
        g = self.gate
        p = g.acquire_request(self.stop, wait=False)
        with patch.object(g.store, 'pause', side_effect=sqlite3.OperationalError('locked')):
            with self.assertRaises(sqlite3.OperationalError):
                g.pause_for_rate_limit(90)
        self.assertFalse(g.permit_is_current(p))
        self.assertEqual(round(g.remaining()), 90)
        self.assertEqual(g.dispatch_slots(10), 0)
        self.assertEqual(g.snapshot()['cooldown_persistence_failures'], 1)
        self.assertTrue(g.snapshot()['cooldown_persistence_unconfirmed'])

    def test_sustained_outage_uses_fixed_pause_even_after_failed_probe(self):
        g = self.gate
        for _ in range(6):
            self.assertEqual(self.trip(), 30)
            self.clock.now += g.remaining() + .01
            p = g.acquire_request(self.stop, wait=False)
            self.assertTrue(p.probe)
            g.finish_request(p, False)
            self.assertEqual(round(g.remaining()), 30)
            self.recover()
            self.assertEqual(g.dispatch_slots(10), 10)


if __name__ == '__main__':
    unittest.main()
