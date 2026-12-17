"""Deterministic cooldown/ramp regressions, including durable CAS races."""
import os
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
        self.fake = patch.object(rate, 'time', self.clock)
        self.fake.start()
        self.addCleanup(self.fake.stop)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)/'cooldown.sqlite3'
        self.stop = threading.Event()
        self.gate = self.new_gate()

    def new_gate(self):
        store = CooldownStore(self.path)
        self.addCleanup(store.close)
        return rate.SharedHostGate(60, 600, store=store)

    def trip(self, g=None):
        g = g or self.gate
        p = g.acquire_request(self.stop, wait=False)
        for n in range(3):
            result = g.replay_service_unavailable(p, str(n))
        return round(result)

    def recover(self, g=None):
        g = g or self.gate
        self.clock.now += g.remaining()+.01
        p = g.acquire_request(self.stop, wait=False)
        self.assertTrue(p.probe)
        g.note_response_headers(p, 200)
        g.finish_request(p, True)
        return p

    def successes(self, n, status=200, g=None, step=1.0):
        g = g or self.gate
        for _ in range(n):
            self.clock.now += step
            p = g.acquire_request(self.stop, wait=False)
            self.assertIsNotNone(p)
            g.note_response_headers(p, status)
            g.note_service_response(p, status)

    def level(self, n):
        for i in range(n):
            self.trip()
            self.recover()

    def test_sustained_clean_decay_one_level_and_rollback(self):
        self.level(4)
        generation = self.gate.generation
        self.successes(self.gate.DECAY_SUCCESSES-1)
        self.assertEqual(self.gate.incidents, 4)
        self.successes(1)
        self.assertEqual(self.gate.store.read()[1], 3)
        self.assertEqual(self.gate.generation, generation)
        self.assertEqual(self.gate.dispatch_slots(10), 10)
        self.assertEqual(self.gate.snapshot()['throttle_level_decays'], 1)
        with patch.dict(os.environ, {'ARCHIVE_SCOUT_503_DECAY':'0'}):
            self.successes(90)
        self.assertEqual(self.gate.incidents, 3)
        self.assertEqual(self.trip(), 480)

    def test_bursts_and_window_bound_and_min_duration(self):
        self.level(4)
        self.successes(80, step=.01)
        self.assertEqual(self.gate.incidents, 4)
        self.clock.now += 121
        self.successes(self.gate.DECAY_SUCCESSES-1)
        self.assertEqual(self.gate.incidents, 4)
        # 4 disqualifying bare 503s separated by 2xx header votes.
        for n in range(4):
            p = self.gate.acquire_request(self.stop, wait=False)
            self.gate.replay_service_unavailable(p, str(n))
            self.gate.note_response_headers(p, 200)
        self.successes(10)
        self.assertEqual(self.gate.incidents, 4)

    def test_404_ramp_not_decay_raw_header_no_credit(self):
        self.level(4)
        g=self.gate
        p = g.acquire_request(self.stop, wait=False)
        for _ in range(100):
            g.note_response_headers(p, 200)
        self.assertEqual(g.dispatch_slots(10), 1)
        self.successes(100, status=404)
        self.assertEqual(g.dispatch_slots(10), 10)
        self.assertEqual(g.incidents, 4)
        self.assertEqual(g.snapshot()['throttle_level_decays'], 0)

    def test_probe_stale_and_nonqualifying_status(self):
        self.level(3)
        p = rate.HostPermit(self.gate.generation-1)
        pr = rate.HostPermit(self.gate.generation, True)
        for _ in range(100):
            self.gate.note_service_response(p, 200)
            self.gate.note_service_response(pr, 200)
        for status in (302,403,429,500,503):
            self.successes(5,status)
        self.assertEqual(self.gate.incidents,3)
        self.assertEqual(self.gate.dispatch_slots(10),1)

    def test_hard_lineage_and_deadline_survive_bare_control(self):
        self.level(3)
        self.gate.pause_for_rate_limit(1200, 'HTTP 429')
        self.clock.now += 10
        self.gate.pause_for_rate_limit(reason=BARE_503_REASON)
        self.assertEqual(round(self.gate.remaining()),1190)
        self.recover()
        level=self.gate.incidents
        self.successes(100)
        self.assertEqual(self.gate.incidents,level)
        self.trip()
        self.recover()
        level=self.gate.incidents
        self.successes(100)
        self.assertEqual(self.gate.incidents,level)

    def test_foreign_level_only_change_preserves_ramp_and_fences_evidence(self):
        self.level(4)
        other=self.new_gate()
        self.successes(20,g=other)
        old_generation=other.generation
        old_ramp=other._ramp
        self.successes(self.gate.DECAY_SUCCESSES)
        self.assertEqual(other.dispatch_slots(10), min(10,1+old_ramp//4))
        self.assertEqual(other.generation,old_generation)
        self.assertEqual(other._decay_successes,0)
        self.assertEqual(other.incidents,3)

    def test_cas_active_lease_and_intervening_incident(self):
        self.level(4)
        g=self.gate
        stale=g.store.read()
        other=self.new_gate()
        self.assertTrue(other.store.decay(stale))
        self.assertFalse(g.store.decay(stale))
        g.dispatch_slots(10)
        old=g.store.read()
        self.trip(other)
        active=other.store.read()
        self.assertFalse(g.store.decay(old))
        self.assertEqual(g.store.read(),active)
        self.clock.now += other.remaining()+.01
        p=other.acquire_request(self.stop,wait=False)
        lease=other.store.read()
        self.assertFalse(g.store.decay(lease))
        self.assertEqual(g.store.read(),lease)
        other.finish_request(p,True)
        self.assertFalse(g.store.decay(old))

    def test_missed_recovery_epoch_invalidates_old_permit(self):
        self.level(3)
        a=self.gate
        p=a.acquire_request(self.stop,wait=False)
        other=self.new_gate()
        self.trip(other)
        self.recover(other)
        self.assertFalse(a.permit_is_current(p))
        self.assertEqual(a.dispatch_slots(10),1)

    def test_decay_write_failure_is_conservative(self):
        self.level(4)
        with patch.object(self.gate.store,'decay',side_effect=sqlite3.OperationalError('locked')):
            self.successes(self.gate.DECAY_SUCCESSES)
        self.assertEqual(self.gate.store.read()[1],4)
        self.assertEqual(self.gate.snapshot()['cooldown_decay_write_failures'],1)

    def test_sustained_outage_keeps_existing_escalation(self):
        waits=[]
        for _ in range(6):
            waits.append(self.trip())
            self.recover()
        self.assertEqual(waits,[60,120,240,480,600,600])


if __name__=='__main__':
    unittest.main()
