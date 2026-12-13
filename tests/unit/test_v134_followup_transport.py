"""Offline behavioral gates for shared setup recovery and stale completions."""
from __future__ import annotations

import errno
import socket
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch

from archive_scout.network import replay_recovery as recovery
from archive_scout.network.replay_turn import (
    ReplayDispatchDeferred, ReplayTurn, ReplayTurnInterrupted, replay_turn,
)
from archive_scout.network.transports import (
    CurlTransportError, ResilientTransport, TransportExhaustedError, TransportResponse,
    _backend_attempted, _backend_received_headers, _pace_redirect_hop,
)


class BackendFenceTests(unittest.TestCase):
    def setUp(self):
        self.clock = [100.0]
        self.patcher = patch('archive_scout.network.transports.time.monotonic',
                             side_effect=lambda: self.clock[0])
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        self.transport = ResilientTransport(pool_size=4, connect_timeout=1, read_timeout=1,
                                            mode='httpx', trust_env=False)
        self.addCleanup(self.transport.close)
        self.stop = threading.Event()

    def close_backend(self):
        for _ in range(self.transport.CONNECTION_FAILURE_THRESHOLD):
            turn = self.transport._await_backend('httpx', self.stop, wait=False)
            self.transport._backend_result(turn, False)

    def test_old_success_cannot_clear_new_cooldown_before_probe_exists(self):
        old = self.transport._await_backend('httpx', self.stop, wait=False)
        self.close_backend()
        before = self.transport.snapshot()
        self.transport._backend_reachable(old)
        after = self.transport.snapshot()
        self.assertEqual(after['cooling_backends'], before['cooling_backends'])
        self.assertEqual(after['preferred_backend'], before['preferred_backend'])
        self.assertEqual(after['connection_failure_streaks'], before['connection_failure_streaks'])
        self.assertIsNone(after['last_replay_answer_age_seconds'])
        self.assertEqual(self.transport.dispatch_slots(10), 0)

    def test_old_cancel_cannot_release_replacement_probe_same_generation(self):
        self.close_backend()
        self.clock[0] += self.transport.BACKEND_RECOVERY_SECONDS
        old = self.transport._await_backend('httpx', self.stop, wait=False)
        self.transport._backend_result(old, None)
        replacement = self.transport._await_backend('httpx', self.stop, wait=False)
        self.assertNotEqual(old.lease_serial, replacement.lease_serial)
        self.assertEqual(old.generation, replacement.generation)
        self.transport._backend_result(old, None)
        self.transport._backend_result(old, True, replied=True)
        self.transport._backend_result(old, False)
        self.assertEqual(self.transport.snapshot()['recovery_probes'], 1)
        self.assertIsNone(self.transport._await_backend('httpx', self.stop, wait=False))
        self.transport._backend_reachable(replacement)
        self.assertEqual(self.transport.dispatch_slots(10), 10)


class SharedRouteTests(unittest.TestCase):
    def setUp(self):
        recovery.reset_replay_routes_for_tests()
        self.addCleanup(recovery.reset_replay_routes_for_tests)
        self.clock = [100.0]
        self.patcher = patch('archive_scout.network.replay_recovery.time.monotonic',
                             side_effect=lambda: self.clock[0])
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        self.route = recovery.shared_replay_route('https://fixture.test/web/one')
        self.route.configure(3)

    def refuse_turn(self):
        permit = self.route.reserve(1, 10)[0]
        self.assertTrue(self.route.started(permit))
        self.route.refused(permit)
        self.route.release(permit)

    def close_route(self):
        for _ in range(6):
            self.refuse_turn()
            self.clock[0] += 2.1
        self.assertEqual(self.route.ceiling(10), 0)

    def test_shared_endpoint_uses_atomic_credits_across_owners(self):
        same = recovery.shared_replay_route('https://fixture.test/web/another-original-host')
        self.assertIs(same, self.route)
        barrier = threading.Barrier(16)
        def reserve(_):
            barrier.wait(3)
            return same.reserve(1, 4)
        with ThreadPoolExecutor(max_workers=16) as pool:
            grants = [p for result in pool.map(reserve, range(16)) for p in result]
        self.assertEqual(len(grants), 4)
        for permit in grants:
            self.route.release(permit)
            self.route.release(permit)
        self.assertEqual(self.route.snapshot()['route_active_credits'], 0)
        self.assertEqual(self.route.snapshot()['route_released_credits'], 4)

    def test_sustained_mixed_answers_keep_capacity_and_do_not_rotate_stacks(self):
        for number in range(60):
            permit = self.route.reserve(1, 10)[0]
            self.route.started(permit)
            if number % 3:
                self.route.refused(permit)
            else:
                self.route.header(permit, 200)
            self.route.release(permit)
            self.clock[0] += 2
            self.assertEqual(self.route.ceiling(10), 10)
        self.assertEqual(self.route.snapshot()['replay_recovery_incidents'], 0)

    def test_full_outage_probe_is_exclusive_and_needs_new_qualifying_replies(self):
        old = self.route.reserve(1, 10)[0]
        self.close_route()
        self.clock[0] += 4
        # A still-live older worker is not replaced by a lease timeout.
        self.assertEqual(self.route.reserve(1, 10), [])
        self.route.header(old, 200)
        self.assertEqual(self.route.snapshot()['replay_confirmations_remaining'], 2)
        self.route.release(old)
        probe = self.route.reserve(10, 10)
        self.assertEqual(len(probe), 1)
        self.assertEqual(self.route.reserve(1, 10), [])
        self.route.started(probe[0])
        self.route.header(probe[0], 200)
        self.assertEqual(self.route.reserve(1, 10), [])
        self.route.release(probe[0])
        self.assertEqual(self.route.ceiling(10), 1)
        next_probe = self.route.reserve(1, 10)[0]
        self.route.header(probe[0], 200)  # Duplicate completed observation.
        self.assertEqual(self.route.snapshot()['replay_confirmations_remaining'], 1)
        self.route.started(next_probe)
        self.route.header(next_probe, 404)
        self.route.release(next_probe)
        self.assertEqual(self.route.ceiling(10), 10)

    def test_redirect_and_controls_do_not_certify_recovery(self):
        self.close_route()
        self.clock[0] += 4
        for status in (302, 429, 503):
            probe = self.route.reserve(1, 10)[0]
            self.route.started(probe)
            self.route.header(probe, status)
            self.route.release(probe)
            self.assertEqual(self.route.snapshot()['replay_confirmations_remaining'], 2)
            self.assertEqual(self.route.ceiling(10), 0)
            self.clock[0] += 61

    def test_empty_epochs_do_not_recover_or_multiply_cuts(self):
        self.close_route()
        self.clock[0] += 3600
        self.assertEqual(self.route.ceiling(10), 1)
        self.assertEqual(self.route.snapshot()['replay_recovery_incidents'], 1)
        self.assertEqual(self.route.snapshot()['replay_confirmations_remaining'], 2)

    def test_late_control_invalidates_newer_probe_without_releasing_its_credit(self):
        old = self.route.reserve(1, 10)[0]
        self.close_route()
        self.route.release(old)
        self.clock[0] += 4
        probe = self.route.reserve(1, 10)[0]
        self.route.started(probe)
        # A real late 429 remains authoritative despite its obsolete lease.
        self.route.control()
        self.assertFalse(self.route.valid(probe))
        self.route.header(old, 200)
        self.route.release(old)
        self.clock[0] += 4
        self.assertEqual(self.route.reserve(1, 10), [])
        self.route.release(probe)
        self.assertEqual(len(self.route.reserve(1, 10)), 1)

    def test_two_owner_ceilings_account_for_all_occupied_credits(self):
        first = self.route.reserve(10, 10)
        self.assertEqual(self.route.reserve(4, 4), [])
        for permit in first[:8]:
            self.route.release(permit)
        second = self.route.reserve(4, 4)
        self.assertEqual(len(second), 2)
        self.assertEqual(self.route.snapshot()['route_active_credits'], 4)
        self.assertEqual(len(self.route.reserve(10, 10)), 6)

    def test_registry_never_evicts_active_or_restricted_entries_or_grows_unbounded(self):
        with patch.object(recovery, '_MAX_ROUTES', 2):
            first = self.route.reserve(1, 10)[0]
            second = recovery.shared_replay_route('https://two.test/')
            second.control()
            overflow = recovery.shared_replay_route('https://three.test/')
            self.assertIs(overflow, recovery.shared_replay_route('https://four.test/'))
            self.assertIs(self.route, recovery.shared_replay_route('https://fixture.test/'))
            self.assertIs(second, recovery.shared_replay_route('https://two.test/'))
            self.assertEqual(len(recovery._routes), 2)
            self.route.release(first)


class PhysicalRouteTests(unittest.TestCase):
    def setUp(self):
        recovery.reset_replay_routes_for_tests()
        self.addCleanup(recovery.reset_replay_routes_for_tests)
        self.stop = threading.Event()

    def transport(self, *, trust_env=False):
        t = ResilientTransport(pool_size=4, connect_timeout=10, read_timeout=2,
                               mode='httpx', trust_env=trust_env)
        t.replay_route_recovery = True
        t.BACKEND_RECOVERY_SECONDS = 3
        self.addCleanup(t.close)
        t.backends['alternate'] = Mock()
        t.order.append('alternate')
        return t

    @staticmethod
    def refused(url, *_args, **_kwargs):
        _backend_attempted(url)
        raise ConnectionRefusedError(errno.ECONNREFUSED, 'fixture refuses setup')

    def call(self, transport, url, effect):
        active = ReplayTurn(20)
        token = replay_turn.set(active)
        try:
            with patch.object(transport.backends['httpx'], 'request', side_effect=effect):
                return transport.request(url, {}, 1024, self.stop)
        finally:
            replay_turn.reset(token)

    def test_real_refusal_is_one_call_and_does_not_cool_a_healthy_python_stack(self):
        t = self.transport()
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            url = f'http://127.0.0.1:{listener.getsockname()[1]}/'
        token = replay_turn.set(ReplayTurn(20))
        try:
            with self.assertRaises(TransportExhaustedError) as caught:
                t.request(url, {}, 1024, self.stop)
            self.assertTrue(caught.exception.proven_no_request_sent)
        finally:
            replay_turn.reset(token)
        t.backends['alternate'].request.assert_not_called()
        self.assertEqual(t.snapshot()['physical_request_calls'], 1)
        self.assertEqual(t.snapshot()['connection_failure_streaks'], {})

    def test_direct_correlated_curl_error_suppresses_fallback_without_refund(self):
        t = self.transport()
        url = 'http://fixture.test/one'
        with self.assertRaises(TransportExhaustedError):
            self.call(t, url, self.refused)
        def curl_failure(current, *_args, **_kwargs):
            _backend_attempted(current)
            raise CurlTransportError(7, 'Could not connect to server')
        with self.assertRaises(TransportExhaustedError) as caught:
            self.call(t, 'http://fixture.test/two', curl_failure)
        self.assertFalse(caught.exception.proven_no_request_sent)
        t.backends['alternate'].request.assert_not_called()
        self.assertEqual(t.snapshot()['proven_unsent_failures'], 1)

    def test_unknown_environment_route_keeps_ambiguous_fallback(self):
        t = self.transport(trust_env=True)
        url = 'http://fixture.test/one'
        with self.assertRaises(TransportExhaustedError):
            self.call(t, url, self.refused)
        def curl_failure(current, *_args, **_kwargs):
            _backend_attempted(current)
            raise CurlTransportError(7, 'Could not connect to server')
        t.backends['alternate'].request.return_value = TransportResponse(200, {}, url, b'ok', 'alternate', 0)
        self.assertEqual(self.call(t, url, curl_failure).backend, 'alternate')
        t.backends['alternate'].request.assert_called_once()

    def test_route_revoked_during_pacing_makes_zero_physical_calls(self):
        t = self.transport()
        route = recovery.shared_replay_route('http://fixture.test/')
        t.physical_pacer = Mock()
        t.physical_pacer.wait.side_effect = lambda _stop: route.control()
        with self.assertRaises(ReplayDispatchDeferred):
            self.call(t, 'http://fixture.test/', self.refused)
        self.assertEqual(t.snapshot()['physical_request_calls'], 0)
        self.assertEqual(route.snapshot()['route_active_credits'], 0)

    def test_redirect_rechecks_epoch_and_preserves_prior_send_evidence(self):
        t = self.transport()
        url = 'http://fixture.test/'
        route = recovery.shared_replay_route(url)
        def redirected(current, *_args, **_kwargs):
            _backend_attempted(current)
            _backend_received_headers(302)
            route.control()
            _pace_redirect_hop(self.stop)
            _backend_attempted(current + 'second')
            self.fail('obsolete route sent a redirect hop')
        with self.assertRaises(ReplayTurnInterrupted):
            self.call(t, url, redirected)
        self.assertEqual(t.snapshot()['physical_request_calls'], 1)
        self.assertEqual(t.snapshot()['response_headers_received'], {'302': 1})
        self.assertEqual(route.snapshot()['route_active_credits'], 0)


if __name__ == '__main__':
    unittest.main()
