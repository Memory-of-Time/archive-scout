from __future__ import annotations

import base64
import hashlib
import json
import sqlite3
import tempfile
import threading
import time
import unittest
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from archive_scout.cdx.client import HttpClient, RateLimitDeferred, TransientRequestError
from archive_scout.cdx.parameters import cdx_query_signature
from archive_scout.config import NetworkConfig, ProjectConfig
from archive_scout.database.connection import open_database
from archive_scout.database.repositories import get_or_create_target, record_error, upsert_capture
from archive_scout.downloads import downloader
from archive_scout.downloads.diagnostics import AcquisitionDiagnostics
from archive_scout.downloads.session import AcquisitionExecutor, begin_session, end_session
from archive_scout.downloads.rate_limit import FixedRateLimiter, HostPermit, SharedFixedRateLimiter, SharedHostGate, reset_shared_traffic_state_for_tests
from archive_scout.downloads.schedule import RetryBacklogSampler, record_failure
from archive_scout.error_runs import ErrorRun
from archive_scout.events import Stopped
from archive_scout.network.replay_turn import ReplayTurn, replay_turn
from archive_scout.network.replay_recovery import shared_replay_route
from archive_scout.constants import REPLAY_URL


BODY = b'<html><body>Evidence retained before a requested stop.</body></html>'
STAMP = '20010101000000'


class FollowupOwnerTests(unittest.TestCase):
    def setUp(self):
        reset_shared_traffic_state_for_tests()
        self.addCleanup(reset_shared_traffic_state_for_tests)
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.db = self.enterContext(closing(open_database(self.root)))
        self.config = ProjectConfig(self.root, ['example.test/*'], [],
            from_date='2001', to_date='2001', cdx_collapses=[], workers=4, download_delay=0,
            network=NetworkConfig(backend='httpx', trust_environment=False,
                                  retry_base_seconds=60, retry_max_seconds=60)).normalized()
        self.stop = threading.Event()

    def captures(self, count=1):
        with self.db:
            target = get_or_create_target(self.db, self.config.targets[0])
            for index in range(count):
                upsert_capture(self.db, {'timestamp': STAMP, 'original': f'http://example.test/page{index}',
                    'mimetype': 'text/html', 'statuscode': '200', 'length': len(BODY),
                    'digest': base64.b32encode(hashlib.sha1(BODY).digest()).decode()},
                    target, cdx_query_signature(self.config))

    def server(self, *, status=200, retry_after=None, stop_at_body=False):
        stop = self.stop
        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'
            def do_GET(self):
                self.send_response(status)
                self.send_header('Content-Type', 'text/html')
                self.send_header('Content-Length', str(len(BODY)))
                if retry_after is not None:
                    self.send_header('Retry-After', retry_after)
                self.end_headers()
                if stop_at_body:
                    stop.set()
                self.wfile.write(BODY)
            def log_message(self, *_args):
                pass
        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.enterContext(patch.object(downloader, 'replay_url',
            return_value=f'http://127.0.0.1:{server.server_port}/page'))
        return server

    def run_download(self, **options):
        return downloader.download_archive(self.config, self.db, 0, self.stop, None,
            acquire_only=True, allow_partial_inventory=True, **options)

    def health(self, run):
        return json.loads((run.directory/'text-acquisition'/'latest.json').read_text())

    def test_stop_drains_all_validated_worker_results_and_receipts(self):
        self.captures(4)
        self.server()
        original = downloader.fetch_retain_streamed
        barrier = threading.Barrier(4, timeout=10)
        def finish_together(*args, **kwargs):
            result = original(*args, **kwargs)
            barrier.wait()
            self.stop.set()
            return result
        self.enterContext(patch.object(downloader, 'fetch_retain_streamed', finish_together))
        with ErrorRun(self.config, 'download', 'download') as run, self.assertRaises(Stopped):
            self.run_download()
        states = [tuple(row) for row in self.db.execute('SELECT state,download_attempts FROM captures')]
        self.assertEqual(states, [('downloaded_unscanned', 1)]*4)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM capture_payload_evidence').fetchone()[0], 4)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM errors').fetchone()[0], 0)
        self.assertFalse(list((self.root/'captures').rglob('*.validated.json')))
        health = self.health(run)
        self.assertEqual(health['new_saves'], 4)
        self.assertEqual(health['saved_captures_by_backend'], {'httpx': 4})
        self.assertEqual(health['acquisition']['logical_attempts_outstanding'], 0)
        self.assertEqual(health['acquisition']['batch_phase'], 'stopped')
        self.assertTrue(health['acquisition_run_finished'])
        self.assertEqual(shared_replay_route(REPLAY_URL).snapshot()['route_active_credits'], 0)

    def test_stop_drains_cancelled_queued_jobs_without_spending_attempts(self):
        self.captures(4)
        original_init = AcquisitionExecutor.__init__
        original_admitted = AcquisitionDiagnostics.admitted
        admitted = []
        def one_worker(executor, *args, **kwargs):
            kwargs['max_workers'] = 1
            original_init(executor, *args, **kwargs)
        def admitted_all(diagnostics, row):
            original_admitted(diagnostics, row)
            admitted.append(row['id'])
            if len(admitted) == 4:
                self.stop.set()
        def wait_for_stop(_limiter, stop):
            if not stop.wait(5):
                raise AssertionError('owner did not submit the four bounded claims')
            raise Stopped
        self.enterContext(patch.object(AcquisitionExecutor, '__init__', one_worker))
        self.enterContext(patch.object(AcquisitionDiagnostics, 'admitted', admitted_all))
        self.enterContext(patch.object(SharedFixedRateLimiter, 'wait', wait_for_stop))
        with ErrorRun(self.config, 'download', 'download') as run, self.assertRaises(Stopped):
            self.run_download()
        self.assertEqual([tuple(row) for row in self.db.execute('SELECT state,download_attempts FROM captures')],
                         [('pending', 0)]*4)
        acquisition = self.health(run)['acquisition']
        self.assertEqual(acquisition['cancelled_before_request'], 4)
        self.assertEqual(acquisition['logical_attempts_outstanding'], 0)
        self.assertEqual(shared_replay_route(REPLAY_URL).snapshot()['route_active_credits'], 0)

    def test_stop_at_pacing_refunds_unsent_claim_and_keeps_old_error_eligibility(self):
        self.captures()
        with self.db:
            self.db.execute("UPDATE captures SET state='error',download_attempts=5")
            record_error(self.db, 'download', 'connection', 'older failure', capture_id=1, retryable=True)
            record_failure(self.db, 1, 'connection', None, True, 60, 60)
        schedule_before = tuple(self.db.execute('SELECT * FROM text_retry_schedule').fetchone())
        def stop_before_send(_limiter, _event):
            self.stop.set()
            raise Stopped
        self.enterContext(patch.object(SharedFixedRateLimiter, 'wait', stop_before_send))
        with ErrorRun(self.config, 'download', 'download') as run, self.assertRaises(Stopped):
            self.run_download(states=('error',), capture_ids=[1])
        self.assertEqual(tuple(self.db.execute('SELECT state,download_attempts FROM captures').fetchone()), ('error', 5))
        self.assertEqual(tuple(self.db.execute('SELECT * FROM text_retry_schedule').fetchone()), schedule_before)
        acquisition = self.health(run)['acquisition']
        self.assertEqual(acquisition['cancelled_before_request'], 1)
        self.assertEqual(acquisition['cancelled_after_request'], 0)
        self.assertEqual(acquisition['logical_attempts_outstanding'], 0)

    def test_executor_rejection_restores_unsubmitted_rows_and_drains_accepted_result(self):
        self.captures(4)
        self.server()
        original_submit = AcquisitionExecutor.submit
        calls = []
        def reject_second(executor, fn, *args, **kwargs):
            calls.append(1)
            if len(calls) == 2:
                raise RuntimeError('fixture executor rejected submission')
            future = original_submit(executor, fn, *args, **kwargs)
            # The first worker has published valid bytes before the scheduler
            # fails. Its owner receipt still has to be committed during drain.
            future.result(timeout=10)
            return future
        self.enterContext(patch.object(AcquisitionExecutor, 'submit', reject_second))
        with ErrorRun(self.config, 'download', 'download') as run, self.assertRaisesRegex(RuntimeError, 'rejected submission'):
            self.run_download()
        states = [tuple(row) for row in self.db.execute('SELECT state,download_attempts FROM captures ORDER BY id')]
        self.assertEqual(states, [('downloaded_unscanned', 1)] + [('pending', 0)]*3)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM capture_payload_evidence').fetchone()[0], 1)
        acquisition = self.health(run)['acquisition']
        self.assertEqual(acquisition['logical_attempts_outstanding'], 0)
        self.assertEqual(acquisition['batch_phase'], 'failed')
        self.assertEqual(shared_replay_route(REPLAY_URL).snapshot()['route_active_credits'], 0)

    def test_owner_exception_drains_borrowed_executor_credits_and_resume_adopts_receipts(self):
        self.captures(4)
        self.server()
        original = downloader.fetch_retain_streamed
        barrier = threading.Barrier(4, timeout=10)
        def finish_together(*args, **kwargs):
            result = original(*args, **kwargs)
            barrier.wait()
            return result
        def failing_callback(event):
            if event.stage == 'download':
                raise RuntimeError('fixture owner callback failed')
        token = begin_session()
        try:
            with patch.object(downloader, 'fetch_retain_streamed', finish_together), \
                    self.assertRaisesRegex(RuntimeError, 'owner callback failed'):
                downloader.download_archive(self.config, self.db, 0, self.stop, failing_callback,
                    acquire_only=True, allow_partial_inventory=True)
            self.assertEqual(shared_replay_route(REPLAY_URL).snapshot()['route_active_credits'], 0)
            # The failed owner may leave proven receipts pending reconciliation,
            # but no alive worker or route credit may block the next operation.
            self.db.close()
            self.db = self.enterContext(closing(open_database(self.root)))
            from archive_scout.scanning.pending import adopt_orphaned_bodies
            self.assertEqual(adopt_orphaned_bodies(self.db, self.config, self.stop), 3)
            with patch.object(downloader, 'fetch_retain_streamed',
                              side_effect=AssertionError('validated receipts must avoid another network request')):
                self.run_download()
            self.assertEqual(self.db.execute("SELECT COUNT(*) FROM captures WHERE state='downloaded_unscanned'").fetchone()[0], 4)
            self.assertEqual(self.db.execute('SELECT COUNT(*) FROM capture_payload_evidence').fetchone()[0], 4)
        finally:
            end_session(token)

    def test_stop_after_server_headers_keeps_attempt_debit_and_discards_partial(self):
        self.captures()
        self.server(stop_at_body=True)
        with ErrorRun(self.config, 'download', 'download') as run, self.assertRaises(Stopped):
            self.run_download()
        self.assertEqual(tuple(self.db.execute('SELECT state,download_attempts FROM captures').fetchone()), ('pending', 1))
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM capture_payload_evidence').fetchone()[0], 0)
        self.assertFalse(list((self.root/'captures').rglob('*.transfer')))
        acquisition = self.health(run)['acquisition']
        self.assertEqual(acquisition['cancelled_after_request'], 1)
        self.assertEqual(acquisition['logical_attempts_outstanding'], 0)

    def test_selected_retry_only_batch_still_drains(self):
        self.captures(3)
        self.server()
        with self.db:
            self.db.execute("UPDATE captures SET state='error'")
            for capture_id in range(1, 4):
                record_error(self.db, 'download', 'connection', 'older failure', capture_id=capture_id, retryable=True)
                record_failure(self.db, capture_id, 'connection', None, True, 1, 1)
        self.run_download(states=('error',), capture_ids=[1, 2, 3])
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM captures WHERE state='downloaded_unscanned'").fetchone()[0], 3)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM text_retry_schedule').fetchone()[0], 0)

    def test_control_headers_close_gate_before_return_and_apply_one_embargo(self):
        server = self.server(status=503, retry_after='7')
        gate = SharedHostGate()
        client = HttpClient(FixedRateLimiter(0), 1, 5, 'fixture', self.stop,
            network_backend='httpx', trust_environment=False, host_gate=gate)
        self.addCleanup(client.close)
        observed = []
        original = client._received_control_headers
        def observe(*args, **kwargs):
            original(*args, **kwargs)
            observed.append(gate.remaining())
        self.enterContext(patch.object(client, '_received_control_headers', observe))
        token = replay_turn.set(ReplayTurn(5))
        try:
            with self.assertRaises(RateLimitDeferred):
                client.download_to_path(f'http://127.0.0.1:{server.server_port}/page', self.root/'control', 1024)
        finally:
            replay_turn.reset(token)
        self.assertEqual(len(observed), 1)
        self.assertGreater(observed[0], 6)
        self.assertEqual(gate.generation, 1)
        self.assertEqual(gate.dispatch_slots(4), 0)

    def test_transport_failure_threshold_matches_configured_value(self):
        client = HttpClient(FixedRateLimiter(0), 1, 5, 'fixture', self.stop,
            network_backend='httpx', trust_environment=False, connection_failure_threshold=7)
        self.addCleanup(client.close)
        self.assertEqual(client.transport.CONNECTION_FAILURE_THRESHOLD, 7)

    def test_legacy_gate_with_real_backend_ages_control_receipt_for_get_and_download(self):
        class LegacyGate:
            # Supported pre-existing injected-gate interface has no remaining().
            def __init__(self):
                self.pauses = []
            def acquire_request(self, stop_event):
                if stop_event.is_set():
                    raise Stopped
                return HostPermit(0, False)
            def permit_is_current(self, permit):
                return True
            def finish_request(self, permit, recovered):
                pass
            def pause_for_rate_limit(self, retry_after=None, reason='HTTP 429'):
                self.pauses.append((retry_after, reason))
                return 3.0

        server = self.server(status=429, retry_after='3')
        for method in ('get', 'download_to_path'):
            with self.subTest(method=method):
                gate = LegacyGate()
                client = HttpClient(FixedRateLimiter(0), 1, 5, 'fixture', self.stop,
                    network_backend='httpx', trust_environment=False, host_gate=gate,
                    rate_limit_attempts=1)
                clock = [100.0]
                original = client._received_control_headers
                def delayed_return(*args, **kwargs):
                    original(*args, **kwargs)
                    clock[0] += 1.25
                try:
                    with patch('archive_scout.cdx.client.time.monotonic', side_effect=lambda: clock[0]), \
                            patch.object(client, '_received_control_headers', delayed_return):
                        token = replay_turn.set(ReplayTurn(5))
                        try:
                            with self.assertRaises(RateLimitDeferred) as caught:
                                url = f'http://127.0.0.1:{server.server_port}/control'
                                if method == 'get':
                                    client.get(url, 1024)
                                else:
                                    client.download_to_path(url, self.root/'control', 1024)
                        finally:
                            replay_turn.reset(token)
                    self.assertEqual(gate.pauses, [(3.0, 'HTTP 429')])
                    self.assertEqual(caught.exception.waited, 1.75)
                    self.assertIsNone(caught.exception.not_before_epoch)
                    self.assertEqual(client.transport.snapshot()['physical_request_calls'], 1)
                finally:
                    client.close()

    def test_early_control_deadline_is_not_restarted_after_a_late_return(self):
        clock = [100.0]
        with patch('archive_scout.cdx.client.time.monotonic', side_effect=lambda: clock[0]), \
                patch('archive_scout.cdx.client.time.time', side_effect=lambda: 1000+clock[0]):
            gate = SharedHostGate()
            client = HttpClient(FixedRateLimiter(0), 1, 5, 'fixture', self.stop,
                network_backend='httpx', trust_environment=False, host_gate=gate)
            self.addCleanup(client.close)
            def delayed_control(*args, **kwargs):
                kwargs['response_headers_callback'](503, {'retry-after': '600'})
                kwargs['response_callback'](503)
                clock[0] += 150
                return SimpleNamespace(status=503, headers={'retry-after':'600'}, backend='httpx', elapsed=150)
            self.enterContext(patch.object(client.transport, 'download', delayed_control))
            token = replay_turn.set(ReplayTurn(5))
            try:
                with self.assertRaises(RateLimitDeferred) as caught:
                    client.download_to_path('https://web.archive.org/web/20010101000000id_/http://example.test/',
                                            self.root/'control', 1024)
            finally:
                replay_turn.reset(token)
            self.assertEqual(gate.remaining(), 450)
            self.assertEqual(caught.exception.waited, 450)
            self.assertEqual(caught.exception.not_before_epoch, 1700)
            self.assertEqual(gate.generation, 1)

    def test_expired_early_control_keeps_probe_requirement_without_a_new_pause(self):
        clock = [100.0]
        with patch('archive_scout.cdx.client.time.monotonic', side_effect=lambda: clock[0]):
            gate = SharedHostGate()
            client = HttpClient(FixedRateLimiter(0), 1, 5, 'fixture', self.stop,
                network_backend='httpx', trust_environment=False, host_gate=gate)
            self.addCleanup(client.close)
            def delayed_control(*args, **kwargs):
                kwargs['response_headers_callback'](503, {'retry-after': '60'})
                kwargs['response_callback'](503)
                clock[0] += 150
                return SimpleNamespace(status=503, headers={'retry-after':'60'}, backend='httpx', elapsed=150)
            self.enterContext(patch.object(client.transport, 'download', delayed_control))
            token = replay_turn.set(ReplayTurn(5))
            try:
                with self.assertRaises(TransientRequestError):
                    client.download_to_path('https://web.archive.org/web/20010101000000id_/http://example.test/',
                                            self.root/'control', 1024)
            finally:
                replay_turn.reset(token)
            self.assertEqual(gate.remaining(), 0)
            self.assertTrue(gate.probe_required)
            self.assertEqual(gate.generation, 1)


class RetryBacklogHealthTests(unittest.TestCase):
    def setUp(self):
        self.db = self.enterContext(closing(sqlite3.connect(':memory:')))
        self.db.execute('CREATE TABLE text_retry_schedule(capture_id INTEGER PRIMARY KEY,next_eligible_at REAL)')
        self.db.execute('CREATE INDEX text_retry_due_idx ON text_retry_schedule(next_eligible_at,capture_id)')
        self.now = time.time()

    def test_large_due_queue_is_an_explicit_bounded_lower_bound(self):
        self.db.executemany('INSERT INTO text_retry_schedule VALUES(?,?)',
            ((i, self.now-100+i) for i in range(100)))
        sampler = RetryBacklogSampler(self.db, limit=8)
        value = sampler.snapshot()
        self.assertEqual(value['scheduled_entries_count'], 8)
        self.assertFalse(value['scheduled_entries_count_exact'])
        self.assertEqual(value['due_entries_count'], 8)
        self.assertFalse(value['due_entries_count_exact'])
        self.assertGreaterEqual(value['oldest_due_age_seconds'], 100)
        self.assertEqual(value['scope'], 'project_schedules_including_in_flight')
        queries = []
        self.db.set_trace_callback(queries.append)
        sampler.snapshot()
        self.assertEqual(queries, [])

    def test_future_deadline_proves_exact_due_count_without_total_scan(self):
        self.db.executemany('INSERT INTO text_retry_schedule VALUES(?,?)',
            ((i, self.now-10 if i < 3 else self.now+100) for i in range(100)))
        value = RetryBacklogSampler(self.db, limit=8).snapshot()
        self.assertFalse(value['scheduled_entries_count_exact'])
        self.assertEqual(value['due_entries_count'], 3)
        self.assertTrue(value['due_entries_count_exact'])
        plan = ' '.join(str(row) for row in self.db.execute('EXPLAIN QUERY PLAN SELECT next_eligible_at '
            'FROM text_retry_schedule INDEXED BY text_retry_due_idx ORDER BY next_eligible_at,capture_id LIMIT 9'))
        self.assertIn('COVERING INDEX text_retry_due_idx', plan)

    def test_empty_schedule_reports_exact_zero_without_fake_age(self):
        value = RetryBacklogSampler(self.db).snapshot()
        self.assertEqual(value['scheduled_entries_count'], 0)
        self.assertTrue(value['scheduled_entries_count_exact'])
        self.assertTrue(value['due_entries_count_exact'])
        self.assertIsNone(value['oldest_due_age_seconds'])


if __name__ == '__main__':
    unittest.main()
