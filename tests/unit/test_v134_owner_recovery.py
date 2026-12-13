from __future__ import annotations

import base64
import errno
import hashlib
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call, patch

import httpx

from archive_scout.cdx.parameters import cdx_query_signature
from archive_scout.config import NetworkConfig, ProjectConfig, load_project_config, save_project_config
from archive_scout.database.connection import open_database
from archive_scout.database.repositories import get_or_create_target, record_error, upsert_capture
from archive_scout.downloads import downloader, power
from archive_scout.downloads.diagnostics import AcquisitionDiagnostics
from archive_scout.downloads.rate_limit import reset_shared_traffic_state_for_tests
from archive_scout.downloads.schedule import record_failure
from archive_scout.error_runs import ErrorRun
from archive_scout.events import Stopped
from archive_scout.network.replay_turn import replay_turn
from archive_scout.network.transports import HttpxBackend


BODY = b'<html><body>Validated original snapshot retained after interruption.</body></html>'
STAMP = '20010101000000'


class PowerRequestTests(unittest.TestCase):
    def windows(self, function):
        self.enterContext(patch.object(power, 'sys', SimpleNamespace(platform='win32')))
        return self.enterContext(patch.object(power, '_execution_state_api', return_value=function))

    def test_disabled_request_never_calls_the_windows_api(self):
        api = self.windows(Mock())
        with power.SystemAwakeRequest():
            api.assert_not_called()

    def test_nested_requests_restore_previous_state_once_even_on_exception(self):
        function = Mock(return_value=power.ES_CONTINUOUS)
        self.windows(function)
        with self.assertRaisesRegex(RuntimeError, 'fixture'):
            with power.SystemAwakeRequest(True) as first:
                with power.SystemAwakeRequest(True) as second:
                    self.assertTrue(first.active and second.active)
                    self.assertEqual(function.call_count, 1)
                self.assertTrue(first.active)
                self.assertEqual(function.call_count, 1)
                raise RuntimeError('fixture')
        self.assertEqual(function.call_args_list,
            [call(power.ES_CONTINUOUS | power.ES_SYSTEM_REQUIRED), call(power.ES_CONTINUOUS)])
        self.assertFalse(first.active)

    def test_existing_display_request_is_preserved_during_and_after_acquisition(self):
        previous = power.ES_CONTINUOUS | 2
        function = Mock(return_value=previous)
        self.windows(function)
        with power.SystemAwakeRequest(True):
            self.assertEqual(function.call_args_list,
                [call(power.ES_CONTINUOUS | power.ES_SYSTEM_REQUIRED),
                 call(previous | power.ES_SYSTEM_REQUIRED)])
        self.assertEqual(function.call_args, call(previous))

    def test_failed_windows_request_does_not_block_acquisition(self):
        function = Mock(return_value=0)
        self.windows(function)
        with power.SystemAwakeRequest(True) as request:
            self.assertFalse(request.active)
            self.assertIn('unavailable', request.error)
        self.assertEqual(function.call_count, 1)

    def test_request_must_be_released_by_its_owning_thread(self):
        function = Mock(return_value=power.ES_CONTINUOUS)
        self.windows(function)
        request = power.SystemAwakeRequest(True).start()
        errors = []
        def wrong_thread():
            try:
                request.close()
            except RuntimeError as exc:
                errors.append(exc)
        worker = threading.Thread(target=wrong_thread)
        worker.start(); worker.join()
        self.assertEqual(len(errors), 1)
        self.assertTrue(request.active)
        request.close()
        self.assertEqual(function.call_count, 2)

    def test_config_roundtrip_and_legacy_opt_in_default(self):
        with tempfile.TemporaryDirectory() as folder:
            config = ProjectConfig(Path(folder), ['example.test/*'], [],
                network=NetworkConfig(keep_system_awake=True)).normalized()
            path = save_project_config(config)
            self.assertTrue(load_project_config(path).network.keep_system_awake)
            payload = json.loads(path.read_text())
            del payload['network']['keep_system_awake']
            path.write_text(json.dumps(payload))
            self.assertFalse(load_project_config(path).network.keep_system_awake)

    def test_outer_turn_proof_overrides_one_unsent_inner_backend_failure(self):
        with tempfile.TemporaryDirectory() as folder:
            config = ProjectConfig(Path(folder), ['example.test/*'], []).normalized()
            run = ErrorRun(config, 'download', 'download')
            first = OSError(errno.ECONNREFUSED, 'first setup refused')
            first.proven_no_request_sent = True
            aggregate = RuntimeError('later backend received response bytes')
            aggregate.proven_no_request_sent = False
            aggregate.__cause__ = first
            self.assertFalse(run.exception_details(aggregate)['proven_no_request_sent'])


class OwnerPauseRecoveryTests(unittest.TestCase):
    def setUp(self):
        reset_shared_traffic_state_for_tests()
        self.addCleanup(reset_shared_traffic_state_for_tests)
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.db = self.enterContext(closing(open_database(self.root)))
        self.config = ProjectConfig(self.root, ['example.test/*'], [],
            from_date='2001', to_date='2001', cdx_collapses=[], workers=1, download_delay=0,
            network=NetworkConfig(backend='httpx', trust_environment=False,
                                  retry_base_seconds=60, retry_max_seconds=60)).normalized()
        with self.db:
            tid = get_or_create_target(self.db, self.config.targets[0])
            upsert_capture(self.db, {'timestamp': STAMP, 'original': 'http://example.test/page',
                'mimetype': 'text/html', 'statuscode': '200',
                'digest': base64.b32encode(hashlib.sha1(BODY).digest()).decode(), 'length': len(BODY)},
                tid, cdx_query_signature(self.config))

    def server(self):
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header('Content-Type', 'text/html')
                self.send_header('Content-Length', str(len(BODY)))
                self.end_headers()
                self.wfile.write(BODY)
            def log_message(self, *_args):
                pass
        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server

    def pause_once(self):
        original = HttpxBackend.download
        turns = []
        def fetch(backend, *args, **kwargs):
            turn = replay_turn.get()
            turns.append(turn.turn_id)
            if len(turns) == 1:
                now = time.monotonic()
                turn.started_at, turn.deadline = now - turn.seconds - 80, now - 80
                monitor = turn.pause_monitor
                with monitor.lock:
                    monitor.last_observation = now - 90
                    monitor.last_wall = time.time() - 90
                # A worker wakes before the watchdog. The transport must keep
                # the actual failure and annotate its overlapping execution gap.
                raise httpx.ReadError('fixture socket closed after observation gap')
            return original(backend, *args, **kwargs)
        self.enterContext(patch.object(HttpxBackend, 'download', fetch))
        return turns

    def run_download(self, stop=None, callback=None, **kwargs):
        downloader.download_archive(self.config, self.db, 0, stop or threading.Event(), callback,
                                    acquire_only=True, allow_partial_inventory=True, **kwargs)

    def test_pause_refunds_admission_and_resumes_without_failure_or_hold(self):
        server = self.server()
        turns = self.pause_once()
        self.enterContext(patch.object(downloader, 'replay_url',
                                      return_value=f'http://127.0.0.1:{server.server_port}/page'))
        with ErrorRun(self.config, 'download', 'download') as run:
            self.run_download()
        self.assertEqual(tuple(self.db.execute('SELECT state,download_attempts FROM captures').fetchone()),
                         ('downloaded_unscanned', 1))
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM errors').fetchone()[0], 0)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM text_retry_schedule').fetchone()[0], 0)
        self.assertEqual(self.db.execute('SELECT content_hash FROM capture_payload_evidence').fetchone()[0],
                         hashlib.sha256(BODY).hexdigest())
        self.assertEqual(len(set(turns)), 2)
        failures = [json.loads(line) for line in (run.directory/'failures.jsonl').read_text().splitlines()]
        raw = next(row for row in failures if row['event'] == 'backend_failure')
        outcome = next(row for row in failures if row.get('category') == 'interrupted_by_pause')
        self.assertEqual(raw['turn_id'], outcome['turn_id'])
        self.assertEqual(raw['process_pause']['incident_id'], outcome['process_pause']['incident_id'])
        self.assertIn('ReadError', json.dumps(raw['exception_chain']))
        timeline = [json.loads(line) for line in (run.directory/'timeline.jsonl').read_text().splitlines()]
        self.assertEqual(sum(row['event'] == 'process_pause' for row in timeline), 1)
        health = json.loads((run.directory/'text-acquisition'/'latest.json').read_text())
        self.assertEqual(health['process_pause_count'], 1)
        self.assertEqual(health['failure_categories'], {})
        metrics = health['acquisition']
        self.assertEqual((metrics['logical_attempts_admitted'], metrics['logical_attempt_outcomes'],
                          metrics['logical_attempts_outstanding'], metrics['process_pause_interruptions']),
                         (2, 2, 0, 1))

    def test_stop_after_pause_keeps_original_state_and_releases_power_request(self):
        stop = threading.Event()
        self.pause_once()
        original = AcquisitionDiagnostics.interruption
        def interrupted(diagnostics, row, exc):
            original(diagnostics, row, exc)
            stop.set()
        self.enterContext(patch.object(AcquisitionDiagnostics, 'interruption', interrupted))
        self.config.network.keep_system_awake = True
        function = Mock(return_value=power.ES_CONTINUOUS)
        self.enterContext(patch.object(power, 'sys', SimpleNamespace(platform='win32')))
        self.enterContext(patch.object(power, '_execution_state_api', return_value=function))
        with self.assertRaises(Stopped):
            self.run_download(stop)
        self.assertEqual(tuple(self.db.execute('SELECT state,download_attempts FROM captures').fetchone()),
                         ('pending', 0))
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM errors').fetchone()[0], 0)
        self.assertEqual(function.call_args_list,
            [call(power.ES_CONTINUOUS | power.ES_SYSTEM_REQUIRED), call(power.ES_CONTINUOUS)])

    def test_real_refused_connect_refunds_attempt_but_keeps_retry_evidence(self):
        # Use a closed listener rather than an open, bound/non-listening
        # socket, whose connect behavior differs across operating systems.
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(('127.0.0.1', 0))
            sock.listen(1)
            port = sock.getsockname()[1]
        self.enterContext(patch.object(downloader, 'replay_url',
            return_value=f'http://127.0.0.1:{port}/page'))
        self.run_download()
        errors = [tuple(row) for row in self.db.execute('SELECT category,message FROM errors')]
        self.assertEqual(tuple(self.db.execute('SELECT state,download_attempts FROM captures').fetchone()),
                         ('error', 0), repr(errors))
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM errors WHERE resolved=0').fetchone()[0], 1)
        self.assertEqual(self.db.execute('SELECT failure_count FROM text_retry_schedule').fetchone()[0], 1)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM capture_payload_evidence').fetchone()[0], 0)

    def test_pause_preserves_preexisting_failure_and_retry_history(self):
        cid = self.db.execute('SELECT id FROM captures').fetchone()[0]
        with self.db:
            self.db.execute("UPDATE captures SET state='error',download_attempts=2")
            for _ in range(2):
                record_error(self.db, 'download', 'payload_digest_mismatch', 'earlier rejection',
                             capture_id=cid, retryable=True)
                record_failure(self.db, cid, 'payload_digest_mismatch', 200, True, 60, 60)
        before_error = [tuple(row) for row in self.db.execute('SELECT * FROM errors')]
        before_retry = [tuple(row) for row in self.db.execute('SELECT * FROM text_retry_schedule')]
        stop = threading.Event()
        self.pause_once()
        original = AcquisitionDiagnostics.interruption
        def interrupted(diagnostics, row, exc):
            original(diagnostics, row, exc)
            stop.set()
        self.enterContext(patch.object(AcquisitionDiagnostics, 'interruption', interrupted))
        with self.assertRaises(Stopped):
            self.run_download(stop, states=('error',), capture_ids=[cid])
        self.assertEqual(tuple(self.db.execute('SELECT state,download_attempts FROM captures').fetchone()),
                         ('error', 2))
        self.assertEqual([tuple(row) for row in self.db.execute('SELECT * FROM errors')], before_error)
        self.assertEqual([tuple(row) for row in self.db.execute('SELECT * FROM text_retry_schedule')], before_retry)

    def test_pause_accounting_still_works_with_optional_diagnostics_disabled(self):
        self.config.network.diagnostics = False
        server = self.server()
        self.pause_once()
        self.enterContext(patch.object(downloader, 'replay_url',
                                      return_value=f'http://127.0.0.1:{server.server_port}/page'))
        self.run_download()
        self.assertEqual(tuple(self.db.execute('SELECT state,download_attempts FROM captures').fetchone()),
                         ('downloaded_unscanned', 1))
        self.assertFalse((self.root/'diagnostics').exists())
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM errors').fetchone()[0], 0)

    def test_transport_cleanup_failure_still_closes_the_operational_heartbeat(self):
        server = self.server()
        self.config.network.diagnostics = False
        self.enterContext(patch.object(downloader, 'replay_url',
                                      return_value=f'http://127.0.0.1:{server.server_port}/page'))
        observations = []
        def diagnostics(*args, **kwargs):
            result = AcquisitionDiagnostics(*args, **kwargs)
            observations.append(result)
            return result
        self.enterContext(patch.object(downloader, 'AcquisitionDiagnostics', side_effect=diagnostics))
        original_close = downloader.HttpClient.close
        def failed_close(client):
            original_close(client)
            raise RuntimeError('fixture close failure')
        self.enterContext(patch.object(downloader.HttpClient, 'close', failed_close))
        with self.assertRaisesRegex(RuntimeError, 'fixture close failure'):
            self.run_download()
        self.assertEqual(self.db.execute('SELECT state FROM captures').fetchone()[0], 'downloaded_unscanned')
        self.assertEqual(len(observations), 1)
        self.assertIsNone(observations[0].watchdog.thread)
        self.assertFalse(observations[0].pause_monitor.active)


class PowerSettingUITests(unittest.TestCase):
    def test_power_setting_load_edit_save_without_changing_worker_policy(self):
        # Tk object finalizers must stay on their creating thread. Keep this
        # regression isolated from the suite's later worker-pool tests.
        if os.environ.get('SCOUT_V134_POWER_UI_CHILD') != '1':
            name = ('tests.' + __name__ if __name__.startswith('unit.') else __name__)
            result = subprocess.run([sys.executable, '-m', 'unittest', name+'.PowerSettingUITests', '-q'],
                env=dict(os.environ, SCOUT_V134_POWER_UI_CHILD='1'), text=True, capture_output=True, timeout=60)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            if 'skipped=1' in result.stderr:
                self.skipTest('Tk display unavailable')
            return
        import tkinter as tk
        from archive_scout.ui.main_window import ArchiveScoutApp
        with tempfile.TemporaryDirectory() as folder, \
                patch('archive_scout.ui.main_window.app_support_dir', return_value=Path(folder)), \
                patch.object(ArchiveScoutApp, 'show_welcome'):
            try:
                app = ArchiveScoutApp()
            except tk.TclError as exc:
                if 'display' in str(exc).casefold():
                    self.skipTest(str(exc))
                raise
            try:
                app.withdraw()
                config = ProjectConfig(Path(folder), ['example.test/*'], [],
                    workers=10, download_delay=.125, network=NetworkConfig(keep_system_awake=True)).normalized()
                app.apply_config(config)
                self.assertTrue(app.keep_system_awake_var.get())
                saved = app.build_config(require_keywords=False)
                self.assertTrue(saved.network.keep_system_awake)
                app.keep_system_awake_var.set(False)
                saved = app.build_config(require_keywords=False)
                self.assertFalse(saved.network.keep_system_awake)
                self.assertEqual((saved.workers, saved.download_delay), (10, .125))
            finally:
                # Use the same shutdown path as the window close action. Calling
                # root.after_cancel for child-owned callbacks deletes their Tcl
                # commands without removing them from the child's registry.
                app.on_close()


if __name__ == '__main__':
    unittest.main()
