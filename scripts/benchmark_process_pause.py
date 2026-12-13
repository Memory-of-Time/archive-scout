#!/usr/bin/env python3
"""Suspend an owned acquisition child for 150 seconds against a local server.

No Wayback requests are made. The parent server remains running while SIGSTOP
suspends every child thread. The first response is truncated during suspension;
the next request supplies the original, independently hashed complete body.
This exercises the real downloader, default replay budget and pause threshold.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import platform
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch


SOURCE_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SOURCE_ROOT))
BODY = (b'<html><body><h1>Original capture</h1><p>Process pause evidence.</p>'
        + b'Complete original archived text. ' * 1600 + b'</body></html>')
STAMP = '20010101000000'


def write_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + '\n', encoding='utf-8')


def child(project, url, header_marker):
    from archive_scout.cdx.parameters import cdx_query_signature
    from archive_scout.config import NetworkConfig, ProjectConfig
    from archive_scout.database.connection import open_database
    from archive_scout.database.repositories import get_or_create_target, upsert_capture
    from archive_scout.downloads.downloader import download_archive
    from archive_scout.error_runs import ErrorRun
    from archive_scout.network import transports

    project = Path(project)
    if (project / 'archive_scout.sqlite3').exists():
        raise RuntimeError('The pause fixture requires a fresh project directory.')
    config = ProjectConfig(project, ['fixture.test/*'], [], from_date='2001', to_date='2001',
        cdx_collapses=[], workers=1, download_delay=.125,
        network=NetworkConfig(backend='httpx', trust_environment=False,
                              retry_base_seconds=3, retry_max_seconds=3)).normalized()
    database = open_database(project)
    stop = threading.Event()
    timer = threading.Timer(240, stop.set)
    timer.daemon = True
    try:
        with database:
            target = get_or_create_target(database, config.targets[0])
            upsert_capture(database, {'timestamp': STAMP, 'original': 'http://fixture.test/page',
                'mimetype': 'text/html', 'statuscode': '200',
                'digest': base64.b32encode(hashlib.sha1(BODY).digest()).decode(), 'length': len(BODY)},
                target, cdx_query_signature(config))
        original_headers = transports._backend_received_headers
        def observed_headers(status):
            original_headers(status)
            if status == 200 and not Path(header_marker).exists():
                write_json(header_marker, {'status': status, 'pid': os.getpid(),
                                           'observed_monotonic': time.monotonic()})
        timer.start()
        with ErrorRun(config, 'download', 'download') as run, \
                patch('archive_scout.downloads.downloader.replay_url', return_value=url), \
                patch.object(transports, '_backend_received_headers', observed_headers):
            download_archive(config, database, 0, stop, lambda *_args: None,
                             acquire_only=True, allow_partial_inventory=True)
        row = database.execute('SELECT id,state,download_attempts FROM captures').fetchone()
        payloads = [dict(record) for record in database.execute('SELECT * FROM capture_payload_evidence')]
        files = list((project / 'captures').rglob('*.txt'))
        hashes = [hashlib.sha256(path.read_bytes()).hexdigest() for path in files]
        timeline = [json.loads(line) for line in (run.directory / 'timeline.jsonl').read_text().splitlines()]
        failures = [json.loads(line) for line in (run.directory / 'failures.jsonl').read_text().splitlines()]
        health = json.loads((run.directory / 'text-acquisition' / 'latest.json').read_text())
        result = {
            'capture': dict(row), 'payload_evidence_rows': len(payloads),
            'payload_evidence_hashes': [record['content_hash'] for record in payloads],
            'published_text_files': len(files), 'published_sha256': hashes,
            'error_rows': database.execute('SELECT COUNT(*) FROM errors').fetchone()[0],
            'retry_schedule_rows': database.execute('SELECT COUNT(*) FROM text_retry_schedule').fetchone()[0],
            'process_pause_events': [record for record in timeline if record['event'] == 'process_pause'],
            'backend_failure_events': [record for record in failures if record['event'] == 'backend_failure'],
            'pause_outcomes': [record for record in failures if record.get('category') == 'interrupted_by_pause'],
            'health': health,
        }
        write_json(project / 'child-summary.json', result)
    finally:
        timer.cancel()
        database.close()


def run(output, suspend_seconds):
    if os.name != 'posix' or not hasattr(signal, 'SIGSTOP'):
        raise RuntimeError('This fixture requires POSIX process suspension; Windows is not tested.')
    if suspend_seconds < 55:
        raise ValueError('Use at least 55 seconds to exceed the unchanged 20-second replay budget plus 30-second gap threshold.')
    output = Path(output).resolve()
    work = Path(tempfile.mkdtemp(prefix='process-pause-', dir=output.parent))
    project = work / 'project'
    marker = work / 'headers-observed.json'
    send_partial = threading.Event()
    records = []
    records_lock = threading.Lock()
    expected_hash = hashlib.sha256(BODY).hexdigest()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            with records_lock:
                sequence = len(records) + 1
                record = {'sequence': sequence, 'path': self.path, 'received_monotonic': time.monotonic(),
                          'response_status': 200, 'announced_bytes': len(BODY), 'sent_bytes': 0}
                records.append(record)
            self.send_response(200)
            self.send_header('Content-Type', 'text/html')
            self.send_header('Content-Length', str(len(BODY)))
            self.end_headers()
            if sequence == 1:
                send_partial.wait(suspend_seconds + 30)
                payload = BODY[:len(BODY) // 2]
            else:
                payload = BODY
            try:
                self.wfile.write(payload)
                self.wfile.flush()
                record['sent_bytes'] = len(payload)
            except (BrokenPipeError, ConnectionResetError) as error:
                record['send_error'] = type(error).__name__
            record['response_finished_monotonic'] = time.monotonic()
            self.close_connection = True
            try:
                self.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    log = (work / 'child.log').open('w', encoding='utf-8')
    process = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), '--child',
        str(project), f'http://127.0.0.1:{server.server_port}/capture', str(marker)],
        cwd=SOURCE_ROOT, stdout=log, stderr=subprocess.STDOUT,
        env={**os.environ, 'PYTHONDONTWRITEBYTECODE': '1'})
    started = time.monotonic()
    suspended_at = resumed_at = None
    try:
        print(f'Waiting for child {process.pid} to observe the first HTTP 200 headers.', flush=True)
        deadline = time.monotonic() + 30
        while not marker.exists():
            if process.poll() is not None:
                raise RuntimeError(f'Acquisition child exited before the request: {work / "child.log"}')
            if time.monotonic() >= deadline:
                raise TimeoutError('Child did not observe the first response headers within 30 seconds.')
            time.sleep(.02)
        process.send_signal(signal.SIGSTOP)
        _, status = os.waitpid(process.pid, os.WUNTRACED)
        if not os.WIFSTOPPED(status):
            raise RuntimeError('Child did not enter a stopped state.')
        suspended_at = time.monotonic()
        send_partial.set()
        print(f'Child confirmed stopped; parent server is active. Suspending for {suspend_seconds:.1f} seconds.', flush=True)
        time.sleep(suspend_seconds)
        process.send_signal(signal.SIGCONT)
        resumed_at = time.monotonic()
        print('Child resumed; waiting for verified publication.', flush=True)
        returncode = process.wait(timeout=30)
        finished = time.monotonic()
        if returncode:
            raise RuntimeError(f'Acquisition child failed with status {returncode}: {work / "child.log"}')
        result = json.loads((project / 'child-summary.json').read_text())
        acquisition = result['health'].get('acquisition', {})
        transport = acquisition.get('transport', {})
        # The acquisition summary currently embeds transport state under its
        # own mapping; retain the whole evidence in either version.
        if not transport:
            transport = result['health'].get('transport', {})
        checks = {
            'one_observed_process_pause': len(result['process_pause_events']) == 1,
            'one_interrupted_outcome': len(result['pause_outcomes']) == 1,
            'actual_request_history_retained': len(records) == 2,
            'two_observed_http_200_headers': transport.get('response_headers_received', {}).get('200') == 2,
            'physical_request_calls_match_server': transport.get('physical_request_calls') == len(records),
            'one_hash_validated_publication': result['published_text_files'] == 1
                and result['published_sha256'] == [expected_hash]
                and result['payload_evidence_rows'] == 1
                and result['payload_evidence_hashes'] == [expected_hash],
            'capture_remains_unique': result['capture']['state'] == 'downloaded_unscanned'
                and result['capture']['download_attempts'] == 1,
            'no_spurious_failure_history': result['error_rows'] == 0 and result['retry_schedule_rows'] == 0,
            'raw_interrupted_failure_preserved': bool(result['backend_failure_events'])
                and all(record.get('process_pause') for record in result['backend_failure_events']),
            'no_spurious_replay_incident': transport.get('replay_recovery_incidents') == 0,
            'recovered_within_ten_seconds': finished - resumed_at < 10,
        }
        result.update({
            'scenario': 'real download_archive child suspended with SIGSTOP/SIGCONT; independent localhost parent server',
            'platform': platform.platform(), 'python': sys.version,
            'configured_suspension_seconds': suspend_seconds,
            'actual_suspension_seconds': resumed_at - suspended_at,
            'resume_to_completed_seconds': finished - resumed_at,
            'wall_seconds': finished - started,
            'server_requests': records, 'expected_sha256': expected_hash,
            'checks': checks, 'passed': all(checks.values()), 'evidence_directory': str(work),
            'limits': ['No external network traffic.', 'Linux/POSIX result; Windows suspension is unverified.',
                       'One capture and one interrupted request; not an endurance or throughput result.'],
        })
        write_json(output, result)
        print(json.dumps({'output': str(output), 'passed': result['passed'], 'checks': checks}, sort_keys=True), flush=True)
        return 0 if result['passed'] else 1
    finally:
        send_partial.set()
        if process.poll() is None:
            process.send_signal(signal.SIGCONT)
            process.kill()
            process.wait(timeout=10)
        log.close()
        server.shutdown()
        server.server_close()


def main():
    if len(sys.argv) > 1 and sys.argv[1] == '--child':
        child(*sys.argv[2:5])
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=Path('validation/process-pause-150s.json'))
    parser.add_argument('--suspend-seconds', type=float, default=150)
    arguments = parser.parse_args()
    arguments.output.resolve().parent.mkdir(parents=True, exist_ok=True)
    return run(arguments.output, arguments.suspend_seconds)


if __name__ == '__main__':
    raise SystemExit(main())
