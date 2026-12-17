"""Bounded failure evidence and in-memory request timing; never completion proof."""
from __future__ import annotations

import hashlib
import json
import os
import re
import threading
import time
import sys
import marshal
import importlib
from collections import Counter, deque
from functools import lru_cache
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode
from uuid import uuid4

from ..constants import VERSION
from ..events import ProgressEvent
from ..network.transports import exception_chain, transport_failure_phase
from ..error_runs import active_error_run, endpoint_details, safe_url
from ..utils import utc_now


@lru_cache(maxsize=1)
def build_fingerprint():
    root = Path(__file__).resolve().parents[1]
    digest = hashlib.sha256()
    found = False
    for name in ('downloads/downloader.py', 'downloads/diagnostics.py', 'downloads/watchdog.py', 'downloads/schedule.py',
                 'downloads/validation.py', 'downloads/outcomes.py', 'downloads/redirects.py',
                 'downloads/rate_limit.py', 'downloads/cooldown.py', 'scanning/rescanner.py',
                 'network/transports.py', 'network/replay_turn.py',
                 'network/observations.py', 'network/replay_recovery.py',
                 'cdx/client.py', 'database/dashboard.py', 'database/schema.py', 'ui/dashboard.py',
                 'cdx/indexer.py', 'cdx/status.py', 'cdx/media_discovery.py', 'cdx/media_formats.py',
                 'media/indexer.py', 'media/downloader.py', 'media/recovery.py', 'media/embedded_pages.py', 'scanning/pending.py', 'scanning/capacity.py', 'domains.py', 'scanning/scoring.py', 'operations.py', 'retry_budget.py',
                 'error_runs.py', 'content.py', 'scanning/repair.py', 'downloads/retry.py', 'downloads/progress.py', 'projects/diagnostics.py'):
        path = root / name
        if path.is_file():
            try:
                content = path.read_bytes()
            except OSError:
                continue
            found = True
            digest.update(name.encode()); digest.update(content)
        else:
            # PyInstaller usually ships code objects rather than .py files.
            # Hash those as well, so packaged builds are attributable instead
            # of every patched executable saying frozen-unfingerprinted.
            try:
                module = importlib.import_module('archive_scout.' + name[:-3].replace('/', '.'))
                code = module.__spec__.loader.get_code(module.__name__)
                if code is not None:
                    digest.update(name.encode()); digest.update(marshal.dumps(code))
                    found = True
            except (AttributeError, ImportError, OSError):
                continue
    return VERSION + ':' + (digest.hexdigest()[:16] if found else 'frozen-unfingerprinted')


def _safe_url(value):
    try:
        value = re.sub(r'(https?://)[^/@\s]+@', r'\1', str(value))
        parsed = urlsplit(value)
        host = parsed.netloc.rsplit('@', 1)[-1]
        query = [(k, '[redacted]' if any(word in k.casefold() for word in
                  ('token', 'password', 'secret', 'api_key', 'authorization')) else v)
                 for k, v in parse_qsl(parsed.query, keep_blank_values=True)]
        return urlunsplit((parsed.scheme, host, parsed.path, urlencode(query), ''))[:1500]
    except ValueError:
        return '[invalid URL]'


def _process_memory():
    """One cheap process sample per health summary, with no new dependency."""
    try:
        if sys.platform == 'win32':
            import ctypes
            from ctypes import wintypes
            class Counters(ctypes.Structure):
                _fields_ = [('cb', wintypes.DWORD), ('faults', wintypes.DWORD)] + [
                    (name, ctypes.c_size_t) for name in ('peak_working_set', 'working_set',
                    'peak_paged', 'paged', 'peak_nonpaged', 'nonpaged', 'pagefile', 'peak_pagefile')]
            value = Counters(); value.cb = ctypes.sizeof(value)
            if ctypes.windll.psapi.GetProcessMemoryInfo(ctypes.c_void_p(-1), ctypes.byref(value), value.cb):
                result = {'rss_bytes': value.working_set, 'peak_rss_bytes': value.peak_working_set}
                class IO(ctypes.Structure):
                    _fields_ = [(name,ctypes.c_ulonglong) for name in ('read_ops','write_ops','other_ops','read_bytes','write_bytes','other_bytes')]
                counters = IO()
                if ctypes.windll.kernel32.GetProcessIoCounters(ctypes.c_void_p(-1),ctypes.byref(counters)):
                    result.update(process_read_bytes=counters.read_bytes,process_write_bytes=counters.write_bytes)
                return result
        else:
            import resource
            value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            result = {'peak_rss_bytes': int(value * (1 if sys.platform == 'darwin' else 1024))}
            if sys.platform.startswith('linux'):
                try:
                    for line in Path('/proc/self/status').read_text().splitlines():
                        if line.startswith('VmRSS:'):
                            result['rss_bytes']=int(line.split()[1])*1024
                            break
                    for line in Path('/proc/self/io').read_text().splitlines():
                        if line.startswith(('read_bytes:','write_bytes:')):
                            key,amount=line.split(':',1)
                            result['process_'+key]=int(amount)
                except (OSError,ValueError):
                    pass
            return result
    except Exception:
        pass
    return {}  # Unsupported metrics must not affect acquisition.


class AcquisitionDiagnostics:
    MAX_SAMPLES = 16
    MAX_SAMPLE_BYTES = 20 * 1024
    HISTORY_MAX_BYTES = 4 * 1024 * 1024
    HISTORY_INTERVAL_SECONDS = 300

    def __init__(self, root, callback, *, enabled=True, kind="text"):
        self.root, self.callback, self.enabled = Path(root), callback, enabled
        self.kind = "media" if kind == "media" else "text"
        self.build = build_fingerprint()
        from ..build_info import build_provenance
        self.run = {'build_id': self.build, 'build_provenance': build_provenance(),
                    'acquisition_run_id': uuid4().hex,
                    'acquisition_started_at': utc_now()}
        self.lock = threading.Lock()
        self.responses = Counter()
        self.backend_responses = {}
        self.saved_backends = Counter()
        self.timings = Counter()
        self.timing_counts = Counter()
        self.rejected_responses = Counter()
        self.recent_responses = deque(maxlen=2048)
        self.controls = deque(maxlen=8)
        self.representation_recovery_count = 0
        self.representation_recoveries = deque(maxlen=8)
        self.failures = Counter()
        self.interruptions = Counter()
        self.transport_failures = Counter()
        self.host_outcomes = {}
        self.saved_replay_modes = Counter()
        self.resource_sample = (time.monotonic(), time.process_time())
        self.samples = set()
        self.phase_saved_base = 0
        self.batch_saved = 0
        self.batch_metrics = None
        self.last_batch_metrics = None
        self.last_summary = time.monotonic()
        self.acquisition_started = self.last_summary
        self.last_successful_save = None
        self.build_announced = False
        self.recent_saves = deque(maxlen=4096)
        self.error_run = active_error_run.get() if enabled else None
        directory = self.error_run.directory if self.error_run is not None else self.root / 'diagnostics'
        if self.error_run is not None:
            self.run['diagnostic_run_id'] = self.error_run.run_info['diagnostic_run_id']
            self.run['operation_run_id'] = self.error_run.operation_id
        self.summary_path = directory / (self.kind + '-acquisition')
        from .watchdog import OwnerWatchdog
        from ..network.pause import PauseMonitor
        self.pause_monitor = PauseMonitor(callback=self.process_pause)
        self.watchdog = OwnerWatchdog(self.summary_path, enabled=enabled, build_id=self.build,
                                      run_id=self.run['acquisition_run_id'],
                                      diagnostic_run_id=self.run.get('diagnostic_run_id'),
                                      pause_monitor=self.pause_monitor if self.kind == 'text' else None)

    def close(self):
        self.watchdog.close()
        if self.batch_saved or self.phase_saved_base or self.failures or self.interruptions or getattr(self, 'text_progress', None):
            self.summary(self.batch_saved, final=True)

    def process_pause(self, evidence):
        # This records a gap in observed execution. It does not diagnose sleep.
        if not self.enabled:
            return
        if self.error_run is not None:
            self.error_run.record('timeline', 'process_pause', dict(evidence))
        self._emit(ProgressEvent('process_pause',
            'Observed an execution heartbeat gap; interrupted replay work remains resumable.',
            detail=dict(evidence)))

    def interruption(self, row, exc):
        self.interruptions['interrupted_by_pause'] += 1
        self.capture_outcome(row, 'interrupted_by_pause', exc)

    def admitted(self, row):
        if self.error_run is not None and row.get('turn_id'):
            self.error_run.record('timeline', 'text_attempt_admitted',
                {'capture_id': int(row['id']), 'turn_id': row['turn_id']})

    def capture_outcome(self, row, outcome, exception=None, *, backend=None):
        if self.error_run is None:
            return
        host = endpoint_details(row['original_url']).get('host') or '[unknown host]'
        if host not in self.host_outcomes and len(self.host_outcomes) >= 128:
            host = '[other hosts]'
        if host not in self.host_outcomes:
            self.host_outcomes[host] = Counter()
        self.host_outcomes[host][outcome] += 1
        if exception is not None:
            try:
                self.error_run.capture_failure(row, outcome, exception, kind=self.kind)
            except Exception:
                pass
        elif 'turn_id' in row.keys():
            self.error_run.record('timeline', self.kind + '_capture_outcome',
                {'capture_id': int(row['id']), 'turn_id': row['turn_id'], 'outcome': outcome,
                 **({'backend': backend if backend in {'httpx', 'urllib3', 'curl'} else 'other'}
                    if backend else {})})

    def saved(self, row=None, replay_retry_variant=None, *, backend=None):
        with self.lock:
            self.last_successful_save = time.monotonic()
            self.recent_saves.append(self.last_successful_save)
            if backend:
                self.saved_backends[backend if backend in {'httpx', 'urllib3', 'curl'} else 'other'] += 1
            if row is not None and self.error_run is not None:
                self.capture_outcome(row, 'saved', backend=backend)
                if self.kind == 'text':
                    self.saved_replay_modes[replay_retry_variant or 'standard'] += 1

    def save_metrics(self):
        with self.lock:
            now = time.monotonic()
            while self.recent_saves and self.recent_saves[0] <= now-30.0:
                self.recent_saves.popleft()
            return {
                'recent_saves_per_second': len(self.recent_saves)/min(30.0, max(.001, now-self.acquisition_started)),
                'seconds_since_last_save': None if self.last_successful_save is None else now-self.last_successful_save,
                'seconds_without_success': now-(self.last_successful_save if self.last_successful_save is not None else self.acquisition_started),
            }

    def save_age(self):
        age = self.save_metrics()['seconds_since_last_save']
        return 'none in this operation' if age is None else f'{age:.0f}s ago'

    def begin_batch(self, callback):
        self.phase_saved_base += self.batch_saved
        self.batch_saved = 0
        self.callback = callback
        self.batch_metrics = None
        self.last_batch_metrics = None

    def _batch_details(self):
        if self.enabled and self.batch_metrics is not None:
            try:
                return self.batch_metrics()
            except Exception:
                return None
        return self.last_batch_metrics

    def finish_batch(self, saved, *, force=False, final=False):
        self.last_batch_metrics = self._batch_details()
        self.batch_metrics = None
        self.summary(saved, force=force, final=final)

    def _emit(self, event):
        if self.callback:
            try:
                self.callback(event)
            except Exception:
                pass

    def response(self, detail):
        # HTTP worker callback: memory only, no SQLite or disk access.
        if not self.enabled:
            return
        with self.lock:
            self.responses[str(detail['status'])] += 1
            backend = detail.get('backend', '')
            backend = backend if backend in {'httpx', 'urllib3', 'curl'} else 'other'
            self.backend_responses.setdefault(backend, Counter())[str(detail['status'])] += 1
            self.recent_responses.append((time.monotonic(), dict(detail)))
            if detail.get('validation_rejected'):
                self.rejected_responses[str(detail['status'])] += 1
            if detail.get('encoding_recovery'):
                self.representation_recovery_count += 1
                self.representation_recoveries.append({
                    'url': (safe_url if self.error_run else _safe_url)(detail.get('url', '')),
                    'backend': detail.get('backend', ''),
                    'proof': str(detail['encoding_recovery'])[:500],
                    'observed_at': utc_now()})
            for key in ('gate_wait_seconds', 'request_turn_seconds', 'backend_elapsed_seconds'):
                if key in detail:
                    self.timings[key] += max(0.0, float(detail[key]))
                    self.timing_counts[key] += 1
            if detail['status'] in (429, 503):
                self.controls.append({**detail, 'url': (safe_url if self.error_run else _safe_url)(detail.get('url', '')),
                                      'observed_at': utc_now()})

    def failure(self, row, category, exc):
        self.failures[category] += 1
        if not self.enabled:
            return
        exhausted = next((error for error in exception_chain(exc) if getattr(error, 'failures', None)), None)
        if exhausted is not None:
            for backend, error in exhausted.failures:
                backend = backend if backend in {'httpx', 'urllib3', 'curl'} else 'other'
                self.transport_failures[backend + ':' + transport_failure_phase(error)] += 1
        if self.callback and self.failures[category] == 1:
            self._emit(ProgressEvent('acquisition_health',
                f'{self.kind.title()} acquisition failure [{category}] for capture {row["id"]}; '
                f'build {self.build}. Bounded diagnostic sampling is enabled.'))
        if self.error_run is not None:
            self.capture_outcome(row, category, exc)
            return
        slot = int(hashlib.sha256((category + ':' + str(row['id'])).encode()).hexdigest()[:8], 16) % self.MAX_SAMPLES
        if slot in self.samples:
            return
        self.samples.add(slot)
        evidence = {}
        for error in reversed(list(exception_chain(exc))):
            evidence.update(getattr(error, 'representation_diagnostic', {}))
            evidence.update(getattr(error, 'transfer_diagnostic', {}))
        if 'final_url' in evidence:
            evidence['final_url'] = _safe_url(evidence['final_url'])
        value = {**self.run, 'observed_at': utc_now(), 'category': category,
                 'capture_id': int(row['id']), 'capture_timestamp': str(row['timestamp']),
                 'original_url': _safe_url(row['original_url']),
                 'expected_cdx_digest': str(dict(row).get('digest') or '')[:100],
                 'exception_type': type(exc).__name__, 'exception_message': _safe_url(str(exc))[:1500],
                 'exception_chain': [{'type':type(error).__name__, 'message':_safe_url(str(error))[:500]} for error in list(exception_chain(exc))[:8]], 'evidence': evidence,
                 'notice': 'Unvalidated diagnostic prefixes. Never use as saved capture or resume proof.'}
        if self.kind == 'media':
            value['media_capture_id'] = value.pop('capture_id')
        encoded = json.dumps(value, ensure_ascii=True, sort_keys=True).encode()
        if len(encoded) > self.MAX_SAMPLE_BYTES:
            return
        try:
            self.summary_path.mkdir(parents=True, exist_ok=True)
            path = self.summary_path / f'sample-{slot:02}.json'
            if path.exists():
                try:
                    if json.loads(path.read_text()).get('build_id') != self.build:
                        path.unlink()
                except (OSError,ValueError):
                    pass
            temporary = path.with_suffix('.tmp')
            temporary.write_bytes(encoded)
            os.replace(temporary, path)
        except OSError:
            pass  # Optional diagnostics must never downgrade committed evidence.

    def snapshot(self):
        with self.lock:
            cutoff = time.monotonic() - 30.0
            while self.recent_responses and self.recent_responses[0][0] < cutoff:
                self.recent_responses.popleft()
            recent = [item for _, item in self.recent_responses]
            def mean(key):
                values = [float(item[key]) for item in recent if key in item]
                return sum(values)/len(values) if values else None
            def quantile(key, q):
                values = sorted(float(item[key]) for item in recent if key in item)
                return values[min(len(values)-1,int((len(values)-1)*q))] if values else None
            now, cpu = time.monotonic(), time.process_time()
            elapsed, used = now-self.resource_sample[0], cpu-self.resource_sample[1]
            self.resource_sample = (now, cpu)
            extra = {'original_host_outcomes': self.host_outcomes, 'saved_replay_modes': self.saved_replay_modes} if self.error_run else {}
            return {**self.run, **extra, **self.pause_monitor.snapshot(),
                    'interruption_categories': dict(self.interruptions),
                    'response_counts': dict(self.responses),
                    'observed_responses_by_backend': {name: dict(values)
                        for name, values in self.backend_responses.items()},
                    'saved_captures_by_backend': dict(self.saved_backends),
                    'representation_recovery_count': self.representation_recovery_count,
                    'recent_representation_recoveries': list(self.representation_recoveries),
                    'transport_failure_phases': dict(self.transport_failures),
                    'resource_interval_seconds': elapsed,
                    'process_cpu_cores_used': used/elapsed if elapsed > 0 else None,
                    'validation_rejected_response_counts': dict(self.rejected_responses),
                    'failure_categories': dict(self.failures),
                    'avg_gate_wait_seconds': self.timings['gate_wait_seconds']/self.timing_counts['gate_wait_seconds'] if self.timing_counts['gate_wait_seconds'] else None,
                    'avg_request_turn_seconds': self.timings['request_turn_seconds']/self.timing_counts['request_turn_seconds'] if self.timing_counts['request_turn_seconds'] else None,
                    'avg_backend_elapsed_seconds': self.timings['backend_elapsed_seconds']/self.timing_counts['backend_elapsed_seconds'] if self.timing_counts['backend_elapsed_seconds'] else None,
                    'recent_30s': {'responses':len(recent),
                        'mean_decoded_bytes':mean('decoded_bytes'),
                        'backend_latency_p50':quantile('backend_elapsed_seconds',.5),
                        'backend_latency_p95':quantile('backend_elapsed_seconds',.95),
                        'backend_latency_p99':quantile('backend_elapsed_seconds',.99),
                        'mean_gate_wait_seconds':mean('gate_wait_seconds'),
                        'mean_backend_elapsed_seconds':mean('backend_elapsed_seconds')},
                    'process_cpu_seconds': time.process_time(),
                    'process_threads': threading.active_count(),
                    'memory': _process_memory(),
                    'timing_sample_counts':dict(self.timing_counts), 'recent_control_responses': list(self.controls)}

    @staticmethod
    def _timing(value):
        return "unknown (no samples)" if value is None else f"{value:.3f}s"

    def _append_history(self, detail, *, final=False):
        now = time.monotonic()
        previous = getattr(self, '_last_history', None)
        interval = 30 if self.error_run is not None else self.HISTORY_INTERVAL_SECONDS
        if not final and previous is not None and now - previous < interval:
            return
        record = (json.dumps({**detail, 'observed_at': utc_now()}, sort_keys=True)+'\n').encode('utf-8')
        if len(record) > self.HISTORY_MAX_BYTES:
            return
        path = self.summary_path/'history.jsonl'
        if path.exists() and path.stat().st_size + len(record) > self.HISTORY_MAX_BYTES:
            oldest = path.with_name('history.jsonl.2')
            oldest.unlink(missing_ok=True)
            recent = path.with_name('history.jsonl.1')
            if recent.exists():
                recent.replace(oldest)
            path.replace(recent)
        with path.open('ab') as handle:
            handle.write(record)
        self._last_history = now

    def summary(self, saved, *, force=False, final=False):
        self.batch_saved = saved
        total_saved = self.phase_saved_base + saved
        if not self.enabled or (not (force or final) and time.monotonic()-self.last_summary < 30):
            return
        self.last_summary = time.monotonic()
        detail = self.snapshot()
        detail['observed_at'] = utc_now()
        if self.watchdog.last_gap is not None:
            detail['last_owner_heartbeat_gap'] = self.watchdog.last_gap
        if self.kind == 'text':
            detail['operation_save_metrics'] = self.save_metrics()
        batch_details = self._batch_details()
        if batch_details is not None:
            detail['acquisition'] = batch_details
        detail['acquisition_run_finished'] = final
        detail['new_saves'] = total_saved
        detail['batch_new_saves'] = saved
        try:
            self.summary_path.mkdir(parents=True, exist_ok=True)
            path = self.summary_path / 'latest.json'
            temporary = path.with_suffix('.tmp')
            temporary.write_text(json.dumps(detail, sort_keys=True), encoding='utf-8')
            os.replace(temporary, path)
            self._append_history(detail, final=final)
        except OSError:
            pass
        if self.error_run is not None:
            self.error_run.acquisition_sample(detail)
        # Text health is persisted, not periodically printed. Media keeps its
        # legacy behavior; acquisition progress supplies the text UI cadence.
        if self.callback and self.kind != 'text':
            metrics = detail.get('acquisition', {})
            # The batch snapshot may predate a long scan or report phase.
            recent_rate = detail.get('operation_save_metrics', {}).get(
                'recent_saves_per_second', metrics.get('recent_saves_per_second'))
            samples = detail['timing_sample_counts']
            responses = sum(detail['response_counts'].values())
            stages = (f"workers {metrics['configured_workers']}; "
                f"running {metrics['running_tasks']}; completed awaiting owner {metrics['completed_waiting_owner']}; "
                f"mean owner commit/write wait {self._timing(metrics['avg_owner_commit_seconds'])}; "
                f"mean payload publication {self._timing(metrics['avg_payload_publication_seconds'])}; "
                f"queue preparation {metrics['queue_preparation_seconds']:.3f}s. "
                if metrics else '')
            if recent_rate is not None:
                transport = metrics.get('transport', {})
                stages += (f"Recent saves {recent_rate:.1f}/s (30s); "
                           f"last save {self.save_age()}; "
                           f"backend waiters {transport.get('backend_waiters', '?')}; "
                           f"backend probes {transport.get('probe_backends', ())}. ")
            if metrics.get('active_replay_budget_seconds') is not None:
                stages += (f"Active replay budget {metrics['active_replay_budget_seconds']:.1f}s; "
                           f"shared dispatch wait {metrics['shared_dispatch_wait_seconds']:.1f}s; "
                           f"unattempted deferrals {metrics['dispatch_deferrals_before_request']:,}. ")
            gate = metrics.get('host_gate', {})
            if gate:
                stages += (f"Replay dispatch {metrics.get('dispatch_slots', '?')} slots; "
                           f"host gate {metrics.get('host_dispatch_slots', '?')} slots; "
                           f"pause {gate.get('remaining_pause', 0):.1f}s; "
                           f"probe required {gate.get('probe_required')}; "
                           f"reason {gate.get('reason') or 'none'}. ")
            owner = metrics.get('owner_stages', {})
            if owner:
                stages += 'Owner stage maxima: ' + ', '.join(
                    f"{name} {self._timing(value['max_seconds'])}" for name, value in owner.items()) + '. '
            self._emit(ProgressEvent('acquisition_health',
                f"{self.kind.title()} acquisition health: build {self.build}; new saves {total_saved:,}; "
                f"failures {dict(self.failures)}; responses {detail['response_counts']}; "
                f"mean gate wait {self._timing(detail['avg_gate_wait_seconds'])}; "
                f"mean backend transfer/write time {self._timing(detail['avg_backend_elapsed_seconds'])} "
                f"({samples.get('backend_elapsed_seconds', 0)}/{responses} responses timed). "
                + stages + 'Unfinished captures remain checkpointed.', detail=detail))
