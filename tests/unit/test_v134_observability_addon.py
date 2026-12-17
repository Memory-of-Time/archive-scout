from __future__ import annotations
import json
import tempfile
import unittest
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch, MagicMock
from archive_scout.downloads.progress import TextProgress
from archive_scout.events import ProgressEvent
from archive_scout.error_runs import ErrorRun
from archive_scout.content import decode_bytes
from archive_scout.projects.diagnostics import export_diagnostics
from archive_scout.ui.eta import OperationEtaTracker


class ProgressTests(unittest.TestCase):
    def setUp(self):
        self.now=0.
        self.meter=TextProgress(lambda:self.now)

    def test_mixed_terminal_and_retry_accounting(self):
        m=self.meter
        self.now=10.
        m.record('non_text_skip',20)
        m.record('other_skip',3)
        m.transition(False,'saved')
        m.transition(False,'confirmed_unavailable')
        m.transition(False,'redirect_skip')
        for _ in range(50):
            m.transition(False,None)
        m.transition(True,'saved') # explicit recheck of already terminal capture
        self.assertEqual(m.metrics()['operation_processed'],26)
        self.assertAlmostEqual(m.metrics()['rolling_processed_rate_30s'],2.6)
        m.transition(True,None)
        m.transition(False,'saved')
        self.assertEqual(m.metrics()['operation_processed'],26)

    def test_cadence_cooldown_and_bounded_window(self):
        m=self.meter
        self.now=5.
        m.record('saved',10)
        first=m.event(10,0,0,100)
        self.assertIn('processed/s',first.message)
        self.assertIsNone(m.event(10,0,0,100))
        self.now=65.
        pause=m.event(10,0,0,100,state='Cooling down')
        self.assertEqual(pause.detail['rate'],0)
        self.assertIsNone(pause.detail['eta_seconds'])
        for i in range(1,2000):
            self.now=65.+i
            m.record('saved')
        self.assertLessEqual(len(m.buckets),901)
        self.assertAlmostEqual(m.metrics()['rolling_processed_rate_30s'],1.0)

    def test_eta_uses_engine_not_scanner_or_cooldown(self):
        tracker=OperationEtaTracker(True)
        event=ProgressEvent('download','test',50,100,{'eta_seconds':100.})
        tracker.observe(event,now=0.)
        tracker.observe(ProgressEvent('scan','local',10,100),now=1.)
        tracker.observe(ProgressEvent('rate_limit','wait'),now=2.)
        self.assertEqual(tracker.seconds_remaining(now=3.),100.)
        self.assertIsNone(tracker.seconds_remaining(now=31.))

    def test_charset_observation_does_not_change_text(self):
        data='姜国樟'.encode('gb18030')
        observed={}
        text=decode_bytes(data,'text/plain; charset=gb18030',observation=observed)
        self.assertEqual(text,decode_bytes(data,'text/plain; charset=gb18030'))
        self.assertEqual(text,'姜国樟')
        self.assertEqual(observed['encoding'],'gb18030')


class JournalTests(unittest.TestCase):
    def test_separate_health_directory_and_audit_export(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            cfg=SimpleNamespace(output_dir=root,network=SimpleNamespace(diagnostics=True))
            with patch.object(ErrorRun,'_settings',return_value={'settings':{'workers':4}}):
                with ErrorRun(cfg,'all','all') as run:
                    run.operation_id=7
                    run.progress(ProgressEvent('download','test',7,10,{'operation_processed':2,
                        'captures_retained':4,'captures_excluded_or_routed':2,'captures_unavailable':1,
                        'captures_satisfied':7,'remaining_captures':3,'capture_total':10,
                        'processed_outcomes':{'saved':1,'other_skip':1},'rolling_processed_rate_30s':2.}),owner=True)
                    run.scan_progress({'scan_attempts':3,'scan_completed':2,'scan_unresolved_attempts':1,
                        'scan_inflight':0,'scan_more_queued':False,'encodings':{'gb18030':2}})
                    run.acquisition_sample({'failure_categories':{'connection':11},'acquisition':{
                        'avg_owner_commit_seconds':.3,'queued_running_tasks':0,'dispatch_slots':2,'buffered_fresh_captures':3}})
                    run.record('failures','fixture',{'capture_id':1,'category':'connection','message':'SECRET_TEST_VALUE'})
                    run.status='stopped'
            self.assertTrue(run.diagnostic_directory.is_dir())
            self.assertTrue(run.directory.is_dir())
            summary=json.loads((run.diagnostic_directory/'summary.json').read_text())
            self.assertTrue(summary['final'])
            self.assertEqual(summary['text_acquisition']['operation_processed'],2)
            self.assertEqual(summary['local_scanning']['encodings'],{'gb18030':2})
            self.assertTrue((run.diagnostic_directory/'anomalies.jsonl').exists())
            (run.diagnostic_directory/'secret.txt').write_text('SECRET_TEST_VALUE')
            db=MagicMock(); db.execute.return_value.fetchone.return_value=(0,)
            with patch('archive_scout.projects.diagnostics._rows',return_value=[]):
                out=export_diagnostics(root,db)
            with zipfile.ZipFile(out) as z:
                self.assertIsNone(z.testzip())
                self.assertIn('manifest.json',z.namelist())
                self.assertTrue(any(n.endswith('/summary.json') for n in z.namelist()))
                self.assertNotIn(b'SECRET_TEST_VALUE',b''.join(z.read(n) for n in z.namelist()))
                self.assertFalse(any(n.endswith('secret.txt') for n in z.namelist()))
            self.assertTrue((root/'diagnostics/exports/audit-context.zip').exists())

    def test_diagnostics_opt_out(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            cfg=SimpleNamespace(output_dir=root,network=SimpleNamespace(diagnostics=False))
            with ErrorRun(cfg,'all','all'):
                pass
            self.assertFalse((root/'diagnostics').exists())


class MixedAcquisitionIntegrationTests(unittest.TestCase):
    def test_queue_only_skips_count_even_with_no_network_work(self):
        # Real initialized Scout project; all selected rows are known excluded.
        from tests.unit.test_v129_admission_recovery import AdmissionTests
        from archive_scout.downloads.downloader import download_archive
        import threading
        fixture=AdmissionTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        with fixture.db:
            fixture.db.execute("UPDATE captures SET original_url=original_url || '.jpg',mimetype='image/jpeg'")
        events=[]
        download_archive(fixture.cfg,fixture.db,fixture.run_id,threading.Event(),events.append,scan_jobs=fixture.jobs)
        event=[e for e in events if e.stage=='download'][-1]
        self.assertEqual(event.detail['operation_processed'],67)
        self.assertEqual(event.detail['processed_outcomes']['non_text_skip'],67)
        self.assertEqual(event.current,event.total)
        self.assertFalse(fixture.requests)
