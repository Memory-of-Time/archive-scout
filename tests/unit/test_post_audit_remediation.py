"""Regression fixtures for the v1.3.4 post-audit remediation."""
import hashlib
import http.server
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from archive_scout.content import decode_bytes, looks_textual_bytes, TextDecodingError
from archive_scout.config import ProjectConfig
from archive_scout.cdx.parameters import cdx_query_signature
from archive_scout.database.connection import open_database
from archive_scout.database.repositories import get_or_create_keyword_set, get_or_create_target, start_scan_run, upsert_capture
from archive_scout.downloads.downloader import capture_path, save_success, fetch_parse_scan
from archive_scout.events import Stopped
from archive_scout.scanning.jobs import ScanJob
from archive_scout.scanning import pending
from archive_scout.scanning.repair import repair_historical_run
from archive_scout.network.observations import BackendObservations
from archive_scout.network.replay_turn import ReplayTurn, replay_turn
from archive_scout.network.transports import HttpxBackend, Urllib3Backend, _BackendControls, _backend_controls

NAME = "\u59dc\u56fd\u6a1f"
TRAD = "\u59dc\u570b\u6a1f"
PAGE = f'<html><body>{NAME} {TRAD}</body></html>'


class DecodeTests(unittest.TestCase):
    def test_mixed_utf8_and_bom(self):
        body = PAGE.encode() + b'\xff'
        for prefix, label in ((b'', 'utf-8'), (b'\xef\xbb\xbf', 'utf-8'),
                              (b'', 'windows-1252'), (b'', '')):
            with self.subTest(prefix=prefix, label=label):
                raw = decode_bytes(prefix + body, 'text/html; charset=' + label)
                self.assertIn(NAME,raw)
                self.assertIn(TRAD,raw)
                self.assertIn('\ufffd',raw)
        self.assertTrue(looks_textual_bytes(b'\xef\xbb\xbf' + body, 'text/html'))
        self.assertEqual(decode_bytes(PAGE.encode()), PAGE)

    def test_legacy_chinese_and_conflicting_declarations(self):
        for encoding in ('gb18030','gbk','big5'):
            word = TRAD if encoding == 'big5' else NAME
            body = f'<html><meta charset="{encoding}"><body>{word}</body></html>'.encode(encoding)
            self.assertIn(word,decode_bytes(body, f'text/html; charset={encoding}'))
            self.assertIn(word,decode_bytes(body, 'text/html; charset=utf-8'))
        body = f'<meta charset="gbk">{NAME}'.encode('gbk')+b'\xff'
        self.assertIn(NAME,decode_bytes(body))
        self.assertRaises(TextDecodingError,decode_bytes,b'\xef\xbb\xbf'+b'\xff'*100)

    def test_undeclared_short_chinese_is_not_silently_certified_as_latin1(self):
        # Both GB18030 and Big5 can give superficially valid text for these
        # bytes; without metadata a detector cannot disambiguate reliably.
        for codec,word in [('gbk',NAME),('big5',TRAD)]:
            body=('<html>'+word+'</html>').encode(codec)
            with self.assertRaises(TextDecodingError):
                decode_bytes(body,'text/html')
            self.assertIn(word,decode_bytes(body,'text/html; charset='+codec))

    def prepare_project(self, root, bodies):
        config = ProjectConfig(output_dir=root, targets=['example.com/*'], keywords=[NAME],
                               from_date='2000', to_date='2001').normalized()
        db = open_database(root)
        target = get_or_create_target(db, config.targets[0])
        rules = [NAME, TRAD]
        run_id = start_scan_run(db,get_or_create_keyword_set(db,'test',rules),'test',1,'all',
                               {'rules': rules})
        for i,body in enumerate(bodies):
            url = f'http://example.com/{i}.html'
            timestamp = f'200101010000{i:02}'
            upsert_capture(db, {'original':url,'timestamp':timestamp,'mimetype':'text/html',
                'statuscode':'200','digest':'','length':str(len(body))}, target, cdx_query_signature(config))
            row = db.execute('SELECT id FROM captures WHERE original_url=?',(url,)).fetchone()
            path = capture_path(root,row['id'],timestamp,url)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(body)
            save_success(db,{'capture_id':row['id'],'path':path,'bytes_saved':len(body),
                'content_hash':hashlib.sha256(body).hexdigest(),'http_status':200, 'final_url':url,
                'response_content_type':'text/html; charset=utf-8','deferred_scan':True})
        db.commit()
        return config,db,ScanJob.create(run_id,'test',rules)

    def test_acquisition_local_literal_regex_and_raw_evidence(self):
        from archive_scout.scanning.rescanner import _analyze_saved_document
        body = PAGE.encode() + b'\xff'
        class Client:
            def get(self,*args):
                return {'data':body, 'headers':{'content-type':'text/html; charset=utf-8'},
                    'status':200,'final_url':'https://web.archive.org/web/20010101000000id_/http://example.com/test'}
        with tempfile.TemporaryDirectory() as tmp:
            config=ProjectConfig(output_dir=Path(tmp),targets=['example.com/*'],keywords=[NAME]).normalized()
            row={'id':1,'timestamp':'20010101000000','original_url':'http://example.com/test','mimetype':'text/html'}
            job=ScanJob.create(1,'test',[NAME, 'regex: '+TRAD[:2]+'.'])
            result=fetch_parse_scan(row,config,[job],Client())
            later=_analyze_saved_document({'id':1,'path':str(result['path']),
                 'original_url':row['original_url'],'response_content_type':result['response_content_type'],
                 'content_hash':result['content_hash'],'expected_hash':result['content_hash'],
                 'expected_size':len(body)},[job])
            self.assertEqual(result['path'].read_bytes(),body)
            self.assertEqual(result['analyses'][1],later['analyses'][0][1])
            self.assertGreater(result['analyses'][1]['score'],0)
            self.assertEqual(len(result['analyses'][1]['hits']),2)

    def test_errors_selected_retry_held_is_local(self):
        from archive_scout.downloads.retry import retry_error_urls
        with tempfile.TemporaryDirectory() as tmp:
            config,db,job=self.prepare_project(Path(tmp),[PAGE.encode(),PAGE.encode()])
            try:
                with patch.object(pending,'_scan_one',side_effect=RuntimeError('injected')):
                    pending.scan_pending_saved(db,config,[job],threading.Event(),workers=1)
                config.retry_capture_ids=[1]
                config.retry_error_categories=['scan_failure']
                with patch('archive_scout.downloads.retry.download_archive') as download:
                    retry_error_urls(config,db,job.scan_run_id,threading.Event(),None,[job])
                    download.assert_not_called()
                self.assertEqual(db.execute('SELECT state FROM captures WHERE id=1').fetchone()[0],'downloaded')
                self.assertEqual(db.execute('SELECT state FROM captures WHERE id=2').fetchone()[0],'downloaded_unscanned')
            finally:
                db.close()

    def test_historical_conflict_preserves_existing_hits(self):
        with tempfile.TemporaryDirectory() as tmp:
            config,db,job=self.prepare_project(Path(tmp),[PAGE.encode()])
            try:
                pending.scan_pending_saved(db,config,[job],threading.Event(),workers=1)
                old=db.execute('SELECT hits_json,score FROM document_matches').fetchone()
                with patch('archive_scout.scanning.rescanner.decode_bytes',return_value='conflicting interpretation'):
                    result=repair_historical_run(db,job.scan_run_id,threading.Event())
                self.assertEqual(result['unresolved'],1)
                self.assertEqual(tuple(db.execute('SELECT hits_json,score FROM document_matches').fetchone()),tuple(old))
                self.assertEqual(db.execute("SELECT resolved FROM errors WHERE operation='scan_repair'").fetchone()[0],0)
                result=repair_historical_run(db,job.scan_run_id,threading.Event(),restart=True)
                self.assertEqual(result['unresolved'],0)
                self.assertEqual(db.execute("SELECT resolved FROM errors WHERE operation='scan_repair'").fetchone()[0],1)
            finally:
                db.close()

    def test_historical_repair_resume_and_no_duplicates(self):
        with tempfile.TemporaryDirectory() as tmp:
            bodies=[PAGE.encode()+b'\xff', PAGE.encode()+b'\xfe']
            config,db,job=self.prepare_project(Path(tmp),bodies)
            try:
                with patch.object(pending, 'decode_bytes', side_effect=lambda data,*args,**kwargs: data.decode('latin-1')):
                    pending.scan_pending_saved(db,config,[job],threading.Event(),workers=1)
                # Simulate the old decoder successfully scanning both bodies
                # with zero matches, not a mock-signature processing failure.
                self.assertEqual(db.execute("SELECT COUNT(*) FROM captures WHERE state='downloaded'").fetchone()[0],2)
                self.assertEqual(db.execute('SELECT COUNT(*) FROM document_matches').fetchone()[0],2)
                self.assertEqual(db.execute('SELECT SUM(score) FROM document_matches').fetchone()[0],0)
                stop=threading.Event()
                with patch('archive_scout.scanning.repair.REPAIR_BATCH',1):
                    with self.assertRaises(Stopped):
                        repair_historical_run(db,job.scan_run_id,stop,callback=lambda state: stop.set())
                db.close()
                db=open_database(Path(tmp))
                state=repair_historical_run(db,job.scan_run_id,threading.Event())
                self.assertEqual(state['examined'],2)
                self.assertEqual(state['repaired'],2)
                self.assertEqual(state['unresolved'],0)
                self.assertGreater(db.execute('SELECT SUM(score) FROM document_matches').fetchone()[0],0)
                self.assertEqual(db.execute('SELECT COUNT(*) FROM document_matches').fetchone()[0],2)
                self.assertEqual(repair_historical_run(db,job.scan_run_id,threading.Event()),state)
            finally:
                db.close()

    def test_failure_delay_hold_restart_and_requeue(self):
        with tempfile.TemporaryDirectory() as tmp:
            config,db,job=self.prepare_project(Path(tmp),[PAGE.encode(),PAGE.encode()])
            original=pending._scan_one
            calls=[]
            def fail_one(row,*args):
                calls.append(row['id'])
                if row['id']==1:
                    raise UnicodeError('injected failure')
                return original(row,*args)
            try:
                with patch.object(pending,'_scan_one',side_effect=fail_one):
                    self.assertEqual(pending.scan_pending_saved(db,config,[job],threading.Event(),workers=1),2)
                    self.assertEqual(pending.scan_pending_saved(db,config,[job],threading.Event(),workers=1),0)
                    for _ in range(2):
                        db.execute("UPDATE errors SET last_seen='2000-01-01T00:00:00+00:00'")
                        db.commit()
                        pending.scan_pending_saved(db,config,[job],threading.Event(),workers=1)
                    self.assertEqual(calls.count(1),3)
                    self.assertEqual(calls.count(2),1)
                db.close()
                db=open_database(Path(tmp))
                self.assertEqual(pending.scan_pending_saved(db,config,[job],threading.Event(),workers=1),0)
                self.assertEqual(db.execute('SELECT state FROM captures WHERE id=1').fetchone()[0],'downloaded_unscanned')
                self.assertEqual(db.execute('SELECT attempt_count FROM errors WHERE capture_id=1').fetchone()[0],3)
                self.assertEqual(pending.requeue_processing_failures(db),1)
                self.assertEqual(pending.scan_pending_saved(db,config,[job],threading.Event(),workers=1),1)
                self.assertEqual(db.execute('SELECT COUNT(*) FROM document_matches').fetchone()[0],2)
                self.assertEqual(db.execute('SELECT COUNT(*) FROM errors WHERE resolved=0').fetchone()[0],0)
            finally:
                db.close()


class Server(http.server.ThreadingHTTPServer):
    daemon_threads=True
    def __init__(self):
        super().__init__(('127.0.0.1',0),Handler)
        self.accepted=0
    def handle_error(self,request,client_address):
        # Clients intentionally abort unread/incomplete response connections.
        pass
    def get_request(self):
        sock, address=super().get_request()
        self.accepted+=1
        return sock,address


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version='HTTP/1.1'
    def log_message(self,*args):
        pass
    def do_GET(self):
        status={'/redirect':302,'/slow':503,'/large':503,'/incomplete':503,
                '/control':503,'/limited':429}.get(self.path,200)
        body=b'body' if status!=200 else b'validated body'
        self.send_response(status)
        if status==302:self.send_header('Location','/ok')
        if status==429:self.send_header('Retry-After','12')
        self.send_header('Content-Length',str(100000 if self.path=='/large' else
                                             20 if self.path=='/incomplete' else len(body)))
        self.end_headers()
        if self.path=='/slow':time.sleep(1.5)
        if self.path=='/incomplete':self.close_connection=True
        try:
            self.wfile.write(body); self.wfile.flush()
        except OSError:
            pass


class DrainTests(unittest.TestCase):
    def setUp(self):
        self.server=Server()
        self.thread=threading.Thread(target=self.server.serve_forever,daemon=True)
        self.thread.start()
        self.url=f'http://127.0.0.1:{self.server.server_port}'
    def tearDown(self):
        self.server.shutdown(); self.server.server_close(); self.thread.join()
    def run_requests(self,cls,enabled,paths):
        backend=cls(2,2,2,trust_env=False)
        metrics=BackendObservations()
        ctr=_backend_controls.set(_BackendControls(None,None,None,
            connection_callback=lambda event,amount:metrics.note(cls.name,event,amount)))
        before=self.server.accepted
        turn=ReplayTurn(10); turn.start(); token=replay_turn.set(turn)
        started=time.monotonic()
        try:
            with patch.dict(os.environ,{'ARCHIVE_SCOUT_DRAIN_REPLAY':str(int(enabled))}):
                responses=[backend.request(self.url+path,{},1000,threading.Event(),
                    redirect_validator=lambda a,b:None) for path in paths]
            return responses,self.server.accepted-before,metrics.snapshot()['by_backend'][cls.name],time.monotonic()-started
        finally:
            replay_turn.reset(token); _backend_controls.reset(ctr); backend.close()

    def test_reuse_ab_and_control_headers(self):
        for cls in (HttpxBackend,Urllib3Backend):
            with self.subTest(backend=cls.name):
                paths=['/redirect','/control','/ok','/limited','/ok']*2
                disabled=self.run_requests(cls,False,paths)
                enabled=self.run_requests(cls,True,paths)
                self.assertEqual([r.status for r in enabled[0]],[200,503,200,429,200]*2)
                self.assertEqual(enabled[0][3].headers['retry-after'],'12')
                self.assertEqual(enabled[1],1)
                self.assertGreater(disabled[1],enabled[1])
                self.assertEqual(enabled[2]['drain_completed'],6)
                print(f'{cls.name}: disabled dials={disabled[1]} elapsed={disabled[3]:.3f}s; enabled dials={enabled[1]} elapsed={enabled[3]:.3f}s')
    def test_file_download_preserves_socket_after_rejected_redirect_and_control(self):
        for cls in (HttpxBackend,Urllib3Backend):
            with self.subTest(backend=cls.name), tempfile.TemporaryDirectory() as tmp:
                backend=cls(2,2,2,trust_env=False)
                token=replay_turn.set(ReplayTurn(8))
                replay_turn.get().start()
                before=self.server.accepted
                stop=threading.Event()
                dst=Path(tmp)/'capture'
                def reject(*args):
                    raise ValueError('redirect policy rejected')
                try:
                    with patch.dict(os.environ,{'ARCHIVE_SCOUT_DRAIN_REPLAY':'1'}):
                        with self.assertRaisesRegex(ValueError,'redirect policy'):
                            backend.download(self.url+'/redirect',{},dst,100,stop,redirect_validator=reject)
                        response=backend.download(self.url+'/control',{},dst,100,stop)
                        self.assertEqual(response.status,503)
                        response=backend.download(self.url+'/ok',{},dst,100,stop)
                        self.assertEqual(dst.read_bytes(),b'validated body')
                        self.assertEqual(response.content_hash,hashlib.sha256(dst.read_bytes()).hexdigest())
                        self.assertEqual(self.server.accepted-before,1)
                finally:
                    replay_turn.reset(token); backend.close()

    def test_warm_socket_survives_new_dial_refusal(self):
        from archive_scout.network import transports
        for cls in (HttpxBackend,Urllib3Backend):
            with self.subTest(backend=cls.name):
                backend=cls(2,2,2,trust_env=False)
                token=replay_turn.set(ReplayTurn(8)); replay_turn.get().start()
                before=self.server.accepted
                stop=threading.Event()
                try:
                    with patch.dict(os.environ,{'ARCHIVE_SCOUT_DRAIN_REPLAY':'1'}):
                        backend.request(self.url+'/control',{},100,stop)
                        # All *new* connections are refused, while the existing
                        # socket is healthy. A poisoned pool would fail here.
                        target=(transports._TimedNetworkBackend,'connect_tcp') if cls is HttpxBackend else (backend.pool.pool_classes_by_scheme['http'].ConnectionCls,'_new_conn')
                        with patch.object(*target,side_effect=ConnectionRefusedError('injected new dial refusal')):
                            response=backend.request(self.url+'/ok',{},100,stop)
                        self.assertEqual(response.data,b'validated body')
                        self.assertEqual(self.server.accepted-before,1)
                finally:
                    replay_turn.reset(token); backend.close()

    def test_slow_large_and_incomplete_drain_discard(self):
        for cls in (HttpxBackend,Urllib3Backend):
            for route in ('/slow','/large','/incomplete'):
                with self.subTest(backend=cls.name,route=route):
                    responses,dials,metrics,elapsed=self.run_requests(cls,True,[route,'/ok'])
                    self.assertEqual([r.status for r in responses],[503,200])
                    self.assertEqual(responses[1].data,b'validated body')
                    self.assertEqual(dials,2)
                    self.assertLess(elapsed,1.2)
                    self.assertEqual(metrics.get('drain_completed',0),0)


if __name__ == '__main__':
    unittest.main()
