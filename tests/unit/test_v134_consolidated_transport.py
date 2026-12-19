"""Real loopback transport fault injection, no public service traffic."""
import gzip
import http.server
import os
import socket
import threading
import time
import types
import unittest
from unittest.mock import patch

from archive_scout.cdx.client import HttpClient, _permanent_http_rejection, _qualified_missing_replay
from archive_scout.downloads.rate_limit import SharedHostGate
from archive_scout.network import transports as T
from archive_scout.network.replay_turn import ReplayTurn, replay_turn


OK = b"validated fixture body"
CONTROL = gzip.compress(b"<html>temporary unavailable</html>")


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    def log_message(self, *args):
        pass
    def do_GET(self):
        mode=self.path.strip('/').split('/')[0]
        try:
            self._reply(mode)
        except (OSError, ValueError):
            pass
    def _reply(self, mode):
        if mode=='ok':
            self.send_response(200)
            self.send_header('Content-Length',str(len(OK)))
            self.end_headers()
            self.wfile.write(OK)
            return
        self.send_response(503)
        if mode=='length':
            self.send_header('Content-Length',str(len(CONTROL)))
        else:
            self.send_header('Transfer-Encoding','chunked')
        self.send_header('Content-Encoding','gzip')
        if mode=='close':
            self.send_header('Connection','close')
        self.end_headers()
        if mode=='length':
            self.wfile.write(CONTROL)
        elif mode=='malformed':
            self.wfile.write(b'not-a-chunk\r\n')
            self.close_connection=True
        elif mode=='truncated':
            self.wfile.write(b'100\r\nabc')
            self.close_connection=True
        elif mode=='trickle':
            # A stream that continually makes progress must still be bounded
            # by the absolute deadline, including its chunk framing.
            for b in b'100\r\n'+CONTROL*5:
                self.wfile.write(bytes([b]));self.wfile.flush();time.sleep(.035)
        elif mode=='slow':
            self.wfile.write(b'5\r\n'+CONTROL[:5]+b'\r\n');self.wfile.flush()
            time.sleep(.8)
            self.wfile.write(b'0\r\n\r\n')
        else:
            body=bytes(range(256))*800 if mode=='oversized' else CONTROL
            self.wfile.write(b'%x\r\n%s\r\n0\r\n\r\n'%(len(body),body))


class Server(http.server.ThreadingHTTPServer):
    daemon_threads=True
    def get_request(self):
        result=super().get_request(); self.accepted+=1; return result


class ControlDrainTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server=Server(('127.0.0.1',0),Handler)
        cls.server.accepted=0
        cls.thread=threading.Thread(target=cls.server.serve_forever,daemon=True)
        cls.thread.start()
        cls.base=f'http://127.0.0.1:{cls.server.server_port}'
    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown(); cls.server.server_close()

    def run_case(self, backend_class, mode, switches=None, cancel=False):
        backend=backend_class(pool_size=2,connect_timeout=2,read_timeout=2,trust_env=False)
        stop=threading.Event()
        before=self.server.accepted
        elapsed=[]
        try:
            with patch.dict(os.environ,switches or {}):
                for _ in range(3):
                    for path in (mode,'ok'):
                        stop.clear()
                        turn=ReplayTurn(5);turn.start();token=replay_turn.set(turn)
                        timer=None
                        try:
                            if cancel and path==mode:
                                timer=threading.Timer(.08,stop.set);timer.start()
                            started=time.monotonic()
                            result=backend.request(f'{self.base}/{path}',{},1_000_000,stop)
                            if path==mode:
                                elapsed.append(time.monotonic()-started)
                                self.assertEqual(result.status,503)
                            else:
                                self.assertEqual((result.status,result.data),(200,OK))
                        finally:
                            if timer: timer.cancel()
                            replay_turn.reset(token)
        finally:
            backend.close()
        return self.server.accepted-before,max(elapsed)

    def test_small_raw_control_reuses_both_backends_and_switches(self):
        for backend in (T.HttpxBackend,T.Urllib3Backend):
            for mode in ('chunk','length'):
                with self.subTest(backend=backend.name,mode=mode):
                    dials,elapsed=self.run_case(backend,mode)
                    self.assertLessEqual(dials,1)
                    self.assertLess(elapsed,.65)
            for flag in ('ARCHIVE_SCOUT_DRAIN_REPLAY','ARCHIVE_SCOUT_DRAIN_CHUNKED'):
                dials,_=self.run_case(backend,'chunk',{flag:'0'})
                self.assertGreaterEqual(dials,3)

    def test_unsafe_control_closes_and_next_body_exact(self):
        for backend in (T.HttpxBackend,T.Urllib3Backend):
            for mode in ('oversized','slow','trickle','malformed','truncated','close'):
                with self.subTest(backend=backend.name,mode=mode):
                    dials,elapsed=self.run_case(backend,mode)
                    self.assertGreaterEqual(dials,3)
                    self.assertLess(elapsed,.65)
            dials,elapsed=self.run_case(backend,'slow',cancel=True)
            self.assertGreaterEqual(dials,3)
            self.assertLess(elapsed,.65)


class QualificationTests(unittest.TestCase):
    url='https://web.archive.org/web/20010101000000id_/http://example.test/a'
    def test_confirmed_404_vs_ambiguous_redirect_and_control(self):
        for url,headers,expected in (
            (self.url,{'x-app-server':'fixture','x-archive-src':'fixture.warc'},True),
            (self.url,{'x-archive-wayback-runtime-error':'URL not archived'},True),
            (self.url,{'x-app-server':'fixture'},False),
            (self.url,{},False),
            (self.url,{'x-app-server':'fixture','x-archive-src':'fixture.warc','Retry-After':'20'},False),
            ('https://example.test/',{'x-app-server':'fixture','x-archive-src':'fixture.warc'},False),
        ):
            result=types.SimpleNamespace(final_url=url,headers=headers)
            rejection=_permanent_http_rejection(404,url,headers,b'')
            self.assertEqual(_qualified_missing_replay(result,rejection),expected)

    def test_one_credit_per_logical_turn(self):
        # Exercise actual client recovery methods without making requests.
        client=HttpClient.__new__(HttpClient)
        client.host_gate=SharedHostGate()
        client.host_gate.service_failures = 3
        turn=ReplayTurn(20)
        turn.recovery_permit=client.host_gate.acquire_request(threading.Event(),wait=False)
        token=replay_turn.set(turn)
        try:
            client.note_validated_replay({'status':200,'final_url':self.url})
            self.assertEqual(client.host_gate.service_failures, 0)
            self.assertTrue(turn.recovery_credited)
            client.host_gate.service_failures = 2
            for _ in range(10):
                client.note_validated_replay({'status':200,'final_url':self.url})
            self.assertEqual(client.host_gate.service_failures, 2)
        finally:
            replay_turn.reset(token)

    def test_refusal_notice_uses_single_transport_coalescer(self):
        from pathlib import Path
        source=Path(T.__file__).read_text(encoding='utf-8')
        self.assertNotIn('self.callback(f"Network backend {name} was refused',source)
        self.assertEqual(source.count('self._refusal_notice(name, f"Network backend {name} was refused'),2)
