"""Regression tests for the December 12 v1.3.3 controlled repair.

No tests contact a public archive. Integration fixtures use loopback only.
"""
from __future__ import annotations

import base64
import csv
import gzip
import hashlib
from pathlib import Path
import shutil
import sqlite3
import tempfile
import threading
from types import SimpleNamespace
import unittest
import zlib

from archive_scout.downloads.representation import LayerProof, verify_retained_proof
from archive_scout.downloads.validation import check_indexed_body
from archive_scout.downloads.checkpoint import prove_file, write_receipt
from archive_scout.network.transports import (
    _decoded_verified_chunks, IncompleteRepresentationError, PayloadDigestMismatch,
)

BODY = b'<html><body>Ordinary archive needle fixture</body></html>' * 50
URL = 'https://web.archive.org/web/20010102030405id_/http://example.test/page'
STAMP = '20010102030405'


def cdx(data):
    return base64.b32encode(hashlib.sha1(data).digest()).decode('ascii')


def fixture_row(expected, capture_id=1):
    return dict(id=capture_id, original_url='http://example.test/page', timestamp=STAMP,
                digest=cdx(expected), mimetype='text/html')


class LayerProofTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.path = self.root / 'captures' / '2001' / '01' / 'body.txt'
        self.path.parent.mkdir(parents=True)

    def decode(self, wire, encoding, expected, *, limit=1_000_000, advertised=None, url=URL):
        row = fixture_row(expected)
        proof = LayerProof(self.path, row, limit)
        self.addCleanup(proof.close)
        headers = {'content-encoding': encoding, 'content-type': 'text/html',
                   'content-length': str(len(wire) if advertised is None else advertised)}
        with proof.activate():
            decoded = b''.join(_decoded_verified_chunks(
                (wire[i:i+7] for i in range(0, len(wire), 7)), headers, threading.Event(),
                expected_digest=row['digest']))
        response = dict(status=200, final_url=url, headers=headers, bytes=len(decoded),
                        content_hash=hashlib.sha256(decoded).hexdigest(), candidate_digest=cdx(decoded))
        self.path.write_bytes(decoded)
        return row, proof, response

    def publish_and_recover(self, row, proof, response, layer):
        check_indexed_body(row, response, path=self.path, representation_proof=proof, request_url=URL)
        self.assertEqual(proof.result['matching_layer'], layer)
        proof_id = proof.publish(response, URL)
        self.assertTrue(proof_id)
        proof_dir = self.root / 'captures' / '.replay-proof'
        self.assertTrue((proof_dir / (proof_id+'.wire')).is_file())
        write_receipt(self.path, row, dict(content_hash=response['content_hash'],
                    bytes_saved=response['bytes'], http_status=200, final_url=URL,
                    representation_proof=proof_id))
        recovered = prove_file(self.path, row)
        self.assertEqual(recovered['source'], 'receipt')
        self.assertEqual(recovered['representation_proof'], proof_id)
        self.assertEqual(self.path.read_bytes(), BODY)
        self.assertIsNone(prove_file(self.path, dict(row, timestamp='20010102030406')))
        self.assertIsNone(prove_file(self.path, dict(row, digest=cdx(b'unrelated entity'))))
        # A receipt alone does not authenticate a derivative of a different
        # archived entity. Missing or corrupted evidence stays unresolved.
        wire = proof_dir / (proof_id+'.wire')
        wire.write_bytes(b'corrupt')
        self.assertIsNone(prove_file(self.path, row))

    def test_origin_gzip(self):
        entity = gzip.compress(BODY, mtime=0)
        self.publish_and_recover(*self.decode(entity, 'gzip', entity), 0)

    def test_origin_deflate(self):
        entity = zlib.compress(BODY)
        self.publish_and_recover(*self.decode(entity, 'deflate', entity), 0)

    def test_nested_gzip_intermediate_digest(self):
        entity = gzip.compress(BODY, mtime=0)
        wire = gzip.compress(entity, mtime=0)
        self.publish_and_recover(*self.decode(wire, 'gzip, gzip', entity), 1)

    def test_direct_digest_uses_no_extra_evidence(self):
        row, proof, response = self.decode(gzip.compress(BODY, mtime=0), 'gzip', BODY)
        check_indexed_body(row, response, path=self.path, representation_proof=proof, request_url=URL)
        self.assertFalse(proof.publish(response, URL))
        self.assertFalse((self.root/'captures'/'.replay-proof').exists())

    def test_wrong_digest_rejected(self):
        row, proof, response = self.decode(gzip.compress(BODY, mtime=0), 'gzip', b'wrong')
        with self.assertRaises(PayloadDigestMismatch):
            check_indexed_body(row, response, path=self.path, representation_proof=proof, request_url=URL)
        self.assertFalse(proof.publish(response, URL))
        self.assertEqual(len(proof.observed['decoding_layers']), 2)

    def test_plain_contradictory_gzip_header_stays_rejected(self):
        with self.assertRaises(IncompleteRepresentationError):
            self.decode(BODY, 'gzip', b'wrong')

    def test_truncation_and_wire_length_mismatch_stay_rejected(self):
        entity = gzip.compress(BODY, mtime=0)
        with self.assertRaises(IncompleteRepresentationError):
            self.decode(entity[:-4], 'gzip', entity[:-4])
        with self.assertRaises(IncompleteRepresentationError):
            self.decode(entity, 'gzip', entity, advertised=len(entity)+1)

    def test_expansion_limit_on_intermediate_and_final_layers(self):
        entity = gzip.compress(BODY, mtime=0)
        wire = gzip.compress(entity, mtime=0)
        with self.assertRaisesRegex(RuntimeError, 'response exceeds'):
            self.decode(wire, 'gzip, gzip', entity, limit=len(BODY)-1)

    def test_wrong_replay_context_not_accepted(self):
        entity = gzip.compress(BODY, mtime=0)
        row, proof, response = self.decode(entity, 'gzip', entity, url=URL.replace(STAMP, '20010102030406'))
        self.assertFalse(proof.matches(response, URL))
        with self.assertRaises(PayloadDigestMismatch):
            check_indexed_body(row, response, path=self.path, representation_proof=proof, request_url=URL)
        response['final_url'] = URL
        response['status'] = 206
        self.assertFalse(proof.matches(response, URL))


class RepositoryIntegrationTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)

    def make_database(self):
        from archive_scout.config import ProjectConfig, NetworkConfig
        from archive_scout.database.connection import open_database
        from archive_scout.database.repositories import get_or_create_target, upsert_capture
        from archive_scout.cdx.parameters import cdx_query_signature
        cfg = ProjectConfig(self.root, ['example.test/*'], ['needle'],
            from_date='2001', to_date='2001', network=NetworkConfig(persistent_retries=True)).normalized()
        db = open_database(self.root)
        self.addCleanup(db.close)
        tid = get_or_create_target(db, cfg.targets[0])
        signature = cdx_query_signature(cfg)
        def seed(n):
            url = f'http://example.test/page/{n}'
            upsert_capture(db, {'timestamp': STAMP, 'original':url, 'mimetype':'text/html',
                'statuscode':'200', 'digest':cdx(BODY), 'length':str(len(BODY))}, tid, signature)
            return db.execute('SELECT id FROM captures WHERE original_url=?', (url,)).fetchone()[0]
        return cfg, db, seed

    def test_representation_hold_survives_reopen_and_network_errors(self):
        from archive_scout.database.connection import open_database
        from archive_scout.database.repositories import record_error
        from archive_scout.downloads.schedule import (record_failure, automatic_retry_allowed,
            selected_retry_allowed, explicit_recheck_requested, REPRESENTATION_HOLD)
        from archive_scout.downloads.outcomes import text_unavailable
        cfg, db, seed = self.make_database()
        cid = seed(1)
        with db:
            db.execute("UPDATE captures SET state='error' WHERE id=?", (cid,))
        for category, should_hold in [('payload_digest_mismatch', False), ('connection', False),
                ('identity_replay_unverified', False), ('alternate_replay_unverified', True)]:
            with open_database(self.root) as reopened:
                record_error(reopened, 'download', category, 'fixture', capture_id=cid, retryable=True)
                self.assertEqual(record_failure(reopened, cid, category, None, True, 1, 2), should_hold)
                reopened.commit()
            reopened.close()
        with open_database(self.root) as reopened:
            self.assertEqual(reopened.execute('SELECT routing FROM capture_routing WHERE capture_id=?',
                                             (cid,)).fetchone()[0], REPRESENTATION_HOLD)
            self.assertFalse(reopened.execute('SELECT '+automatic_retry_allowed()+' FROM captures c WHERE id=?',
                                              (cid,)).fetchone()[0])
            self.assertFalse(reopened.execute('SELECT '+text_unavailable()+' FROM captures c WHERE id=?',
                                              (cid,)).fetchone()[0])
            self.assertIsNone(reopened.execute('SELECT 1 FROM text_retry_schedule WHERE capture_id=?',
                                               (cid,)).fetchone())
            for categories, allowed in [(('connection',), False), (('missing_capture',), False),
                                         (('payload_digest_mismatch',), True)]:
                selected = SimpleNamespace(retry_capture_ids=[], retry_error_categories=categories)
                self.assertEqual(bool(reopened.execute('SELECT '+selected_retry_allowed(config=selected)+
                    ' FROM captures c WHERE id=?', (cid,)).fetchone()[0]), allowed)
            selected = SimpleNamespace(retry_capture_ids=[cid], retry_error_categories=[])
            self.assertTrue(explicit_recheck_requested(selected))
            self.assertTrue(reopened.execute('SELECT '+selected_retry_allowed(config=selected)+
                ' FROM captures c WHERE id=?', (cid,)).fetchone()[0])
        reopened.close()

    def test_fresh_after_old_id_window_is_admitted_first(self):
        from archive_scout.database.repositories import record_error
        from archive_scout.downloads.downloader import prepare_download_rows
        from archive_scout.downloads.schedule import record_failure
        cfg, db, seed = self.make_database()
        with db:
            old = seed(1)
            # Force the next identity past a complete earlier ID window without
            # inserting thousands of irrelevant bodies into a small fixture.
            # captures has AUTOINCREMENT; SQLite's sequence is only test data.
            db.execute("UPDATE sqlite_sequence SET seq=2500 WHERE name='captures'")
            fresh = seed(2)
            self.assertGreater(fresh-old, 2000)
            db.execute("UPDATE captures SET state='error' WHERE id=?", (old,))
            record_error(db, 'download', 'connection', 'fixture', capture_id=old, retryable=True)
            record_failure(db, old, 'connection', None, True, 1, 1)
            db.execute('UPDATE text_retry_schedule SET next_eligible_at=0 WHERE capture_id=?', (old,))
        _, windows = prepare_download_rows(db, cfg, [], states=('pending','error'), progressive=True,
                                           stop_event=threading.Event())
        rows, skipped = next(windows)
        self.assertEqual([r['id'] for r in rows], [fresh])
        with db:
            db.execute('DELETE FROM archive_scout_download_queue WHERE id=?', (fresh,))
            db.execute("UPDATE captures SET state='downloading' WHERE id=?", (fresh,))
        rows, skipped = next(windows)
        self.assertEqual([r['id'] for r in rows], [old])

    def test_capture_provenance_and_url_projection(self):
        # v1.4 stores page checkpoints and emits candidate URL lines, not a
        # capture-level TSV or global deduplication table.
        import json
        from unittest.mock import Mock
        from archive_scout.cdx.media_pages import FIELDS, collect
        from archive_scout.cdx.media_stream import Stream

        db = sqlite3.connect(self.root / 'discovery.db')
        self.addCleanup(db.close)
        path = self.root / 'indexed_urls.txt'
        stream = Stream(db, path, 'scope')
        self.addCleanup(stream.close)
        with db:
            db.execute("INSERT INTO domains(domain) VALUES('example.test')")
        url = 'http://example.test/video%2eWMV?name=A'
        variant = 'http://example.test/video%2eWMV?name=a'
        client = Mock()
        pages = [
            [FIELDS, ['key', STAMP, url, 'text/plain', '200'], [], ['next']],
            [FIELDS, ['key', '20010203040506', url, 'video/x-ms-wmv', '200'],
             ['key', '20010203040506', variant, 'video/x-ms-wmv', '200']],
        ]
        client.get.side_effect = [
            {'status': 200, 'data': json.dumps(page).encode('utf-8')} for page in pages
        ]
        for _ in pages:
            job = db.execute("SELECT * FROM domains").fetchone()
            changes, data = collect(client, job, '20010101000000', '20011231235959', 'videos', None)
            stream.commit(job, changes, data)
        job = db.execute("SELECT * FROM domains").fetchone()
        self.assertEqual((job['records'], job['lines'], job['state'], job['cursor']), (3, 2, 'done', ''))
        self.assertEqual(stream.check(), len(path.read_bytes()))
        self.assertEqual(path.read_bytes(), (url + '\n' + variant + '\n').encode('utf-8'))

    def test_all_native_backends_publish_nested_entity(self):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from unittest.mock import patch
        from archive_scout.cdx.client import HttpClient
        from archive_scout.config import ProjectConfig
        from archive_scout.downloads.downloader import fetch_retain_streamed
        from archive_scout.downloads.rate_limit import FixedRateLimiter
        entity = gzip.compress(BODY, mtime=0)
        wire = gzip.compress(entity, mtime=0)
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args): pass
            def do_GET(self):
                self.send_response(200)
                self.send_header('Content-Type','text/html')
                self.send_header('Content-Length', str(len(wire)))
                self.send_header('Content-Encoding', 'gzip, gzip')
                self.end_headers()
                self.wfile.write(wire)
        server = ThreadingHTTPServer(('127.0.0.1',0), Handler)
        self.addCleanup(server.server_close)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        config = ProjectConfig(self.root, ['example.test/*'], ['needle']).normalized()
        url = f'http://127.0.0.1:{server.server_port}/capture'
        for n, backend in enumerate(['httpx','urllib3'] + (['curl'] if shutil.which('curl') else []), 1):
            with self.subTest(backend=backend):
                client = HttpClient(FixedRateLimiter(0), 1, 4, 'test', threading.Event(),
                                    network_backend=backend, trust_environment=False)
                try:
                    row = fixture_row(entity, n)
                    with patch('archive_scout.downloads.downloader.replay_url', return_value=url):
                        result = fetch_retain_streamed(row, config, client)
                    self.assertEqual(result['path'].read_bytes(), BODY)
                    self.assertTrue(result['representation_proof'])
                    self.assertEqual(prove_file(result['path'], row)['source'], 'receipt')
                finally:
                    client.close()


if __name__ == '__main__':
    unittest.main()
