"""Publication and restart boundaries for indexed evidence."""
import base64
import gzip
import hashlib
import json
import shutil
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

from archive_scout.cdx.client import HttpClient
from archive_scout.config import ProjectConfig
from archive_scout.database.connection import open_database
from archive_scout.downloads.checkpoint import prove_file, write_receipt
from archive_scout.downloads.diagnostics import AcquisitionDiagnostics
from archive_scout.downloads.downloader import fetch_parse_scan, fetch_retain_streamed, replay_url
from archive_scout.downloads.rate_limit import FixedRateLimiter
from archive_scout.downloads.validation import (
    AlternateReplayUnverified, ReplayTimestampMismatch, check_replay_time, classify_exception,
)
from archive_scout.media.downloader import fetch_media
from archive_scout.network.transports import PayloadDigestMismatch


BODY = b"<html><body>Archive Scout needle test page with ordinary content</body></html>"
TIME = "20010911120000"
OTHER = "20030202000000"


def cdx(data):
    return base64.b32encode(hashlib.sha1(data).digest()).decode("ascii")


class Fixture:
    data = BODY
    timestamp = TIME
    mime = "text/html"

    def get(self, url, limit):
        return dict(status=200, final_url=url.replace(TIME, self.timestamp),
                    data=self.data, headers={"content-type": self.mime}, preview=self.data,
                    bytes=len(self.data), content_hash=hashlib.sha256(self.data).hexdigest())

    def download_to_path(self, url, path, limit, **kwargs):
        response = self.get(url, limit)
        if self.timestamp != TIME and "redirect_validator" in kwargs:
            kwargs["redirect_validator"](url, response["final_url"])
        path.write_bytes(self.data)
        return response


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.cfg = ProjectConfig(self.root, ["example.test/*"], ["needle"],
                                 download_external_redirects=True).normalized()
        self.row = dict(id=1, original_url="http://example.test/page", timestamp=TIME,
                        mimetype="text/html", digest=cdx(BODY))
        self.client = Fixture()

    def text_paths(self):
        return (lambda: fetch_retain_streamed(self.row, self.cfg, self.client),
                lambda: fetch_parse_scan(self.row, self.cfg, [], self.client, False))

    def assert_unpublished(self):
        self.assertFalse([p for p in self.root.rglob("*") if p.is_file()])

    def test_wrong_complete_200_is_retryable_on_both_text_paths(self):
        self.row["digest"] = cdx(b"another body")
        for fetch in self.text_paths():
            with self.assertRaises(PayloadDigestMismatch) as error:
                fetch()
            category, _, retryable = classify_exception(error.exception)
            self.assertEqual((category, retryable), ("payload_digest_mismatch", True))
            detail = error.exception.representation_diagnostic
            self.assertEqual(detail["actual_candidate_digest"], cdx(BODY))
            self.assertEqual(detail["expected_cdx_digest"], self.row["digest"])
            self.assert_unpublished()

    def test_same_body_different_replay_time_is_not_the_selected_capture(self):
        self.client.timestamp = OTHER
        for fetch in self.text_paths():
            with self.assertRaises(ReplayTimestampMismatch) as error:
                fetch()
            self.assertEqual(classify_exception(error.exception), ("replay_timestamp_mismatch", None, True))
            self.assert_unpublished()

    def test_live_destination_and_conflicting_memento_are_rejected(self):
        url = replay_url(TIME, self.row["original_url"])
        with self.assertRaises(ReplayTimestampMismatch):
            check_replay_time(url, dict(final_url=self.row["original_url"]), TIME)
        for date in ("Sun, 02 Feb 2003 00:00:00 GMT", "invalid"):
            with self.assertRaises(ReplayTimestampMismatch):
                check_replay_time(url, dict(final_url=url, headers={"memento-datetime": date}), TIME)
        check_replay_time(url, dict(final_url=url, headers={
            "Memento-Datetime": "Tue, 11 Sep 2001 08:00:00 -0400"}), TIME)

    def test_mismatched_binary_does_not_reroute_text(self):
        self.client.data = b"\x89PNG\r\n\x1a\n" + bytes(64)
        self.client.mime = "image/png"
        for fetch in self.text_paths():
            with self.assertRaises(PayloadDigestMismatch):
                fetch()
            self.assert_unpublished()

    def test_missing_digest_and_prefixed_proof(self):
        for i, value in enumerate(("-", "sha1:" + cdx(BODY).lower()), 1):
            self.row.update(id=i, digest=value)
            result = fetch_retain_streamed(self.row, self.cfg, self.client)
            self.assertEqual(result["path"].read_bytes(), BODY)

    def test_media_publication_checks_time_and_body(self):
        self.client.mime = "image/png"
        self.client.data = b"\x89PNG\r\n\x1a\n" + bytes(64)
        self.row.update(original_url="http://example.test/a.png", extension=".png")
        path = self.root / "a.png"
        with self.assertRaises(PayloadDigestMismatch):
            fetch_media(self.row, self.cfg, self.client, path)
        self.assert_unpublished()
        self.row["digest"] = cdx(self.client.data)
        self.client.timestamp = OTHER
        with self.assertRaises(ReplayTimestampMismatch):
            fetch_media(self.row, self.cfg, self.client, path)
        self.assert_unpublished()
        self.client.timestamp = TIME
        fetch_media(self.row, self.cfg, self.client, path)
        self.assertEqual(path.read_bytes(), self.client.data)

    def test_receipt_cannot_override_conflicting_proof(self):
        path = self.root / "page.txt"
        path.write_bytes(BODY)
        sha = hashlib.sha256(BODY).hexdigest()
        for timestamp, expected in ((TIME, "receipt"), (OTHER, None)):
            write_receipt(path, self.row, dict(bytes_saved=len(BODY), content_hash=sha,
                          final_url=replay_url(timestamp, self.row["original_url"])))
            self.assertEqual((prove_file(path, self.row) or {}).get("source"), expected)
            self.assertIsNone(prove_file(path, dict(self.row, digest=cdx(b"wrong"))))
        legacy = prove_file(path, dict(self.row, digest=cdx(b"wrong")),
                            expected_hash=sha, expected_size=len(BODY))
        self.assertEqual(legacy["source"], "database")

    def test_sync_failure_keeps_original_errno_and_stage(self):
        with patch("archive_scout.downloads.downloader.os.fsync", side_effect=OSError(28, "full")):
            with self.assertRaises(OSError) as error:
                fetch_retain_streamed(self.row, self.cfg, self.client)
        self.assertEqual((error.exception.errno, error.exception.scout_file_stage), (28, "fsync"))
        self.assert_unpublished()

    def test_timing_coverage_counts_rejections(self):
        events = []
        diag = AcquisitionDiagnostics(self.root, events.append)
        self.addCleanup(diag.close)
        diag.response(dict(status=200, backend_elapsed_seconds=.25))
        diag.response(dict(status=200, validation_rejected=True))
        diag.summary(0, force=True)
        # The health sample is persisted rather than printed to activity.
        self.assertEqual(events, [])
        payload = json.loads((diag.summary_path / 'latest.json').read_text(encoding='utf-8'))
        self.assertEqual(sum(payload['response_counts'].values()), 2)
        self.assertEqual(payload['timing_sample_counts']['backend_elapsed_seconds'], 1)
        self.assertEqual(sum(payload['validation_rejected_response_counts'].values()), 1)
        self.assertEqual(payload['avg_backend_elapsed_seconds'], .25)

    def test_url_time_lookup_still_indexed_and_existing_index_preserved(self):
        db = open_database(self.root)
        try:
            indexes = {r[1] for r in db.execute("PRAGMA index_list(captures)")}
            self.assertNotIn("captures_original_idx", indexes)
            plan = db.execute("EXPLAIN QUERY PLAN SELECT id FROM captures WHERE original_url=? "
                              "ORDER BY timestamp", ("http://example.test/page",)).fetchall()
            self.assertIn("SEARCH captures", plan[0][3])
            self.assertFalse(any("TEMP B-TREE" in r[3] for r in plan))
            db.execute("CREATE INDEX captures_original_idx ON captures(original_url, timestamp)")
            db.commit()
        finally:
            db.close()
        db = open_database(self.root)
        try:
            self.assertIn("captures_original_idx", {r[1] for r in db.execute("PRAGMA index_list(captures)")})
        finally:
            db.close()

    def test_backends_compare_decoded_payload_and_preserve_retry_proof(self):
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                data = gzip.compress(BODY) if self.path == "/gzip" else BODY
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.send_header("Content-Length", str(len(data)))
                if self.path == "/gzip":
                    self.send_header("Content-Encoding", "gzip")
                self.end_headers()
                self.wfile.write(data)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.addCleanup(server.server_close)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        for backend in ["httpx", "urllib3"] + (["curl"] if shutil.which("curl") else []):
            client = HttpClient(FixedRateLimiter(0), 1, 4, "test", threading.Event(),
                                network_backend=backend, trust_environment=False)
            self.addCleanup(client.close)
            for encoding in ("plain", "gzip"):
                url = f"http://127.0.0.1:{server.server_port}/{encoding}"
                with self.subTest(backend=backend, encoding=encoding), patch(
                        "archive_scout.downloads.downloader.replay_url", return_value=url):
                    for variant in ("", "identity", "alternate"):
                        self.row.update(id=self.row["id"] + 1, replay_retry_variant=variant,
                                        digest=cdx(b"wrong"))
                        with self.assertRaises(AlternateReplayUnverified if variant else PayloadDigestMismatch):
                            fetch_retain_streamed(self.row, self.cfg, client)
                        self.row["digest"] = cdx(BODY)
                        result = fetch_retain_streamed(self.row, self.cfg, client)
                        self.assertEqual(result["path"].read_bytes(), BODY)
