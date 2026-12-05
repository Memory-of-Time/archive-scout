import io
import json
import os
import subprocess
import sys
from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.parse import parse_qsl, urlsplit

from archive_scout.cdx.client import CDXRows, MalformedCDXResponse, PermanentRequestError, TransientRequestError
from archive_scout.cdx.media_discovery import run_media_discovery
from archive_scout.cdx.media_formats import matches_media
from archive_scout.cli import EXIT_INCOMPLETE, cli_main
from archive_scout.config import MediaConfig, ProjectConfig
from archive_scout.cdx.indexer import PendingWindow
from archive_scout.downloads.rate_limit import SharedHostGate
from archive_scout.events import Stopped
from archive_scout.media.indexer import _request_media_resume


def row(stamp, path, mime, status="200", host="video.example.test"):
    return stamp, f"https://{host}/{path}", mime, status, "-", "80"


class MediaDiscoveryTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.domains = self.root / "domain list.txt"
        self.domains.write_text("*.example.test/*\n", encoding="utf-8")
        self.output = self.root / "output"

    def test_live_http_fixture_visits_each_year_and_confirms_every_terminal_page(self):
        requests = []
        unexpected = []

        class Archive(BaseHTTPRequestHandler):
            def do_GET(self):
                url = urlsplit(self.path)
                args = dict(parse_qsl(url.query))
                if url.path != "/cdx":
                    unexpected.append(url.path)
                    self.send_error(400)
                    return
                requests.append(args)
                year = args["from"][:4]
                resume = args.get("resumeKey")
                if year == "1996" and not resume:
                    rows = [row("19961231235959", "old%2eMOV?size=large", "text/plain")]
                    cursor = "second-page"
                elif year == "1996":
                    rows = [row("19961231235959", "id/2", "video/quicktime")]
                    cursor = None
                elif year == "1997":
                    rows = [row("19970501000000", "camera.ARW", "image/x-sony-arw"),
                            row("19970501000000", "audio.mp4", "audio/mp4"),
                            row("19970501000000", "missing.avi", "text/html", "404")]
                    cursor = None
                else:
                    rows = [row("19980101000000", "id/2", "video/mp4")]
                    cursor = None
                header = args["fl"].split(",")
                payload = [header]
                for stamp, original, mime, status, digest, size in rows:
                    record = dict(timestamp=stamp, original=original, mimetype=mime,
                                  statuscode=status, digest=digest, length=size, urlkey="test")
                    payload.append([record[field] for field in header])
                if cursor:
                    payload.extend([[], [cursor]])
                data = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *_args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Archive)
        self.addCleanup(server.server_close)
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        self.addCleanup(server.shutdown)
        endpoint = f"http://127.0.0.1:{server.server_port}/cdx"
        with patch("archive_scout.constants.CDX_URL", endpoint):
            paths, counts = run_media_discovery(
                self.domains, self.output, "videos", "19961231", "19980101", requests_per_second=8,
            )
        self.assertTrue(counts["complete_scope"])
        self.assertEqual(counts["complete"], 1)
        self.assertEqual(paths["urls"].read_text().splitlines(), [
            "https://video.example.test/id/2", "https://video.example.test/old%2eMOV?size=large",
        ])
        self.assertEqual(unexpected, [])
        self.assertEqual([(query["from"], query["to"], query.get("resumeKey")) for query in requests], [
            ("19961231000000", "19961231235959", None),
            ("19961231000000", "19961231235959", "second-page"),
            ("19961231000000", "19961231235959", "second-page"),
            ("19970101000000", "19971231235959", None),
            ("19970101000000", "19971231235959", None),
            ("19980101000000", "19980101235959", None),
            ("19980101000000", "19980101235959", None),
        ])
        self.assertTrue(all(query["matchType"] == "domain" and "collapse" not in query and
                            query["showResumeKey"] == "true" for query in requests))

    def test_stop_retains_urls_and_resumes_only_the_unfinished_year_and_cursor(self):
        alias = self.root / "alias"
        alias.mkdir()
        output = alias / ".." / self.output.name
        stop = threading.Event()
        calls = []

        def interrupted(_cfg, _client, _domain, window, _extensions, **_kwargs):
            calls.append((window.start, window.resume_key))
            if window.start.startswith("2002"):
                stop.set()
                return [row(window.start, "part.mov", "video/quicktime")], False, "pending"
            return [row(window.start, "finished.mpg", "video/mpeg")], True, None

        with patch("archive_scout.cdx.media_discovery._request_media_resume", interrupted):
            with self.assertRaises(Stopped):
                run_media_discovery(self.domains, output, "videos", "2001", "2003", stop_event=stop)
        existing, = output.glob("*/indexed_urls.txt")
        self.assertEqual(len(existing.read_text().splitlines()), 2)

        def recovered(_cfg, _client, _domain, window, _extensions, **_kwargs):
            calls.append((window.start, window.resume_key))
            return [row(window.start, "last.wmv", "text/plain")], True, None

        with patch("archive_scout.cdx.media_discovery._request_media_resume", recovered):
            paths, counts = run_media_discovery(self.domains, output, "videos", "2001", "2003")
        self.assertTrue(paths["urls"].samefile(existing))
        self.assertEqual(counts["matches"], 3)
        self.assertEqual(calls, [("20010101000000", None), ("20020101000000", None),
                                 ("20020101000000", "pending"), ("20030101000000", None)])

    def test_transient_connection_recovers_and_policy_exclusion_stays_incomplete(self):
        self.domains.write_text("*.example.test/*\n*.excluded.test/*\n", encoding="utf-8")
        visits = []

        def respond(_cfg, _client, domain, window, _extensions, **_kwargs):
            visits.append(domain)
            if domain == "excluded.test":
                raise PermanentRequestError("Excluded", status=403, category="wayback_excluded")
            if visits.count(domain) == 1:
                raise TransientRequestError("Connection refused", connection_failed=True)
            return [row(window.start, "picture.heic", "image/heic", host=domain)], True, None

        with patch("archive_scout.cdx.media_discovery._request_media_resume", respond):
            paths, counts = run_media_discovery(self.domains, self.output, "images", "2026", "2026")
        self.assertFalse(counts["complete_scope"])
        self.assertEqual(visits.count("example.test"), 2)
        self.assertEqual(counts["blocked"], 1)
        self.assertIn("excluded.test\tblocked\t2026", paths["deferred"].read_text())
        self.assertEqual(paths["urls"].read_text().splitlines(), ["https://example.test/picture.heic"])

    def test_rejects_bare_hosts_before_the_first_request(self):
        self.domains.write_text("*.example.test/*\nother.test\n", encoding="utf-8")
        with patch("archive_scout.cdx.media_discovery.HttpClient") as client:
            with self.assertRaisesRegex(ValueError, r"Use one \*\.example\.com/\*"):
                run_media_discovery(self.domains, self.output, "videos", "2026", "2026")
        client.assert_not_called()

    def test_failed_year_does_not_hide_later_years_and_resumes_its_exact_cursor(self):
        visited = []

        def first_pass(_cfg, _client, _domain, window, _extensions, **_kwargs):
            year = window.start[:4]
            visited.append((year, window.resume_key))
            if year == "2001" and window.resume_key:
                raise PermanentRequestError("Query rejected", status=400)
            if year == "2001":
                return [row(window.start, "one.avi", "video/x-msvideo")], False, "first-year-cursor"
            return [row(window.start, "two.mov", "video/quicktime")], True, None

        with patch("archive_scout.cdx.media_discovery._request_media_resume", first_pass):
            paths, counts = run_media_discovery(self.domains, self.output, "videos", "2001", "2002")
        self.assertFalse(counts["complete_scope"])
        self.assertEqual(visited, [("2001", None), ("2001", "first-year-cursor"), ("2002", None)])
        self.assertIn("example.test\tdeferred\t2001", paths["deferred"].read_text())

        def resumed(_cfg, _client, _domain, window, _extensions, **_kwargs):
            visited.append((window.start[:4], window.resume_key))
            return [row(window.start, "remaining.avi", "video/x-msvideo")], True, None

        with patch("archive_scout.cdx.media_discovery._request_media_resume", resumed):
            _, counts = run_media_discovery(self.domains, self.output, "videos", "2001", "2002")
        self.assertTrue(counts["complete_scope"])
        self.assertEqual(counts["matches"], 3)
        self.assertEqual(visited[-1], ("2001", "first-year-cursor"))
        self.assertEqual(len(visited), 4)

    def test_cooldown_survives_stop_and_a_fresh_network_client(self):
        stop = threading.Event()
        signals = []

        def paused(*_args, **_kwargs):
            signals.append(time.monotonic())
            stop.set()
            raise TransientRequestError("HTTP 503", status=503)

        with (patch("archive_scout.cdx.media_discovery.shared_host_gate", return_value=SharedHostGate(1, 1)),
              patch("archive_scout.cdx.media_discovery._request_media_resume", paused)):
            with self.assertRaises(Stopped):
                run_media_discovery(self.domains, self.output, "videos", "2026", "2026", stop_event=stop)

        def recovered(_cfg, _client, _domain, window, _extensions, **_kwargs):
            signals.append(time.monotonic())
            return [row(window.start, "clip.mp4", "video/mp4")], True, None

        with (patch("archive_scout.cdx.media_discovery.shared_host_gate", return_value=SharedHostGate(1, 1)),
              patch("archive_scout.cdx.media_discovery._request_media_resume", recovered)):
            _, counts = run_media_discovery(self.domains, self.output, "videos", "2026", "2026")
        self.assertGreaterEqual(signals[1] - signals[0], 1.0)
        self.assertTrue(counts["complete_scope"])

    def test_full_page_without_a_provable_cursor_does_not_complete(self):
        stamp = "20010101000000"
        page_rows = [row(stamp, "one.mp4", "video/mp4"), row(stamp, "two.mp4", "video/mp4")]
        config = ProjectConfig(self.root, [], [], cdx_match_type="domain", cdx_filters=[],
                               media=MediaConfig(snapshot_strategy="all"))
        window = PendingWindow(stamp, "20011231235959", resume_key="saved", page_size=2)
        with (patch("archive_scout.media.indexer.request_cdx_rows", return_value=CDXRows(page_rows)),
              patch("archive_scout.media.indexer.request_cdx_json_rows", return_value=CDXRows(page_rows[:1]))):
            with self.assertRaisesRegex(MalformedCDXResponse, "no verifiable continuation"):
                _request_media_resume(config, object(), "example.test", window, [])
        self.assertEqual(window.resume_key, "saved")

    def test_cli_keeps_incomplete_status_and_machine_readable_output(self):
        with patch("archive_scout.cdx.media_discovery.run_media_discovery",
                   return_value=({"urls": self.output}, {"matches": 2, "complete_scope": False})) as run:
            with redirect_stdout(io.StringIO()) as stdout:
                code = cli_main(["discover-urls", str(self.domains), "--output-dir", str(self.root),
                                 "--media", "images", "--format", "json"])
        self.assertEqual(code, EXIT_INCOMPLETE)
        self.assertEqual(json.loads(stdout.getvalue())["status"], "incomplete")
        self.assertEqual(run.call_args.args[2:5], ("images", "1996", None))

    def test_format_metadata_and_url_suffixes_are_complementary(self):
        for url, mime, kind in (
            ("https://example.test/file", "image/jxl", "images"),
            ("https://example.test/file.ARW", "application/octet-stream", "images"),
            ("https://example.test/file.svgz", "-", "images"),
            ("https://example.test/download.php?name=file%2eMOV&x=1", "text/plain", "videos"),
            ("https://example.test/player/id", "video/vnd.radgamettools.bink", "videos"),
            ("https://example.test/clip.MXF", "application/octet-stream", "videos"),
        ):
            with self.subTest(url=url):
                self.assertTrue(matches_media(url, mime, kind))
        self.assertFalse(matches_media("https://example.test/stream.m3u8", "video/mp4", "videos"))
        self.assertFalse(matches_media("https://example.test/code.ts", "text/plain", "videos"))
        self.assertFalse(matches_media("https://example.test/audio.mp4", "audio/mp4", "videos"))

    def test_native_dialog_browses_and_selects_media_type(self):
        # Tk objects must be collected in their creating thread. Isolate this
        # GUI check from the CDX worker threads in the rest of the suite.
        marker = "ARCHIVE_SCOUT_TEST_MEDIA_DIALOG_CHILD"
        if os.environ.get(marker) != "1":
            result = subprocess.run([
                sys.executable, "-m", "unittest", "-v",
                "tests.unit.test_v133_media_discovery.MediaDiscoveryTests.test_native_dialog_browses_and_selects_media_type",
            ], env={**os.environ, marker: "1"}, capture_output=True, text=True, timeout=20)
            output = result.stdout + result.stderr
            self.assertEqual(result.returncode, 0, output)
            if "skipped 'Tk display unavailable" in output:
                self.skipTest("Tk display unavailable")
            return
        import tkinter as tk
        from archive_scout.ui.media_discovery_dialog import MediaDiscoveryDialog

        try:
            root = tk.Tk()
        except tk.TclError as exc:
            self.skipTest(f"Tk display unavailable: {exc.args[0].splitlines()[0]}")
        self.addCleanup(root.destroy)
        root.withdraw()
        errors = []

        def select():
            dialog = next(child for child in root.winfo_children() if isinstance(child, MediaDiscoveryDialog))
            try:
                dialog.browse()
                dialog.kind.set("images")
                self.assertEqual(dialog.source.get(), str(self.domains))
                dialog.ok()
            except Exception as exc:
                errors.append(exc)
                dialog.cancel()

        with patch("archive_scout.ui.media_discovery_dialog.filedialog.askopenfilename",
                   return_value=str(self.domains)):
            root.after(100, select)
            dialog = MediaDiscoveryDialog(root, ("", "", "1996", "2026"))
        self.assertFalse(errors)
        self.assertEqual(dialog.result, (self.domains, "images", "1996", "2026"))
