import io
import json
import os
import subprocess
import sys
from contextlib import contextmanager, redirect_stdout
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
from archive_scout.downloads.cooldown import CooldownStore
from archive_scout.cdx.media_pages import FIELDS
from archive_scout.events import Stopped
from archive_scout.media.indexer import _request_media_resume


def row(stamp, path, mime, status="200", host="video.example.test"):
    return [path, stamp, f"https://{host}/{path}", mime, status]


def reply(rows, cursor=None):
    payload = [FIELDS, *rows]
    if cursor:
        payload.extend([[], [cursor]])
    return {"status": 200, "data": json.dumps(payload).encode("utf-8")}


class MediaDiscoveryTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.domains = self.root / "domain list.txt"
        self.domains.write_text("*.example.test/*\n", encoding="utf-8")
        self.output = self.root / "output"

    @contextmanager
    def mock_client(self, respond, gate=None):
        gate = gate or SharedHostGate()
        with patch("archive_scout.cdx.media_discovery.HttpClient") as factory, \
                patch("archive_scout.cdx.media_discovery.shared_host_gate", return_value=gate):
            client = factory.return_value
            client.host_gate = gate

            def get(url, *_args):
                return respond(dict(parse_qsl(urlsplit(url).query)))

            client.get.side_effect = get
            yield client

    def test_live_http_fixture_visits_full_date_range_and_confirms_terminal_page(self):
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
                if not args.get("resumeKey"):
                    page = reply([
                        row("19970501000000", "audio.mp4", "audio/mp4"),
                        row("19970501000000", "camera.ARW", "image/x-sony-arw"),
                        row("19961231235959", "id/2", "video/quicktime"),
                    ], "second-page")
                else:
                    page = reply([
                        row("19980101000000", "id/2", "video/mp4"),
                        row("19970501000000", "missing.avi", "text/html", "404"),
                        row("19961231235959", "old%2eMOV?size=large", "text/plain"),
                    ])
                data = page["data"]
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
        with (patch("archive_scout.cdx.media_pages.CDX_URL", endpoint),
              patch("archive_scout.cdx.media_discovery.shared_host_gate", return_value=SharedHostGate())):
            paths, counts = run_media_discovery(
                self.domains, self.output, "videos", "19961231", "19980101", requests_per_second=8,
            )
        self.assertTrue(counts["complete_scope"])
        self.assertEqual(counts["complete"], 1)
        self.assertEqual(counts["records"], 6)
        self.assertEqual(counts["matches"], 2)
        self.assertFalse(counts["exhaustive_video_coverage_verified"])
        self.assertEqual(paths["urls"].read_text(encoding="utf-8").splitlines(), [
            "https://video.example.test/id/2", "https://video.example.test/old%2eMOV?size=large",
        ])
        self.assertEqual(unexpected, [])
        self.assertEqual([(q["from"], q["to"], q.get("resumeKey")) for q in requests], [
            ("19961231000000", "19980101235959", None),
            ("19961231000000", "19980101235959", "second-page"),
        ])
        self.assertTrue(all(q["matchType"] == "domain" and "collapse" not in q and
                            "filter" not in q and q["showResumeKey"] == "true" for q in requests))

    def test_stop_retains_committed_urls_and_exact_full_range_cursor(self):
        alias = self.root / "alias"
        alias.mkdir()
        output = alias / ".." / self.output.name
        stop = threading.Event()
        calls = []

        def interrupted(query):
            cursor = query.get("resumeKey")
            calls.append(cursor)
            self.assertEqual((query["from"], query["to"]), ("20010101000000", "20031231235959"))
            if cursor:
                stop.set()
                return reply([row("20020101000000", "part.mov", "video/quicktime")])
            return reply([row("20010101000000", "finished.mpg", "video/mpeg")], "pending")

        with self.mock_client(interrupted):
            with self.assertRaises(Stopped):
                run_media_discovery(self.domains, output, "videos", "2001", "2003", stop_event=stop)
        existing, = output.glob("*/indexed_urls.txt")
        self.assertEqual(existing.read_text(encoding="utf-8").splitlines(),
                         ["https://video.example.test/finished.mpg"])

        def recovered(query):
            calls.append(query.get("resumeKey"))
            return reply([row("20020101000000", "part.mov", "video/quicktime")])

        with self.mock_client(recovered) as client:
            paths, counts = run_media_discovery(self.domains, output, "videos", "2001", "2003")
            self.assertEqual(client.get.call_count, 1)
            run_media_discovery(self.domains, output, "videos", "2001", "2003")
            self.assertEqual(client.get.call_count, 1)
        self.assertTrue(paths["urls"].samefile(existing))
        self.assertTrue(counts["complete_scope"])
        self.assertEqual(counts["matches"], 2)
        self.assertEqual(calls, [None, "pending", "pending"])

    def test_transient_connection_recovers_and_policy_exclusion_stays_incomplete(self):
        self.domains.write_text("*.example.test/*\n*.excluded.test/*\n", encoding="utf-8")
        visits = []

        def respond(query):
            domain = query["url"]
            visits.append(domain)
            if domain == "excluded.test":
                raise PermanentRequestError("Excluded", status=403, category="wayback_excluded")
            if visits.count(domain) == 1:
                raise TransientRequestError("Connection refused", connection_failed=True)
            return reply([row("20260101000000", "picture.heic", "image/heic", host=domain)])

        with self.mock_client(respond):
            paths, counts = run_media_discovery(self.domains, self.output, "images", "2026", "2026")
        self.assertFalse(counts["complete_scope"])
        self.assertEqual(visits.count("example.test"), 2)
        self.assertEqual(counts["blocked"], 1)
        self.assertEqual(counts["unfinished_domains"], 1)
        self.assertEqual(paths["urls"].read_text(encoding="utf-8").splitlines(), ["https://example.test/picture.heic"])

    def test_rejects_bare_hosts_before_the_first_request(self):
        self.domains.write_text("*.example.test/*\nother.test\n", encoding="utf-8")
        with patch("archive_scout.cdx.media_discovery.HttpClient") as client:
            with self.assertRaisesRegex(ValueError, r"Use one \*\.example\.com/\*"):
                run_media_discovery(self.domains, self.output, "videos", "2026", "2026")
        client.assert_not_called()

    def test_failed_domain_does_not_hide_other_domains_and_resumes_exact_cursor(self):
        self.domains.write_text("*.example.test/*\n*.other.test/*\n", encoding="utf-8")
        visited = []

        def first_pass(query):
            domain, cursor = query["url"], query.get("resumeKey")
            visited.append((domain, cursor))
            if domain == "example.test" and cursor:
                raise PermanentRequestError("Query rejected", status=400)
            if domain == "example.test":
                return reply([row("20010101000000", "one.avi", "video/x-msvideo", host=domain)], "cursor")
            return reply([row("20020101000000", "two.mov", "video/quicktime", host=domain)])

        with self.mock_client(first_pass):
            paths, counts = run_media_discovery(self.domains, self.output, "videos", "2001", "2002")
        self.assertFalse(counts["complete_scope"])
        self.assertEqual(counts["complete"], 1)
        self.assertEqual(counts["deferred"], 1)
        self.assertCountEqual(visited, [("example.test", None), ("example.test", "cursor"), ("other.test", None)])
        self.assertEqual(counts["matches"], 2)

        def resumed(query):
            domain, cursor = query["url"], query.get("resumeKey")
            visited.append((domain, cursor))
            return reply([row("20020101000000", "remaining.avi", "video/x-msvideo", host=domain)])

        with self.mock_client(resumed):
            _, counts = run_media_discovery(self.domains, self.output, "videos", "2001", "2002")
        self.assertTrue(counts["complete_scope"])
        self.assertEqual(counts["matches"], 3)
        self.assertEqual(visited[-1], ("example.test", "cursor"))
        self.assertEqual(len(visited), 4)

    def test_cooldown_survives_stop_and_a_fresh_network_client(self):
        stop = threading.Event()
        signals = []
        store = CooldownStore(self.root / "cooldown.db")
        self.addCleanup(store.close)
        gate = SharedHostGate(1, 1, store=store)

        def paused(_query):
            signals.append(time.monotonic())
            gate.pause_for_rate_limit(1.0)
            stop.set()
            raise TransientRequestError("HTTP 503", status=503)

        with self.mock_client(paused, gate):
            with self.assertRaises(Stopped):
                run_media_discovery(self.domains, self.output, "videos", "2026", "2026", stop_event=stop)

        other_store = CooldownStore(self.root / "cooldown.db")
        self.addCleanup(other_store.close)
        other_gate = SharedHostGate(1, 1, store=other_store)

        def recovered(_query):
            probe = other_gate.acquire_request(threading.Event(), wait=False)
            self.assertIsNotNone(probe)
            self.assertTrue(probe.probe)
            other_gate.finish_request(probe, True)
            signals.append(time.monotonic())
            return reply([row("20260101000000", "clip.mp4", "video/mp4")])

        with self.mock_client(recovered, other_gate):
            _, counts = run_media_discovery(self.domains, self.output, "videos", "2026", "2026")
        self.assertGreaterEqual(signals[1] - signals[0], .95)
        self.assertTrue(counts["complete_scope"])

    def test_full_page_without_a_provable_cursor_does_not_complete(self):
        stamp = "20010101000000"
        page_rows = [(stamp, f"https://video.example.test/{name}.mp4", "video/mp4", "200", "-", "80")
                     for name in ("one", "two")]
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
                   return_value=({"urls": self.output}, {"matches": 2, "complete_scope": False, "unfinished_domains": 1})) as run:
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
