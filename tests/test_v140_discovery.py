import errno
import io
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from archive_scout.cdx import media_discovery as discovery
from archive_scout.cdx.client import MalformedCDXResponse
from archive_scout.cdx.media_formats import matches_media
from archive_scout.cdx.media_pages import FIELDS, check_width, request, collect
from archive_scout.cdx.media_stream import Stream, write_all

START, END = "19960101000000", "20151231235959"
ROW = ["com,example)/v", "20010911090000", "http://example.com/V.WMV?a=A", "text/plain", "200"]


class Pages(unittest.TestCase):
    def test_mime_or_filename(self):
        for path, mime, expected in [
                ("file.WMV", "text/plain", True), ("stream", "video/mp4", True),
                ("a.JPG", "video/mp4", True), ("a.wmv", "image/png", True),
                ("a.asf", "audio/x-ms-wma", False), ("a.asf", "-", True),
                ("watch?file=foo%2Ewmv", "text/html", True), ("index?q=a.wmv", "-", False),
                ("a.asx", "video/wmv", False), ("clip.ts", "text/typescript", False),
                ("a.wmv", "application/vnd.apple.mpegurl", False)]:
            with self.subTest(path=path):
                self.assertEqual(matches_media("ftp://example.com/"+path, mime, "videos"), expected)
        self.assertTrue(matches_media("https://example.com/x.JPG", "-", "images"))

    def test_dense_alignment(self):
        rows = [[i // 2, "t", str(i)] for i in range(36)]

        def fetch(width, page):
            width = min(cap, width)
            if page is None:
                return (36 + width - 1) // width
            return rows[page*width:(page+1)*width], ""

        cap = 50
        for size in (10, 25):
            self.assertEqual(check_width(fetch, size)["ties"], 18)
        cap = 10
        with self.assertRaises(MalformedCDXResponse):
            check_width(fetch, 25)
        with self.assertRaises(MalformedCDXResponse):
            check_width(lambda w, p: fetch(w, p) if p is None else ([], ""), 10)
        with patch("archive_scout.cdx.media_pages.request", side_effect=[36, 4]):
            with self.assertRaises(MalformedCDXResponse):
                collect(None, {"domain": "example.com", "blocks": None}, START, END, "videos", 25)

    def test_framing(self):
        for code, raw in [(504, b"[]"), (200, b""), (200, b"null"), (200, b"{}"),
                          (200, b"[[]]"), (200, json.dumps([FIELDS, ROW, [], ["cursor"]]).encode()),
                          (200, json.dumps([FIELDS, ROW[:2]]).encode()),
                          (200, json.dumps([FIELDS, [*ROW[:2], "http://badexample.com/", "-", "200"]]).encode())]:
            client = Mock()
            client.get.return_value = {"status": code, "data": raw}
            with self.assertRaises(MalformedCDXResponse):
                request(client, "example.com", START, END, width=10, page=1)
            query = parse_qs(urlsplit(client.get.call_args.args[0]).query)
            self.assertFalse({"limit", "collapse", "filter", "resumeKey"} & query.keys())

    def test_public_entrypoint(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            source = root / "list.txt"
            source.write_text("*.example.com/*\n", encoding="utf8")
            lower = [*ROW[:2], ROW[2][:-1] + "a", *ROW[3:]]
            with patch.object(discovery, "HttpClient") as factory, patch.object(discovery, "shared_host_gate"):
                client = factory.return_value
                client.host_gate.remaining.return_value = 0
                client.get.side_effect = [
                    {"status": 200, "data": json.dumps(page).encode()} for page in
                    ([FIELDS, ROW, [], ["next"]], [FIELDS, ROW, lower])]
                for _ in range(2):
                    paths, counts = discovery.run_media_discovery(source, root, "videos", "1996", "2015")
                    self.assertTrue(counts["complete_scope"])
                    self.assertEqual(counts["matches"], 2)
                    self.assertEqual(paths["urls"].read_bytes(), (ROW[2]+"\n"+lower[2]+"\n").encode())
                    self.assertEqual(set(paths), {"urls"})
                self.assertEqual(client.get.call_count, 2)


class Durability(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.path = root / "indexed_urls.txt"
        self.db = sqlite3.connect(root / "state.db")
        self.addCleanup(self.db.close)
        self.stream = Stream(self.db, self.path, "a")
        self.addCleanup(lambda: self.stream.close())
        with self.db:
            self.db.execute("INSERT INTO domains(domain) VALUES ('example.com')")
        self.job = self.db.execute("SELECT * FROM domains").fetchone()

    def test_loop(self):
        class Short(io.BytesIO):
            def write(self, data):
                return super().write(data[:3])
        f = Short()
        write_all(f, b"0123456789")
        self.assertEqual(f.getvalue(), b"0123456789")
        with patch.object(f, "write", return_value=0), self.assertRaises(OSError):
            write_all(f, b"x")

    def test_mid_write_and_reopen(self):
        def fail(file, data):
            file.write(data[:3])
            raise OSError(errno.ENOSPC, "full")
        with patch("archive_scout.cdx.media_stream.write_all", fail), self.assertRaises(OSError):
            self.stream.commit(self.job, {"state": "done"}, b"abcdef\n")
        self.recover()

    def recover(self):
        self.stream.close()
        self.stream = Stream(self.db, self.path, "a")
        self.assertEqual(self.path.read_bytes(), b"")
        self.assertEqual(self.stream.check(), 0)
        self.stream.commit(self.job, {"state": "done"}, b"valid\n")
        self.assertEqual(self.stream.check(), 6)
        with self.assertRaises(ValueError):
            self.stream.commit(self.job, {}, b"stale\n")

    def test_failed_fsync(self):
        with patch("archive_scout.cdx.media_stream.sync", side_effect=OSError), self.assertRaises(OSError):
            self.stream.commit(self.job, {"state": "done"}, b"abc\n")
        self.recover()

    def test_sql_abort(self):
        self.db.execute("""CREATE TRIGGER deny BEFORE UPDATE ON domains
            BEGIN SELECT RAISE(ABORT, 'fault'); END""")
        with self.assertRaises(sqlite3.DatabaseError):
            self.stream.commit(self.job, {"state": "done"}, b"abc\n")
        self.db.execute("DROP TRIGGER deny")
        self.recover()

    def test_short_or_changed_output(self):
        self.stream.commit(self.job, {"state": "done"}, b"valid\n")
        self.stream.close()
        for data in (b"other\n", b"short"):
            self.path.write_bytes(data)
            with self.assertRaises(OSError):
                Stream(self.db, self.path, "a")
        self.path.unlink()
        with self.assertRaises(OSError):
            Stream(self.db, self.path, "a")

    def test_foreign_append(self):
        self.stream.commit(self.job, {"state": "done"}, b"")
        self.stream.close()
        self.path.write_bytes(b"unowned\n")
        with self.assertRaises(OSError):
            Stream(self.db, self.path, "a")
        self.assertEqual(self.path.read_bytes(), b"unowned\n")
