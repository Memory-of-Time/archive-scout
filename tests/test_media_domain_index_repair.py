"""Offline regressions for the media domain inventory repair."""
import gzip
import io
import json
from contextlib import redirect_stdout
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from archive_scout.cdx.client import (
    DecodedByteBudgetExceeded, MalformedCDXResponse, RateLimitDeferred,
    ResponseByteBudgetExceeded, TransientRequestError, decode_cdx_encoded_body,
)
from archive_scout.cdx.media_discovery import (
    DEFAULT_REQUESTS_PER_SECOND, FairQueue, MediaProgress, ROTATION,
    _failure, write_media_snapshot,
)
from archive_scout.cdx.media_pages import FIELDS, check_width, collect, request
from archive_scout.cdx.media_stream import Stream
from archive_scout.cli import cli_main

START, END = "19960101000000", "20151231235959"


def make_row(n):
    return [f"com,example)/{n:04d}", "20010101000000",
            f"https://example.com/{n:04d}.WMV?Case=A", "text/plain", "200"]


def reply(rows, cursor=""):
    payload = [FIELDS, *rows]
    if cursor:
        payload += [[], [cursor]]
    return {"status": 200, "data": json.dumps(payload).encode()}


class CheckpointTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.path = self.root / "indexed_urls.txt"
        self.db = sqlite3.connect(self.root / "state.db")
        self.addCleanup(self.db.close)
        self.stream = Stream(self.db, self.path, "v3-fixture")
        self.addCleanup(lambda: self.stream.close())
        self.db.execute("INSERT INTO domains(domain) VALUES ('example.com')")
        self.db.commit()
        self.gate = Mock()
        self.gate.remaining.return_value = 0.

    def job(self):
        return self.db.execute("SELECT * FROM domains WHERE domain='example.com'").fetchone()

    def test_fair_queue_seeks_and_excludes_active(self):
        self.db.executemany("INSERT INTO domains(domain) VALUES (?)",
                            ((f"d{i}.test",) for i in range(35524)))
        self.db.execute("UPDATE domains SET cursor='held',pos=1,due=10 WHERE id=3")
        self.db.execute("UPDATE domains SET reason='host_control',due=20 WHERE id=4")
        self.db.execute("UPDATE domains SET reason='future',due=999 WHERE id=5")
        self.db.commit()
        q = FairQueue(self.db)
        busy = set()
        for expected in (1, 3, 2, 4):
            job = q.take(busy, 100)
            self.assertEqual(job["id"], expected)
            busy.add(job["id"])
        # A future retry must never take a slot ahead of its due time.
        self.assertNotEqual(q.take(busy, 100)["id"], 5)
        for predicate, index in ROTATION:
            plan = self.db.execute(
                f"EXPLAIN QUERY PLAN SELECT * FROM domains INDEXED BY {index} "
                f"WHERE {predicate} AND due<=? ORDER BY due,id LIMIT ?", (100, 5)).fetchall()
            detail = " ".join(row[3] for row in plan)
            self.assertIn(index, detail)
            self.assertNotIn("TEMP B-TREE", detail)

    def test_typed_pressure_and_bounded_attempts(self):
        with patch("archive_scout.cdx.media_discovery.time.time", return_value=100.0):
            # Text mentioning a budget is not evidence of oversize.
            _failure(self.db, self.job(), MalformedCDXResponse("bad gzip or budget"), self.gate)
            self.assertEqual(self.job()["page_limit"], 5000)
            _failure(self.db, self.job(), ResponseByteBudgetExceeded("too large"), self.gate)
            self.assertEqual(self.job()["page_limit"], 2500)
            self.gate.remaining.return_value = 30.
            _failure(self.db, self.job(), TransientRequestError("read", read_timed_out=True), self.gate)
            self.assertEqual(self.job()["failures"], 3)
            self.assertEqual(self.job()["page_limit"], 2500)
            _failure(self.db, self.job(), TransientRequestError("read", read_timed_out=True), self.gate)
            self.assertEqual(self.job()["failures"], 4)
            self.assertEqual(self.job()["page_limit"], 1250)
            self.assertEqual(self.job()["state"], "deferred")
            self.assertGreaterEqual(self.job()["due"], 130.)

    def test_control_deadline_not_double_counted(self):
        with patch("archive_scout.cdx.media_discovery.time.time", return_value=100.0):
            _failure(self.db, self.job(), RateLimitDeferred("paused", waited=999,
                     not_before_epoch=108), self.gate)
        job = self.job()
        self.assertEqual(job["due"], 108)
        self.assertEqual(job["failures"], 0)
        self.assertEqual(job["state"], "pending")
        self.assertEqual(job["cursor"], "")

    def test_restore_limit_after_healthy_pages_and_resume(self):
        with self.db:
            self.db.execute("UPDATE domains SET page_limit=2")
        client = Mock()
        client.get.side_effect = [
            reply([make_row(0), make_row(1)], "first+% token"),
            reply([make_row(2), make_row(3)], "second&token"),
            reply([make_row(4), make_row(5), make_row(6)])
        ]
        for expected in (2, 4):
            job = self.job()
            changes, data = collect(client, job, START, END, "videos", None)
            self.assertEqual(changes["page_limit"], expected)
            self.stream.commit(job, changes, data)
            self.stream.close()
            self.stream = Stream(self.db, self.path, "v3-fixture")
        job = self.job()
        changes, data = collect(client, job, START, END, "videos", None)
        self.stream.commit(job, changes, data)
        requests = [parse_qs(urlsplit(call.args[0]).query) for call in client.get.call_args_list]
        self.assertEqual([q["limit"][0] for q in requests], ["2", "2", "4"])
        self.assertEqual([q.get("resumeKey", [""])[0] for q in requests],
                         ["", "first+% token", "second&token"])
        self.assertEqual(self.job()["state"], "done")
        self.assertEqual(self.path.read_text(encoding="utf-8").splitlines(),
                         [make_row(i)[2] for i in range(7)])

    def test_legacy_private_checkpoint_additive_migration(self):
        self.stream.close()
        with self.db:
            self.db.execute("UPDATE domains SET pos=1,cursor='legacy',page_limit=100")
            # Simulate the exact pre-repair private schema.
            self.db.execute("ALTER TABLE domains DROP COLUMN healthy_pages")
            self.db.execute("ALTER TABLE domains DROP COLUMN pressure_streak")
        self.stream = Stream(self.db, self.path, "v3-fixture")
        self.assertEqual(self.job()["cursor"], "legacy")
        self.assertEqual(self.job()["page_limit"], 100)
        self.assertEqual(self.job()["healthy_pages"], 0)
        self.assertEqual(self.stream.check(), 0)

    def test_restart_totals_and_manual_report(self):
        job = self.job()
        data = (make_row(1)[2] + "\n").encode()
        self.stream.commit(job, {"pos": 1, "cursor": "next", "lines": 1, "records": 5}, data)
        reports = []
        progress = MediaProgress(self.db, self.stream, reports.append, START, END, "videos", .75)
        progress.emit(force=True)
        snapshot = reports[-1].detail["media_snapshot"]
        self.assertEqual(snapshot["records"], 5)
        self.assertEqual(snapshot["session_rows"], 0)
        self.assertEqual(snapshot["continuing"], 1)
        self.assertEqual(snapshot["committed_offset"], len(data))
        self.assertFalse((self.root / "media_index_snapshot.json").exists())
        report = write_media_snapshot(snapshot)
        self.assertEqual(json.loads(report.read_text(encoding="utf8")), snapshot)
        self.assertEqual(self.path.read_bytes(), data)


class ReaderTests(unittest.TestCase):
    def test_invalid_gzip_differs_from_decoded_overflow(self):
        with self.assertRaises(DecodedByteBudgetExceeded):
            decode_cdx_encoded_body(gzip.compress(b"x"*100), 20)
        with self.assertRaises(MalformedCDXResponse) as result:
            decode_cdx_encoded_body(b"\x1f\x8b", 20)
        self.assertNotIsInstance(result.exception, DecodedByteBudgetExceeded)

    def test_final_url_not_allowed_to_drop_cursor(self):
        client = Mock()
        client.get.return_value = {"status": 200, "data": b"[]",
                                   "final_url": "https://web.archive.org/cdx/search/cdx"}
        with self.assertRaisesRegex(MalformedCDXResponse, "scope"):
            request(client, "example.com", START, END, cursor="opaque")

    def test_exact_limit_without_continuation_remains_unresolved(self):
        client = Mock()
        client.get.return_value = reply([make_row(0), make_row(1)])
        with self.assertRaisesRegex(MalformedCDXResponse, "Unproven terminal"):
            request(client, "example.com", START, END, limit=2)

    def test_hidden_width_clamp_and_sparse_spans(self):
        rows = [[make_row(i)] if i not in {2, 3, 4, 5} else [] for i in range(16)]
        def fetch(cap):
            def get(width, page):
                n = min(width, cap)
                if page is None:
                    return (len(rows)+n-1)//n
                return [row for block in rows[page*n:(page+1)*n] for row in block], ""
            return get
        self.assertEqual(check_width(fetch(9), 9)["pages"], 2)
        # Both width=8 and width=9 return 2 pages for 16 blocks.
        with self.assertRaisesRegex(MalformedCDXResponse, "boundary|length"):
            check_width(fetch(8), 9)


class Defaults(unittest.TestCase):
    def test_cli_media_and_legacy_rates(self):
        for flag, value, expected, target in (
                ("--media", "videos", 4/3, "archive_scout.cdx.media_discovery.run_media_discovery"),
                ("--url-filter", "x", 1., "archive_scout.cdx.discovery.run_fast_discovery")):
            with patch(target, return_value=({"urls": Path("out")}, {
                    "matches": 0, "complete_scope": True, "unfinished_domains": 0,
                    "deferred": 0, "limited": 0})) as run, redirect_stdout(io.StringIO()):
                self.assertEqual(cli_main(["discover-urls", "domains.txt", "--output-dir", "out",
                                           flag, value, "--format", "json"]), 0)
                self.assertAlmostEqual(run.call_args.kwargs["requests_per_second"], expected)
                cli_main(["discover-urls", "domains.txt", "--output-dir", "out", flag, value,
                          "--requests-per-second", "0.5", "--format", "json"])
                self.assertEqual(run.call_args.kwargs["requests_per_second"], .5)
        self.assertAlmostEqual(1 / DEFAULT_REQUESTS_PER_SECOND, .75)


if __name__ == "__main__":
    unittest.main()
