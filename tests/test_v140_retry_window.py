import sqlite3
import unittest

from archive_scout.downloads.schedule import RetryWindow


class RetryCursor(unittest.TestCase):
    def setUp(self):
        self.db = db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.executescript("""
            CREATE TABLE captures(id INTEGER PRIMARY KEY,state,query_signature,timestamp,target_id);
            CREATE TABLE text_retry_schedule(capture_id INTEGER PRIMARY KEY,next_eligible_at REAL);
            CREATE INDEX text_retry_due_idx ON text_retry_schedule(next_eligible_at,capture_id);
            CREATE TABLE capture_routing(capture_id,routing);
            CREATE TABLE errors(capture_id,operation,retryable,resolved,ignored);
            CREATE INDEX errors_capture_lookup_idx ON errors(capture_id);
            CREATE TABLE targets(id,pattern);
            CREATE TABLE archive_scout_download_scopes(pattern,signature,start,end);
            CREATE TABLE archive_scout_download_queue(id);
            CREATE TABLE capture_target_membership(capture_id,target_id);
            INSERT INTO targets VALUES(1,'example.com');
            INSERT INTO archive_scout_download_scopes VALUES('example.com','a',0,10);
            INSERT INTO captures VALUES(1,'error','b',1,1),(2,'error','a',1,1),(3,'error','a',1,1);
            INSERT INTO text_retry_schedule VALUES(1,2),(2,3),(3,4);
            INSERT INTO errors SELECT id,'download',1,0,0 FROM captures;
        """)

    def test_wrap_and_revalidation(self):
        w = RetryWindow(2)
        db = self.db
        w.fill(db, 10)
        self.assertFalse(db.in_transaction)
        with db:
            db.execute("UPDATE text_retry_schedule SET next_eligible_at=22 WHERE capture_id=2")
            self.assertIsNone(w.claim(db, 10))
            db.execute("UPDATE text_retry_schedule SET next_eligible_at=1 WHERE capture_id=1")
        w.fill(db, 10)
        with db:
            db.execute("UPDATE archive_scout_download_scopes SET signature='b'")
            self.assertIsNone(w.claim(db, 10))
        w.fill(db, 10)
        with db:
            db.execute("BEGIN IMMEDIATE")
            self.assertEqual(1, w.claim(db, 10)[0])

    def test_empty_and_busy(self):
        w = RetryWindow()
        w.fill(self.db, 1)
        self.assertFalse(w.ready)
        w.fill(self.db, 10)
        with self.db:
            self.db.execute("INSERT INTO archive_scout_download_queue VALUES(2)")
            self.db.execute("UPDATE captures SET state='downloaded' WHERE id=3")
            self.assertIsNone(w.claim(self.db, 10))
            self.assertIsNone(w.claim(self.db, 10))
