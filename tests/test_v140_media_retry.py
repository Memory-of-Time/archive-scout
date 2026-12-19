import sqlite3
import unittest

from archive_scout.media.recovery import _legacy_sql


class LegacyRetry(unittest.TestCase):
    def test_deterministic_eligible_error(self):
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.executescript("""
            CREATE TABLE errors(id INTEGER PRIMARY KEY,media_capture_id,category,http_status,
                retryable,resolved,ignored,last_seen);
            CREATE INDEX errors_media_lookup_idx ON errors(media_capture_id,category);
            CREATE INDEX broad ON errors(resolved,ignored,retryable);
            CREATE TABLE media_captures(id INTEGER PRIMARY KEY,query_signature,state);
            CREATE TABLE media_retry_schedule(media_capture_id);
            CREATE TABLE media_retry_decisions(media_capture_id);
            INSERT INTO media_captures VALUES(1,'a','error'),(2,'b','error'),(3,'a','downloaded');
            INSERT INTO errors VALUES(1,1,'old',502,1,0,0,1),(2,1,'tie',500,1,0,0,2),
                (3,1,'chosen',503,1,0,0,2),(4,1,'ignored',404,1,0,1,4),
                (5,1,'resolved',504,1,1,0,5),(6,1,'terminal',403,0,0,0,6),
                (7,2,'wrong scope',502,1,0,0,7),(8,3,'saved',503,1,0,0,8);
        """)
        query = _legacy_sql('?')
        for _ in range(2):
            self.assertEqual(db.execute(query, (0, "a")).fetchall(), [(1, "chosen", 503)])
            plan = list(db.execute("EXPLAIN QUERY PLAN " + query, (0, "a")))
            self.assertIn("errors_media_lookup_idx", str(plan))
            db.execute("ANALYZE")
