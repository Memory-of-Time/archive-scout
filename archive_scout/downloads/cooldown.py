"""Small per-user Wayback cooldown journal. No project data or request URLs."""
from __future__ import annotations

import os
import sqlite3
from pathlib import Path


BARE_503_REASON = "HTTP 503 across replay requests"
_MIXED_503_REASON = BARE_503_REASON + " (non-bare escalation history)"


class CooldownStore:
    """Accessed under the host gate lock. SQLite serializes competing processes."""

    def __init__(self, path=None):
        if path is None:
            home = Path(os.environ.get("LOCALAPPDATA") or
                        os.environ.get("XDG_STATE_HOME") or Path.home() / ".local" / "state")
            path = home / "ArchiveScout" / "wayback-cooldown.sqlite3"
        if path != ":memory:":
            path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path, timeout=5, check_same_thread=False, isolation_level=None)
        self.db.execute("""CREATE TABLE IF NOT EXISTS cooldown(
            id INTEGER PRIMARY KEY CHECK(id=1), until_utc REAL, level INTEGER,
            lease_utc REAL, reason TEXT, recovered_utc REAL)""")
        self.db.execute("INSERT OR IGNORE INTO cooldown VALUES(1,0,0,0,'',0)")

        # Only the legacy bare-only lineage is unambiguous. Preserve mixed,
        # unknown, leased and explicit provider deadlines, including long ones.
        self.db.execute("""UPDATE cooldown SET until_utc=0,level=0,reason=''
            WHERE id=1 AND reason=? AND level BETWEEN 1 AND 12
            AND lease_utc=0 AND recovered_utc=0 AND until_utc>0""", (BARE_503_REASON,))

    def read(self):
        return self.db.execute(
            "SELECT until_utc,level,lease_utc,reason,recovered_utc FROM cooldown WHERE id=1"
        ).fetchone()

    def pause(self, now, retry_after, reason, base, maximum):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            until, _, _, previous, _ = self.read()
            delay = retry_after if retry_after is not None and retry_after > 0 else base
            end = now + max(1.0, delay)
            if reason == BARE_503_REASON and retry_after is not None:
                reason = _MIXED_503_REASON
            if until > end:
                reason = previous
            until = max(until, end)
            level = 1
            self.db.execute("""UPDATE cooldown SET until_utc=?,level=?,lease_utc=0,
                reason=?,recovered_utc=0 WHERE id=1""", (until, level, reason))
        return self.read()

    def claim(self, now, until):
        # Expiry lets another process recover if the probe owner crashes.
        lease = now + 300
        changed = self.db.execute("""UPDATE cooldown SET lease_utc=? WHERE id=1
            AND until_utc=? AND until_utc>0 AND until_utc<=? AND lease_utc<=?""",
            (lease, until, now, now)).rowcount
        return lease if changed else 0

    def finish(self, lease, recovered, now):
        if recovered:
            self.db.execute("""UPDATE cooldown SET until_utc=0,lease_utc=0,recovered_utc=?
                WHERE id=1 AND lease_utc=?""", (now, lease))
        else:
            # One failed probe buys one fixed quiet period across processes.
            self.db.execute("""UPDATE cooldown SET lease_utc=0,until_utc=MAX(until_utc,?)
                WHERE id=1 AND lease_utc=?""", (now + 30, lease))

    def close(self):
        self.db.close()
