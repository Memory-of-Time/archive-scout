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

    def read(self):
        return self.db.execute(
            "SELECT until_utc,level,lease_utc,reason,recovered_utc FROM cooldown WHERE id=1"
        ).fetchone()

    def pause(self, now, retry_after, reason, base, maximum):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            until, level, _, previous_reason, recovered = self.read()
            if recovered and now - recovered >= 300:
                level = 0
            # Retain the incident lineage in the existing reason field, even
            # after reopening. An old/unknown level or a hard control must
            # never become eligible for bare-503-only decay merely because
            # a subsequent bare response arrives.
            if reason == BARE_503_REASON and (retry_after or
                    (level and previous_reason != BARE_503_REASON)):
                reason = _MIXED_503_REASON
            # Responses already in flight belong to the same incident.
            if now >= until:
                level = min(12, level + 1)
            delay = retry_after if retry_after and retry_after > 0 else min(maximum, base * 2 ** max(0, level-1))
            until = max(until, now + max(1.0, delay))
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
            self.db.execute("UPDATE cooldown SET lease_utc=0 WHERE id=1 AND lease_utc=?", (lease,))

    def decay(self, expected):
        """CAS one level of a recovered, wholly bare-503 incident.

        The expected recovery epoch and level fence concurrent windows, new
        incidents and lease holders. Old clients can read/write this schema;
        an old client clearing the reason simply disables this optimization.
        No active deadline, lease or recovery timestamp is changed.
        """
        until, level, lease, reason, recovered = expected
        if until or lease or level <= 0 or reason != BARE_503_REASON or not recovered:
            return False
        return bool(self.db.execute("""UPDATE cooldown SET level=level-1 WHERE id=1
            AND until_utc=0 AND lease_utc=0 AND level=? AND reason=? AND recovered_utc=?""",
            (level, reason, recovered)).rowcount)

    def close(self):
        self.db.close()
