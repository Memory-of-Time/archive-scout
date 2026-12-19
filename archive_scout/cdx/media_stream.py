"""Single-owner append journal. At most one in-progress page is staged."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time

from .discovery import INPUT_SCHEMA
from .media_pages import PAGE_BYTES

# Predicates are shared with the scheduler so SQLite can prove partial-index use.
RETRY = "state='pending' AND (failures>0 OR reason<>'')"
FRESH = "state='pending' AND failures=0 AND reason='' AND pos=0 AND cursor='' AND blocks IS NULL"
CONTINUATION = "state='pending' AND failures=0 AND reason='' AND (pos<>0 OR cursor<>'' OR blocks IS NOT NULL)"

SCHEMA = INPUT_SCHEMA + """
CREATE TABLE IF NOT EXISTS domains(
    id INTEGER PRIMARY KEY, domain TEXT UNIQUE NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending', due REAL NOT NULL DEFAULT 0,
    failures INTEGER NOT NULL DEFAULT 0, reason TEXT NOT NULL DEFAULT '',
    generation INTEGER NOT NULL DEFAULT 0, page_limit INTEGER NOT NULL DEFAULT 5000, blocks INTEGER, pos INTEGER NOT NULL DEFAULT 0,
    cursor TEXT NOT NULL DEFAULT '', anchor TEXT NOT NULL DEFAULT '',
    stride INTEGER NOT NULL DEFAULT 1, travelled INTEGER NOT NULL DEFAULT 0, last_key TEXT NOT NULL DEFAULT '', last_ts TEXT NOT NULL DEFAULT '',
    carry TEXT NOT NULL DEFAULT '[]', digest TEXT NOT NULL DEFAULT '',
    lines INTEGER NOT NULL DEFAULT 0, records INTEGER NOT NULL DEFAULT 0, overflow INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS media_ready ON domains(state,due,id);
CREATE INDEX IF NOT EXISTS media_fresh_ready ON domains(due,id) WHERE """ + FRESH + """;
CREATE INDEX IF NOT EXISTS media_cont_ready ON domains(due,id) WHERE """ + CONTINUATION + """;
CREATE INDEX IF NOT EXISTS media_retry_ready ON domains(due,id) WHERE """ + RETRY + """;
CREATE TABLE IF NOT EXISTS stream(
    id INTEGER PRIMARY KEY CHECK(id=1), scope TEXT NOT NULL, identity TEXT NOT NULL,
    offset INTEGER NOT NULL, tail TEXT NOT NULL, intent BLOB
);
"""
TAIL = 4096


def write_all(handle, data):
    view = memoryview(data)
    while view:
        written = handle.write(view)
        if not written or written < 0 or written > len(view):
            raise OSError("Invalid or stalled indexed_urls.txt write")
        view = view[written:]


def sync(handle):
    handle.flush()
    os.fsync(handle.fileno())


def identity(stat):
    if not stat.st_ino or stat.st_nlink != 1:
        raise OSError("Output needs a unique file identity")
    return json.dumps([stat.st_dev, stat.st_ino])


def tail(handle, offset):
    size = min(TAIL, offset)
    handle.seek(offset - size)
    data = handle.read(size)
    if len(data) != size:
        raise OSError("Short committed output")
    return hashlib.sha256(data).hexdigest()


class Stream:
    def __init__(self, db, path, scope):
        self.db, self.path, self.scope = db, Path(path), scope
        db.row_factory = sqlite3.Row
        if db.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() != "wal":
            raise OSError("Media checkpoints require WAL")
        db.execute("PRAGMA synchronous=FULL")
        db.executescript(SCHEMA)
        # Additive migration of the private v3 checkpoint only. Older readers
        # ignore these columns, and the scope hash and committed frontier stay intact.
        columns = {row["name"] for row in db.execute("PRAGMA table_info(domains)")}
        with db:
            for column in ("healthy_pages", "pressure_streak"):
                if column not in columns:
                    db.execute(f"ALTER TABLE domains ADD COLUMN {column} INTEGER NOT NULL DEFAULT 0")
        saved = db.execute("SELECT * FROM stream WHERE id=1").fetchone()
        if self.path.is_symlink() or (saved and saved["scope"] != scope):
            raise OSError("Unexpected output path or media scope")
        if not saved and db.execute("SELECT 1 FROM domains LIMIT 1").fetchone():
            raise OSError("Missing media output identity")
        if not saved and self.path.exists():
            raise OSError("Unclaimed indexed_urls.txt found before checkpoint initialization. "
                          "Preserve or rename that file before restarting this scope.")
        self.file = self.path.open("r+b" if saved else "x+b", buffering=0)
        try:
            if not saved:
                sync(self.file)
                if os.name != "nt":
                    parent = os.open(self.path.parent, os.O_RDONLY)
                    try:
                        os.fsync(parent)
                    finally:
                        os.close(parent)
                with db:
                    db.execute("INSERT INTO stream VALUES(1,?,?,0,?,NULL)",
                               (scope, identity(os.fstat(self.file.fileno())), tail(self.file, 0)))
            self.check(recover=True)
        except BaseException:
            self.file.close()
            raise

    def close(self):
        self.file.close()

    def check(self, recover=False):
        row = self.db.execute("SELECT * FROM stream WHERE id=1").fetchone()
        stat = os.fstat(self.file.fileno())
        if (row is None or self.path.is_symlink() or row["scope"] != self.scope
                or row["identity"] != identity(stat) or row["identity"] != identity(self.path.stat())):
            raise OSError("Output replaced or checkpoint changed")
        offset = row["offset"]
        if stat.st_size < offset or tail(self.file, offset) != row["tail"]:
            raise OSError("Output shorter than checkpoint or committed tail modified")
        extra = stat.st_size - offset
        intent = row["intent"]
        if extra or intent is not None:
            if (not recover or intent is None or extra > len(intent) or len(intent) > PAGE_BYTES
                    or self.file.read(extra) != intent[:extra]):
                raise OSError("Unexplained output bytes; refusing to truncate")
            # Only the exact prefix of the single durable in-progress append.
            if extra:
                self.file.truncate(offset)
                sync(self.file)
            with self.db:
                self.db.execute("UPDATE stream SET intent=NULL WHERE id=1")
        return offset

    def commit(self, job, changes, data):
        if len(data) > PAGE_BYTES:
            raise OSError("Oversized output page")
        db = self.db
        expected = (job["id"], job["generation"])
        where = " WHERE id=? AND generation=? AND state='pending'"
        if not db.execute("SELECT 1 FROM domains" + where, expected).fetchone():
            raise ValueError("Stale domain result")
        offset = self.check()
        if data:
            with db:
                db.execute("UPDATE stream SET intent=? WHERE id=1", (data,))
            self.file.seek(offset)
            write_all(self.file, data)
            sync(self.file)
        end = offset + len(data)
        stat = os.fstat(self.file.fileno())
        if stat.st_size != end or identity(stat) != identity(self.path.stat()):
            raise OSError("Output changed while appending")
        checksum = tail(self.file, end)
        # Errors here abort this owner. On the next open, SQLite resolves the
        # transaction first, then check() reconciles the file against that row.
        updates = dict(due=time.time(), failures=0, reason="", pressure_streak=0)
        updates.update(changes)
        with db:
            sql = "UPDATE domains SET generation=generation+1," + ",".join(k+"=?" for k in updates)
            if db.execute(sql + where, (*updates.values(), *expected)).rowcount != 1:
                raise ValueError("Stale media page at commit")
            if db.execute("""UPDATE stream SET offset=?,tail=?,intent=NULL
                    WHERE id=1 AND offset=? AND scope=?""",
                    (end, checksum, offset, self.scope)).rowcount != 1:
                raise OSError("Media checkpoint changed during append")
