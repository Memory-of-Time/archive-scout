"""Persistent, restart-safe acquisition retry eligibility. All writes use the owner DB connection."""
from __future__ import annotations

import sqlite3
import time
from ..database.scope import scope_membership_predicate
from ..error_runs import active_error_run
from ..utils import utc_now


PERSISTENT_NETWORK_CATEGORIES = frozenset({
    'connection', 'connect_timeout', 'read_timeout', 'timeout', 'response_transfer',
    'connection_pool_timeout', 'replay_deadline', 'replay_interrupted', 'rate_limit', 'http_server_error',
})


# Alternate and identity replay are the two materially different recovery
# representations. Never confuse their failures with transport outages.
REPRESENTATION_FAILURES = frozenset({
    'incomplete_representation', 'payload_digest_mismatch', 'content_encoding_mismatch',
    'identity_replay_unverified', 'alternate_replay_unverified', 'replay_timestamp_mismatch',
})
REPRESENTATION_ATTEMPT_LIMIT = 3
REPRESENTATION_HOLD = 'failed_nonretryable:representation_hold'


def automatic_retry_allowed(capture_id='c.id'):
    return f"""NOT EXISTS (SELECT 1 FROM capture_routing decision
        WHERE decision.capture_id={capture_id} AND
        (decision.routing IN ('failed_nonretryable','failed_redirect_policy')
         OR decision.routing GLOB 'failed_nonretryable:*'
         OR decision.routing GLOB 'failed_size_limit:*'))"""


def selected_retry_allowed(capture_id='c.id', *, config=None):
    # An explicit category recheck must not revive an unrelated latest hold.
    by_id = config is None or bool(config.retry_capture_ids)
    categories = set(config.retry_error_categories) if config is not None else set()
    allowed = []
    if by_id or 'missing_capture' in categories:
        allowed.append("selected.routing='failed_nonretryable:missing_capture'")
    if by_id or 'oversized_response' in categories:
        allowed.append("selected.routing='failed_nonretryable:oversized_response'")
        allowed.append("selected.routing GLOB 'failed_size_limit:*'")
    if by_id or categories & REPRESENTATION_FAILURES:
        allowed.append("selected.routing='failed_nonretryable:representation_hold'")
    automatic = automatic_retry_allowed(capture_id)
    if not allowed:
        return automatic
    return f"""({automatic} OR EXISTS (
        SELECT 1 FROM capture_routing selected WHERE selected.capture_id={capture_id}
        AND ({' OR '.join(allowed)})))"""


def restore_increased_size_limit(database, config, *, prepared_scope=False):
    from .downloader import _populate_download_scopes
    from ..database.scope import scope_membership_predicate
    if not prepared_scope:
        _populate_download_scopes(database, config)
    scope = scope_membership_predicate("archive_scout_download_scopes")
    eligible = """r.routing GLOB 'failed_size_limit:*'
        AND CAST(SUBSTR(r.routing,LENGTH('failed_size_limit:')+1) AS INTEGER) < ?"""
    database.execute("""CREATE TEMP TABLE IF NOT EXISTS archive_scout_size_rechecks(
        capture_id INTEGER PRIMARY KEY) WITHOUT ROWID""")
    database.execute('DELETE FROM archive_scout_size_rechecks')
    changed = database.execute("""INSERT INTO archive_scout_size_rechecks
        SELECT c.id FROM captures c WHERE c.state='error'
        AND EXISTS(SELECT 1 FROM capture_routing r WHERE r.capture_id=c.id AND """+eligible+") AND "+scope,
        (config.max_file_bytes,)).rowcount
    if changed:
        database.execute("""UPDATE captures SET state='pending',updated_at=?
            WHERE id IN (SELECT capture_id FROM archive_scout_size_rechecks)""",(utc_now(),))
        database.execute("""UPDATE capture_routing SET routing='pending',updated_at=?
            WHERE capture_id IN (SELECT capture_id FROM archive_scout_size_rechecks)""",(utc_now(),))



def _representation_attempts(database, capture_id, category):
    # record_error has already persisted/coalesced this outcome in the same
    # owner transaction. Count unresolved representation outcomes across all
    # three variants, including older builds and intervening network failures.
    categories = sorted(REPRESENTATION_FAILURES)
    fields = ','.join('?' for _ in categories)
    history = database.execute(f"""SELECT COALESCE(SUM(attempt_count),0)
        FROM errors INDEXED BY errors_capture_lookup_idx WHERE capture_id=?
        AND operation='download' AND resolved=0 AND ignored=0 AND category IN ({fields})""",
        (capture_id, *categories)).fetchone()[0]
    # Keep the scheduling API usable by direct callers that have not recorded
    # an error row. Normal acquisition uses the durable Errors history above.
    previous = database.execute("SELECT failure_count,last_category FROM text_retry_schedule WHERE capture_id=?",
                                (capture_id,)).fetchone()
    fallback = int(previous[0])+1 if previous and previous[1] in REPRESENTATION_FAILURES else 1
    return int(history) if history else fallback


def record_failure(database: sqlite3.Connection, capture_id: int, category: str,
                   status: int | None, retryable: bool, base_seconds: float,
                   max_seconds: float, *, max_bytes: int | None = None,
                   not_before: float = 0.0, stage_ready: bool = True) -> bool:
    """Return True only when a representation hold is newly recorded."""
    held = (retryable and category in REPRESENTATION_FAILURES and
            _representation_attempts(database, capture_id, category) >= REPRESENTATION_ATTEMPT_LIMIT)
    routing = (REPRESENTATION_HOLD if held else 'failed' if retryable else
               f'failed_size_limit:{int(max_bytes)}' if category=='oversized_response' and max_bytes is not None
               else f'failed_nonretryable:{category}')
    database.execute("""INSERT INTO capture_routing
        (capture_id,resource_class,evidence,confident,routing,updated_at)
        VALUES(?,'unknown','retry:latest_outcome',0,?,?)
        ON CONFLICT(capture_id) DO UPDATE SET routing=excluded.routing,updated_at=excluded.updated_at""",
        (capture_id,routing,utc_now()))
    if held or not retryable:
        clear_retry(database,capture_id)
        # The underlying Errors rows remain unresolved and retryable for a
        # deliberate selected recheck. The routing decision blocks all normal
        # retry sweeps and does not make the capture confirmed unavailable.
        return bool(held)
    previous = database.execute(
        "SELECT failure_count FROM text_retry_schedule WHERE capture_id=?", (capture_id,)
    ).fetchone()
    shared = category == "rate_limit" or (status == 503 and not_before > 0)
    count = min(1_000_000, (int(previous[0]) if previous else 0) + int(not shared))
    # Deterministic capture-ID jitter disperses retries across restarts, without
    # a process-local RNG and without a large in-memory scheduling heap.
    backoff = min(max(1.0, max_seconds), max(0.1, base_seconds) * 2 ** min(12, count-1))
    if count >= 3 and category in {'incomplete_representation', 'payload_digest_mismatch', 'content_encoding_mismatch'}:
        backoff = max(backoff, min(60.0, max(1.0, max_seconds)))
    delay = backoff * (0.90 + (capture_id % 17) / 85.0)
    if shared:
        delay = 1.0
    next_eligible_at = max(time.time() + delay, not_before)
    database.execute("""INSERT INTO text_retry_schedule
        (capture_id,next_eligible_at,failure_count,last_category,last_status,updated_at)
        VALUES(?,?,?,?,?,?) ON CONFLICT(capture_id) DO UPDATE SET
        next_eligible_at=excluded.next_eligible_at,
        failure_count=excluded.failure_count,last_category=excluded.last_category,
        last_status=excluded.last_status,updated_at=excluded.updated_at""",
        (capture_id, next_eligible_at, count, category, status, utc_now()))
    if stage_ready and _retry_queue_exists(database):
        database.execute('''INSERT OR REPLACE INTO archive_scout_ready_retries
            SELECT capture_id,next_eligible_at FROM text_retry_schedule WHERE capture_id=?''', (capture_id,))
    run = active_error_run.get()
    if run is not None:
        run.retry_scheduled(capture_id, category, status, next_eligible_at, count, kind='text')
    return False


def clear_retry(database: sqlite3.Connection, capture_id: int) -> None:
    database.execute("DELETE FROM text_retry_schedule WHERE capture_id=?", (capture_id,))
    try:
        database.execute('DELETE FROM archive_scout_ready_retries WHERE capture_id=?', (capture_id,))
    except sqlite3.OperationalError as exc:
        if 'no such table' not in str(exc):
            raise


def _retry_queue_exists(database):
    return database.execute("SELECT 1 FROM sqlite_temp_master WHERE name='archive_scout_ready_retries'").fetchone() is not None


_RETRY_ERROR = '''EXISTS (SELECT 1 FROM errors e INDEXED BY errors_capture_lookup_idx WHERE e.capture_id=c.id
    AND e.operation='download' AND e.retryable=1 AND e.resolved=0 AND e.ignored=0)'''
_ACTIVE_RETRY = automatic_retry_allowed() + ' AND ' + _RETRY_ERROR + ' AND ' + scope_membership_predicate(
    'archive_scout_download_scopes')


def prepare_retry_queue(database, *, populate=True):
    """Materialize active, nonqueued retry identities once per acquisition batch.

    Persistent schedules are authoritative and never deleted to filter a scope.
    Owner-side failure commits update this disk-backed TEMP queue incrementally.
    """
    database.execute('''CREATE TEMP TABLE IF NOT EXISTS archive_scout_ready_retries(
        capture_id INTEGER PRIMARY KEY,next_eligible_at REAL NOT NULL) WITHOUT ROWID''')
    database.execute('''CREATE INDEX IF NOT EXISTS archive_scout_ready_retries_due
        ON archive_scout_ready_retries(next_eligible_at,capture_id)''')
    database.execute('DELETE FROM archive_scout_ready_retries')
    if not populate:
        return
    database.execute('''INSERT INTO archive_scout_ready_retries
        SELECT sched.capture_id,sched.next_eligible_at FROM text_retry_schedule sched
        CROSS JOIN captures c ON c.id=sched.capture_id
        WHERE c.state='error' AND NOT EXISTS
          (SELECT 1 FROM archive_scout_download_queue q WHERE q.id=c.id) AND ''' + _ACTIVE_RETRY)


class RetryWindow:
    """Per-operation, read-only lookahead. Durable schedule remains authoritative."""

    def __init__(self, width=512):
        from collections import deque
        self.ready = deque()
        self.after = (-1.0, -1)
        self.width = width

    def fill(self, database, now):
        if self.ready:
            return
        # Limit the raw index range BEFORE the membership/error probes.
        # A sparse scope cannot hold the writer lock for a multi-million row scan.
        rows = database.execute("""WITH batch AS MATERIALIZED (
            SELECT next_eligible_at,capture_id FROM text_retry_schedule INDEXED BY text_retry_due_idx
            WHERE (next_eligible_at,capture_id)>(?,?) AND next_eligible_at<=?
            ORDER BY next_eligible_at,capture_id LIMIT ?)
            SELECT b.next_eligible_at,b.capture_id,
                CASE WHEN c.state='error' AND NOT EXISTS (
                    SELECT 1 FROM archive_scout_download_queue q WHERE q.id=c.id)
                    AND """ + _ACTIVE_RETRY + """ THEN 1 ELSE 0 END
            FROM batch b LEFT JOIN captures c ON c.id=b.capture_id
            ORDER BY b.next_eligible_at,b.capture_id""", (*self.after, now, self.width)).fetchall()
        self.after = tuple(rows[-1][:2]) if len(rows) == self.width else (-1.0, -1)
        self.ready.extend((due, cid) for due, cid, eligible in rows if eligible)

    def claim(self, database, now):
        """Must run inside the same BEGIN IMMEDIATE as the downloading update."""
        if not database.in_transaction:
            raise RuntimeError("Retry claim requires the admission transaction")
        if not self.ready:
            return None
        due, cid = self.ready.popleft()
        return database.execute("""SELECT c.* FROM captures c
            JOIN text_retry_schedule s ON s.capture_id=c.id
            WHERE c.id=? AND c.state='error' AND s.next_eligible_at=? AND s.next_eligible_at<=?
            AND NOT EXISTS(SELECT 1 FROM archive_scout_download_queue q WHERE q.id=c.id)
            AND """ + _ACTIVE_RETRY, (cid, due, now)).fetchone()


def select_due_retry(database, now, *, persistent=False):
    if persistent:
        return database.execute("""SELECT c.* FROM text_retry_schedule s INDEXED BY text_retry_due_idx
            CROSS JOIN captures c ON c.id=s.capture_id WHERE s.next_eligible_at<=?
            AND c.state='error' AND NOT EXISTS (
                SELECT 1 FROM archive_scout_download_queue q WHERE q.id=c.id)
            AND """ + _ACTIVE_RETRY + " ORDER BY s.next_eligible_at,s.capture_id LIMIT 1", (now,)).fetchone()
    if not _retry_queue_exists(database):
        prepare_retry_queue(database)
    while True:
        candidate = database.execute('''SELECT capture_id FROM archive_scout_ready_retries
            WHERE next_eligible_at<=? ORDER BY next_eligible_at,capture_id LIMIT 1''', (now,)).fetchone()
        if candidate is None:
            return None
        capture_id = int(candidate[0])
        # Revalidate one identity: another WAL connection may have scanned it.
        row = database.execute('''SELECT c.* FROM captures c
            JOIN text_retry_schedule s ON s.capture_id=c.id
            WHERE c.id=? AND c.state='error' AND s.next_eligible_at<=?
              AND NOT EXISTS(SELECT 1 FROM archive_scout_download_queue q WHERE q.id=c.id)
              AND ''' + _ACTIVE_RETRY, (capture_id, now)).fetchone()
        database.execute('DELETE FROM archive_scout_ready_retries WHERE capture_id=?', (capture_id,))
        if row is not None:
            return row
        # Keep a deadline changed by another connection; remove stale successes.
        database.execute('''INSERT OR IGNORE INTO archive_scout_ready_retries
            SELECT capture_id,next_eligible_at FROM text_retry_schedule
            WHERE capture_id=? AND next_eligible_at>?''', (capture_id, now))


def explicit_recheck_requested(config):
    return bool(config.retry_capture_ids or ({'missing_capture','oversized_response'} | REPRESENTATION_FAILURES)
                & set(config.retry_error_categories))


def explicit_error_predicate(config, alias='e'):
    """A deliberate ID/category selection can recheck a held outcome once."""
    if explicit_recheck_requested(config):
        return f"({alias}.retryable=1 OR {alias}.category IN ('missing_capture','oversized_response'))"
    return f'{alias}.retryable=1'


def retry_selection(database: sqlite3.Connection, config, alias: str = "c") -> tuple[str, list]:
    """Bounded SQL selection shared by explicit retry and its recovery turns."""
    clauses, params = [], []
    if config.retry_capture_ids:
        database.execute("CREATE TEMP TABLE IF NOT EXISTS archive_scout_retry_filter(id INTEGER PRIMARY KEY) WITHOUT ROWID")
        database.execute("DELETE FROM archive_scout_retry_filter")
        database.executemany("INSERT OR IGNORE INTO archive_scout_retry_filter VALUES(?)",
                             ((int(value),) for value in config.retry_capture_ids))
        clauses.append(f"EXISTS(SELECT 1 FROM archive_scout_retry_filter f WHERE f.id={alias}.id)")
    if config.retry_error_categories:
        clauses.append(f"""EXISTS(SELECT 1 FROM errors e INDEXED BY errors_capture_lookup_idx WHERE e.capture_id={alias}.id
            AND e.resolved=0 AND e.ignored=0 AND """ + explicit_error_predicate(config) + """ AND e.category IN ("""
            + ",".join("?" for _ in config.retry_error_categories) + "))")
        params.extend(config.retry_error_categories)
    return "".join(" AND " + item for item in clauses), params


def scheduled_retry_rows(database: sqlite3.Connection, config=None, *, respect_selection=False,
                         categories=(), limit=1):
    if config is not None:
        from .downloader import _populate_download_scopes
        _populate_download_scopes(database, config)
        scope = " AND " + scope_membership_predicate("archive_scout_download_scopes")
    else:
        scope = ""
    selection, params = retry_selection(database, config) if respect_selection and config else ("", [])
    if categories:
        selection += " AND s.last_category IN (" + ",".join("?" for _ in categories) + ")"
        params.extend(sorted(categories))
    return database.execute("""SELECT s.capture_id,s.next_eligible_at FROM text_retry_schedule s INDEXED BY text_retry_due_idx
        CROSS JOIN captures c ON c.id=s.capture_id WHERE c.state='error' AND """ + _RETRY_ERROR + ' AND ' +
         automatic_retry_allowed() + scope + selection + " ORDER BY s.next_eligible_at,s.capture_id LIMIT ?",
        [*params, limit]).fetchall()


def next_due(database: sqlite3.Connection, config=None, *, respect_selection=False, categories=()) -> float | None:
    rows = scheduled_retry_rows(database, config, respect_selection=respect_selection, categories=categories)
    return float(rows[0][1]) if rows else None


class RetryBacklogSampler:
    """Bounded project-schedule health, never a hot-path inventory count.

    Schedules remain present while a capture is in flight.  These counts are
    deliberately not advertised as the current scope's ready queue.  A large
    prefix yields an explicit lower bound instead of an unbounded COUNT scan.
    """

    def __init__(self, database, *, limit=4096, interval=30.0, active_scope=False):
        self.database = database
        self.active_scope = active_scope
        self.limit = max(1, min(65536, int(limit)))
        self.interval = max(1.0, float(interval))
        self._sampled_at = None
        self._snapshot = None

    def snapshot(self, *, force=False):
        monotonic_now = time.monotonic()
        if (not force and self._snapshot is not None
                and monotonic_now - self._sampled_at < self.interval):
            return {**self._snapshot, 'sample_age_seconds': max(0.0, monotonic_now-self._sampled_at)}
        now = time.time()
        rows = self.database.execute(
            "SELECT next_eligible_at FROM text_retry_schedule INDEXED BY text_retry_due_idx "
            "ORDER BY next_eligible_at,capture_id LIMIT ?", (self.limit + 1,)).fetchall()
        truncated = len(rows) > self.limit
        prefix = rows[:self.limit]
        due = sum(float(row[0]) <= now for row in prefix)
        oldest = float(rows[0][0]) if rows else None
        # Once an ordered future deadline is observed, every due entry was in
        # the bounded prefix even if the total schedule cardinality is larger.
        due_exact = not truncated or float(rows[-1][0]) > now
        self._sampled_at = monotonic_now
        self._snapshot = {
            'scope': 'project_schedules_including_in_flight',
            'sampled_at_epoch': now,
            'sample_limit': self.limit,
            'scheduled_entries_count': len(prefix),
            'scheduled_entries_count_exact': not truncated,
            'due_entries_count': due,
            'due_entries_count_exact': due_exact,
            'oldest_next_eligible_at': oldest,
            'oldest_due_age_seconds': max(0.0, now-oldest) if oldest is not None and oldest <= now else None,
            'sample_age_seconds': 0.0,
        }
        if self.active_scope:
            # LIMIT bounds the candidate scan even if millions of old/stale
            # schedules are outside the current download selection.
            eligible = self.database.execute("""SELECT p.next_eligible_at
                FROM (SELECT capture_id,next_eligible_at FROM text_retry_schedule
                    INDEXED BY text_retry_due_idx ORDER BY next_eligible_at,capture_id LIMIT ?) p
                CROSS JOIN captures c ON c.id=p.capture_id
                WHERE p.next_eligible_at<=? AND c.state='error'
                AND NOT EXISTS(SELECT 1 FROM archive_scout_download_queue q WHERE q.id=c.id)
                AND """ + _ACTIVE_RETRY + " ORDER BY p.next_eligible_at",
                (self.limit, now)).fetchall()
            self._snapshot['active_scope_due_in_project_prefix'] = len(eligible)
            self._snapshot['active_scope_due_count_exact'] = due_exact
            self._snapshot['active_scope_sample_oldest_due_age_seconds'] = (
                max(0.0, now-float(eligible[0][0])) if eligible else None)
        return dict(self._snapshot)
