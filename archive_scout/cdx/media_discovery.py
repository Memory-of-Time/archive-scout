"""Resumable CDX-only media URL inventory for a domain-list file."""

from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import closing
import csv
from datetime import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import threading
import time

from ..config import MediaConfig, NetworkConfig, ProjectConfig
from ..constants import VERSION
from ..database.lease import project_lease
from ..domains import canonical_host
from ..downloads.rate_limit import SharedFixedRateLimiter, shared_host_gate
from ..events import ProgressEvent, Stopped
from ..media.indexer import _request_media_resume
from ..utils import atomic_text_writer, atomic_write_lines, atomic_write_text, normalize_cdx_date
from .client import (
    HttpClient, MalformedCDXResponse, PermanentRequestError, RateLimitDeferred,
    TransientRequestError, summarize_cdx_error,
)
from .discovery import INPUT_SCHEMA, _import_chunk, _stamp
from .indexer import _bisect_persistent_gateway_504, decode_plan, encode_plan, validate_cdx_scope
from .media_formats import MEDIA_KINDS, matches_media


PAGE_SIZE = 5000
WORKERS = 4
URL_CONTROL = re.compile(r"[\x00-\x1f\x7f]")
SCHEMA = INPUT_SCHEMA + """
CREATE TABLE IF NOT EXISTS domains (
    id INTEGER PRIMARY KEY, domain TEXT NOT NULL UNIQUE, adjacent_rows INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS jobs (
    domain_id INTEGER NOT NULL, year INTEGER NOT NULL, advance INTEGER NOT NULL DEFAULT 1,
    state TEXT NOT NULL DEFAULT 'pending', plan TEXT,
    due REAL NOT NULL DEFAULT 0, reason TEXT NOT NULL DEFAULT '',
    PRIMARY KEY(domain_id,year)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS media_discovery_work ON jobs(state,due,domain_id,year);
CREATE TABLE IF NOT EXISTS cursor_history (
    domain_id INTEGER NOT NULL, window_start TEXT NOT NULL, window_end TEXT NOT NULL,
    digest BLOB NOT NULL,
    PRIMARY KEY(domain_id,window_start,window_end,digest)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS matches (url TEXT PRIMARY KEY) WITHOUT ROWID;
-- Separate domain/capture observations preserve historical versions. The URL
-- table remains a compatibility projection for existing callers and exports.
CREATE TABLE IF NOT EXISTS capture_matches (
    domain_id INTEGER NOT NULL REFERENCES domains(id),
    timestamp TEXT NOT NULL, url TEXT NOT NULL, mime TEXT NOT NULL,
    status TEXT NOT NULL, digest TEXT NOT NULL, length TEXT NOT NULL,
    scope_start TEXT NOT NULL, scope_end TEXT NOT NULL,
    discovery_method TEXT NOT NULL,
    PRIMARY KEY(domain_id,timestamp,url,digest,mime,status,length)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS progress (
    id INTEGER PRIMARY KEY CHECK (id=1), initialized INTEGER NOT NULL, cooldown_deadline REAL NOT NULL
);
INSERT OR IGNORE INTO progress VALUES (1, 0, 0);
"""


def _media_domain(line: bytes) -> str:
    value = line.decode("utf-8-sig").strip()
    if not value.startswith("*.") or not value.endswith("/*"):
        return ""
    host = value[2:-2]
    if host != host.strip() or any(char in host for char in ":/@*?&#[]\\"):
        return ""
    return canonical_host(host)


def _response_budget(limit: int) -> int:
    return min(16 * 1024 * 1024, max(4 * 1024 * 1024, limit * 2048))


def _collect_page(client, config, domain, window, kind):
    rows, finished, cursor = _request_media_resume(
        config, client, domain, window, [], response_budget=_response_budget,
    )
    adjacent = validate_cdx_scope(
        rows, f"*.{domain}/*", window.start, window.end, [], "domain", discard_adjacent_surt_hosts=True,
    )
    if any(URL_CONTROL.search(url) for _, url, *_ in rows):
        raise MalformedCDXResponse("CDX returned a URL containing a control character.")
    captures = {(timestamp, url, mime, status, digest, length)
                for timestamp, url, mime, status, digest, length in rows
            if (status in {"", "-"} or (len(status) == 3 and status.startswith("2") and status.isdigit()))
            and url.lower().startswith(("https://", "http://", "ftp://")) and matches_media(url, mime, kind)}
    return finished, cursor, adjacent, captures


def _queue_next_year(db, domain_id, year, final_year, advance):
    if advance and year < final_year:
        db.execute("INSERT INTO jobs(domain_id,year,due) VALUES (?,?,?)",
                   (domain_id, year + 1, time.time()))


def _commit_page(db, domain_id, year, final_year, advance, plan, result):
    finished, cursor, adjacent, captures = result
    urls = {row[1] for row in captures}
    window = plan.pending[0]
    with db:
        if cursor is not None:
            key = hashlib.sha256(cursor.encode("utf-8")).digest()
            if not db.execute("INSERT OR IGNORE INTO cursor_history VALUES (?,?,?,?)",
                              (domain_id, window.start, window.end, key)).rowcount:
                raise MalformedCDXResponse("CDX repeated an earlier media continuation key.")
            window.resume_key = cursor
        if finished:
            db.execute("DELETE FROM cursor_history WHERE domain_id=? AND window_start=? AND window_end=?",
                       (domain_id, window.start, window.end))
            plan.pending.pop(0)
            plan.completed += 1
        window.failures = 0
        plan.gateway_splits_without_response = 0
        before = db.total_changes
        db.executemany("INSERT OR IGNORE INTO matches VALUES (?)", ((url,) for url in urls))
        unique = db.total_changes - before
        db.executemany("""INSERT OR IGNORE INTO capture_matches
            (domain_id,timestamp,url,mime,status,digest,length,scope_start,scope_end,discovery_method)
            VALUES (?,?,?,?,?,?,?,?,?,'cdx_metadata')""",
            ((domain_id, *row, window.start, window.end) for row in captures))
        if adjacent:
            db.execute("UPDATE domains SET adjacent_rows=adjacent_rows+? WHERE id=?", (adjacent, domain_id))
        if plan.pending:
            db.execute("UPDATE jobs SET plan=?,due=?,reason='' WHERE domain_id=? AND year=?",
                       (encode_plan(plan), time.time(), domain_id, year))
        else:
            db.execute("DELETE FROM jobs WHERE domain_id=? AND year=?", (domain_id, year))
            _queue_next_year(db, domain_id, year, final_year, advance)
    return unique, not plan.pending


def _save_failure(db, domain_id, year, final_year, advance, plan, error, client):
    window = plan.pending[0]
    reason = summarize_cdx_error(error)
    state = "pending"
    delay = 0.0
    shared_pause = isinstance(error, RateLimitDeferred) or error.status in {429, 503}
    if shared_pause:
        if client.host_gate.remaining() <= 0 and error.status in {429, 503}:
            client.host_gate.pause_for_rate_limit(reason=f"HTTP {error.status}")
        delay = client.host_gate.remaining()
    elif isinstance(error, PermanentRequestError):
        state = "blocked" if error.category in {"robots_blocked", "wayback_excluded"} else "deferred"
    else:
        window.failures += 1
        delay = min(120, 2 ** min(window.failures, 7))
        if error.splittable:
            if "budget" in str(error).lower() and window.page_size > 100:
                window.page_size = max(100, window.page_size // 2)
            if window.failures >= 2 and plan.gateway_splits_without_response < 4 and (
                    error.status == 504 or error.read_timed_out):
                parts = _bisect_persistent_gateway_504(window)
                if parts:
                    plan.pending[:1] = parts
                    plan.planned += len(parts) - 1
                    plan.gateway_splits_without_response += 1
        if window in plan.pending and window.failures >= 4 and not error.connection_failed:
            state = "deferred"
    with db:
        due = time.time() + delay
        # A query-specific failure only defers this year. A documented
        # archive exclusion applies to the host and halts its forward lane.
        db.execute("""UPDATE jobs SET state=?,advance=?,plan=?,due=?,reason=?
                      WHERE domain_id=? AND year=?""",
                   (state, advance and state != "deferred", encode_plan(plan), due, reason, domain_id, year))
        if state == "deferred":
            _queue_next_year(db, domain_id, year, final_year, advance)
        elif state == "blocked":
            db.execute("UPDATE jobs SET state='blocked',reason=? WHERE domain_id=? AND state<>'blocked'",
                       (reason, domain_id))
        if shared_pause:
            db.execute("UPDATE progress SET cooldown_deadline=MAX(cooldown_deadline,?) WHERE id=1", (due,))


def _scan_domains(db, config, kind, client, stop, callback):
    final_year = int(config.to_date[:4])
    active = {}
    new_urls = finished_years = 0
    last_update = time.monotonic()
    with ThreadPoolExecutor(max_workers=WORKERS, thread_name_prefix="scout-media-index") as pool:
        while not stop.is_set():
            slots = WORKERS - len(active)
            cooldown = client.host_gate.remaining()
            if slots > 0 and cooldown <= 0:
                busy = {domain_id for domain_id, _year, _advance, _plan in active.values()}
                skip_busy = f"AND j.domain_id NOT IN ({','.join('?' for _ in busy)})" if busy else ""
                rows = db.execute(f"""SELECT j.domain_id,d.domain,j.year,j.advance,j.plan
                    FROM jobs j JOIN domains d ON d.id=j.domain_id
                    WHERE j.state='pending' AND j.due<=? {skip_busy}
                    ORDER BY j.due,j.domain_id,j.year LIMIT ?""",
                    (time.time(), *busy, slots)).fetchall()
                for domain_id, domain, year, advance, saved in rows:
                    if domain_id in busy:
                        continue
                    busy.add(domain_id)
                    bounds = [(max(config.from_date, f"{year:04d}0101000000"),
                               min(config.to_date, f"{year:04d}1231235959"))]
                    plan = decode_plan(saved, bounds)
                    window = plan.pending[0]
                    if not window.page_size:
                        window.page_size = config.page_size
                    task = pool.submit(_collect_page, client, config, domain, window, kind)
                    active[task] = domain_id, year, advance, plan
            if not active:
                next_due, = db.execute("SELECT MIN(due) FROM jobs WHERE state='pending'").fetchone()
                if next_due is None:
                    return
                stop.wait(min(1.0, max(cooldown, next_due - time.time(), 0.0)))
                continue
            ready, _ = wait(active, timeout=0.25, return_when=FIRST_COMPLETED)
            for task in ready:
                domain_id, year, advance, plan = active.pop(task)
                try:
                    added, complete = _commit_page(db, domain_id, year, final_year, advance, plan, task.result())
                    new_urls += added
                    finished_years += complete
                except (TransientRequestError, PermanentRequestError) as error:
                    _save_failure(db, domain_id, year, final_year, advance, plan, error, client)
            if callback and time.monotonic() - last_update >= 2.0:
                callback(ProgressEvent("discovery",
                    f"{finished_years:,} domain-years completed and {new_urls:,} new URLs in this run."))
                last_update = time.monotonic()
    raise Stopped


def _write_reports(db, paths):
    counts = dict(db.execute("SELECT state,COUNT(*) FROM jobs GROUP BY state"))
    total, unfinished = db.execute("""SELECT (SELECT COUNT(*) FROM domains),
        (SELECT COUNT(DISTINCT domain_id) FROM jobs)""").fetchone()
    counts.update(matches=db.execute("SELECT COUNT(*) FROM matches").fetchone()[0],
                  adjacent_rows=db.execute("SELECT COALESCE(SUM(adjacent_rows),0) FROM domains").fetchone()[0],
                  complete=total - unfinished, unfinished_domains=unfinished, input_read_to_end=True)
    counts["complete_scope"] = unfinished == 0
    atomic_write_lines(paths["urls"], (url for url, in db.execute("SELECT url FROM matches ORDER BY url")))
    counts["capture_observations"] = db.execute("SELECT COUNT(*) FROM capture_matches").fetchone()[0]
    counts["inventory_method"] = "cdx_metadata_classifier"
    counts["exhaustive_video_coverage_verified"] = False
    with atomic_text_writer(paths["captures"]) as handle:
        writer = csv.writer(handle, delimiter="\t", lineterminator="\n")
        writer.writerow(("domain", "timestamp", "url", "mime", "status", "digest", "length",
                         "scope_start", "scope_end", "discovery_method"))
        writer.writerows(db.execute("""SELECT d.domain,m.timestamp,m.url,m.mime,m.status,m.digest,m.length,
            m.scope_start,m.scope_end,m.discovery_method FROM capture_matches m JOIN domains d ON d.id=m.domain_id
            ORDER BY m.domain_id,m.timestamp,m.url,m.digest,m.mime,m.status,m.length"""))
    with atomic_text_writer(paths["deferred"]) as handle:
        writer = csv.writer(handle, delimiter="\t", lineterminator="\n")
        writer.writerow(("domain", "state", "year", "reason"))
        writer.writerows(db.execute("""SELECT d.domain,j.state,j.year,j.reason
            FROM jobs j JOIN domains d ON d.id=j.domain_id ORDER BY j.domain_id,j.year"""))
    atomic_write_text(paths["summary"], json.dumps(counts, indent=2) + "\n")
    return counts


def run_media_discovery(domain_file, output_dir, media_kind, from_date="1996", to_date=None,
                        *, requests_per_second=1.0, stop_event=None, callback=None):
    if media_kind not in MEDIA_KINDS:
        raise ValueError("Choose Images or Videos.")
    start = normalize_cdx_date(from_date, end=False)
    end = normalize_cdx_date(to_date or str(datetime.now().year), end=True)
    if start > end:
        raise ValueError("The start date must be on or before the end date.")
    if not math.isfinite(requests_per_second) or not 0 < requests_per_second <= 8:
        raise ValueError("Requests per second must be above zero and at most 8.")
    stop = stop_event or threading.Event()
    config = ProjectConfig(
        Path(output_dir), [], [], from_date=start, to_date=end, cdx_match_type="domain",
        cdx_filters=[], cdx_collapses=[], page_size=PAGE_SIZE, media=MediaConfig(snapshot_strategy="all"),
        network=NetworkConfig(endpoint_mode="cdx", index_strategy="resume"),
    )
    source_path = Path(domain_file).expanduser().resolve(strict=True)
    if source_path.suffix.casefold() != ".txt" or not source_path.is_file():
        raise ValueError("Select a text file with one *.example.com/* pattern per line.")
    with source_path.open("rb") as source:
        stamp = _stamp(os.fstat(source.fileno()))
        contents = hashlib.sha256()
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            if stop.is_set():
                raise Stopped
            contents.update(chunk)
        # V1 only retained URLs; completed v1 jobs cannot prove capture-level
        # coverage. Start a distinct v2 inventory without overwriting v1 data.
        scope = json.dumps(["domain-media-v2", contents.hexdigest(), media_kind, start, end])
        root = Path(output_dir).expanduser().resolve() / hashlib.sha256(scope.encode()).hexdigest()[:20]
        paths = {key: root / name for key, name in (
            ("urls", "indexed_urls.txt"), ("captures", "indexed_captures.tsv"), ("deferred", "unfinished_domains.tsv"), ("summary", "summary.json"),
        )}
        with project_lease(root), closing(sqlite3.connect(root / "media_discovery.sqlite3")) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(SCHEMA)
            if _stamp(os.fstat(source.fileno())) != stamp:
                raise ValueError("The domain list changed while it was read. Start with the updated file.")
            if callback:
                callback(ProgressEvent("discovery", "Checking *.example.com/* entries in the domain list."))
            while _import_chunk(db, source, stamp, stop, parse_domain=_media_domain, strict=True):
                pass
            if not db.execute("SELECT 1 FROM domains LIMIT 1").fetchone():
                raise ValueError("The domain list has no *.example.com/* entries.")
            # A later Start gives deferred scopes another pass without resetting dates,
            # cursor history or current URL results.
            with db:
                if not db.execute("SELECT initialized FROM progress WHERE id=1").fetchone()[0]:
                    db.execute("INSERT INTO jobs(domain_id,year) SELECT id,? FROM domains", (int(start[:4]),))
                    db.execute("UPDATE progress SET initialized=1 WHERE id=1")
                db.execute("UPDATE jobs SET state='pending',due=0 WHERE state='deferred'")
            if db.execute("SELECT 1 FROM jobs WHERE state='pending' LIMIT 1").fetchone():
                client = HttpClient(
                    SharedFixedRateLimiter(1 / requests_per_second), 1, 45,
                    f"ArchiveScout/{VERSION} public web archive research client", stop,
                    connect_timeout=15, read_timeout=45, pool_size=WORKERS,
                    host_gate=shared_host_gate(), rate_limit_attempts=1, rate_limit_max_wait=300,
                    coordinated_connection_recovery=True,
                )
                try:
                    deadline, = db.execute("SELECT cooldown_deadline FROM progress WHERE id=1").fetchone()
                    remaining = deadline - time.time()
                    if remaining > client.host_gate.remaining():
                        client.host_gate.pause_for_rate_limit(remaining, "Resuming saved Wayback cooldown")
                    _scan_domains(db, config, media_kind, client, stop, callback)
                finally:
                    client.close()
                    counts = _write_reports(db, paths)
            else:
                counts = _write_reports(db, paths)
    return paths, counts
