from __future__ import annotations

import json
import os
import platform
import sqlite3
import shutil
import hashlib
import re
import csv
import io
import sys
import tempfile
import zipfile
from pathlib import Path
from typing import Callable

from ..constants import VERSION, SCHEMA_VERSION
from ..events import ProgressEvent
from ..utils import utc_now


def _rows(database: sqlite3.Connection, query: str, params: tuple = ()) -> list[dict]:
    return [dict(row) for row in database.execute(query, params).fetchall()]


def _project_summary(project_path: Path) -> dict:
    if not project_path.exists():
        return {"available": False}
    try:
        project = json.loads(project_path.read_text(encoding="utf-8"))
    except Exception as exc:
        return {"available": True, "readable": False, "error_type": type(exc).__name__}
    keyword_sets = project.get("keyword_sets") or []
    selected_sets = sum(1 for item in keyword_sets if isinstance(item, dict) and item.get("selected", True))
    media = project.get("media") if isinstance(project.get("media"), dict) else {}
    network = project.get("network") if isinstance(project.get("network"), dict) else {}
    ai = project.get("ai") if isinstance(project.get("ai"), dict) else {}
    return {
        "available": True,
        "readable": True,
        "version": project.get("version"),
        "mode": project.get("mode"),
        "target_count": len(project.get("targets") or []),
        "keyword_count": len(project.get("keywords") or []),
        "keyword_set_count": len(keyword_sets),
        "selected_keyword_set_count": selected_sets,
        "media_enabled": bool(media.get("enabled")),
        "network_backend": network.get("backend"),
        "network_endpoint_mode": network.get("endpoint_mode"),
        "network_index_strategy": network.get("index_strategy"),
        "ai_provider": ai.get("provider"),
        "ai_model": ai.get("model"),
        "auto_backup": bool(project.get("auto_backup")),
    }


def export_diagnostics(
    root: Path,
    database: sqlite3.Connection,
    callback: Callable[[ProgressEvent], None] | None = None,
) -> Path:
    root = Path(root)
    output = root / "reports" / "diagnostics.zip"
    output.parent.mkdir(parents=True, exist_ok=True)
    from ..build_info import build_provenance
    from ..downloads.diagnostics import build_fingerprint
    system = {
        "build_id":build_fingerprint(), "build_provenance":build_provenance(), "schema_version":SCHEMA_VERSION,
        "generated_at": utc_now(),
        "archive_scout_version": VERSION,
        "python_version": platform.python_version(),
        "python_implementation": platform.python_implementation(),
        "operating_system": platform.system(),
        "operating_system_release": platform.release(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "frozen": bool(getattr(sys, "frozen", False)),
    }
    counts = {}
    for table in (
        "targets", "captures", "documents", "scan_runs", "document_matches", "errors",
        "media_captures", "forum_threads", "forum_posts", "extractions", "network_events",
        "ai_runs", "ai_results", "site_issues", "media_discovery_queue",
    ):
        try:
            counts[table] = int(database.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])
        except Exception:
            counts[table] = None
    payloads = {
        "system.json": system,
        "counts.json": counts,
        "project-summary.json": _project_summary(root / "project.json"),
        "error-summary.json": _rows(
            database,
            """
            SELECT operation,category,retryable,resolved,ignored,COUNT(*) AS count,MAX(last_seen) AS latest
            FROM errors
            GROUP BY operation,category,retryable,resolved,ignored
            ORDER BY operation,category,retryable,resolved,ignored
            """,
        ),
        "site-issue-summary.json": _rows(
            database,
            """
            SELECT host,stage,category,http_status,resolved,occurrence_count,first_seen,last_seen
            FROM site_issues
            ORDER BY resolved,last_seen DESC,host
            LIMIT 1000
            """,
        ),
        "network-summary.json": _rows(
            database,
            """
            SELECT stage,backend,status,COUNT(*) AS count,MAX(created_at) AS latest
            FROM network_events
            GROUP BY stage,backend,status
            ORDER BY stage,backend,status
            """,
        ),
        "operation-summary.json": _rows(
            database,
            """
            SELECT mode,status,app_version,COUNT(*) AS count,MAX(updated_at) AS latest
            FROM operation_runs
            GROUP BY mode,status,app_version
            ORDER BY mode,status,app_version
            """,
        ),
        "report-presence.json": {
            name: (root / "reports" / name).exists()
            for name in ("integrity.txt", "repair.txt")
        },
        "sqlite-integrity.json": {"result": database.execute("PRAGMA integrity_check").fetchone()[0]},
    }
    # Audit only Scout-owned run directories and bounded, allowlisted files.
    # Do NOT export bodies, project.json, SQLite, arbitrary logs or free-form
    # raw legacy failure samples. Existing error summaries remain compatible.
    from ..error_runs import _RUN_NAME, _RUN_FORMAT
    files = {}
    budget = 64 * 1024 * 1024
    omitted = []
    for parent, marker, prefix in (
            (root/'diagnostics'/'runs','environment.json','diagnostics/runs'),
            (root/'errors','run.json','errors')):
        if not parent.is_dir() or parent.is_symlink() or parent.parent.is_symlink():
            continue
        for folder in sorted(parent.iterdir(), reverse=True):
            if not _RUN_NAME.fullmatch(folder.name) or folder.is_symlink() or not folder.is_dir():
                continue
            try:
                path = folder/marker
                if path.is_symlink() or path.stat().st_size > 65536:
                    continue
                info = json.loads(path.read_bytes())
                if info.get('format') != _RUN_FORMAT or info.get('diagnostic_run_id') != folder.name:
                    continue
            except (OSError,ValueError,AttributeError):
                continue
            for path in sorted(folder.iterdir()):
                name = path.name
                if not (name in ('environment.json','summary.json','run.json','overview.json') or
                        re.fullmatch(r'(performance|network|acquisition|scanning|resources|database|anomalies|failures|timeline)\.jsonl(?:\.[12])?',name)):
                    continue
                if path.is_symlink() or not path.is_file():
                    continue
                arcname = f'{prefix}/{folder.name}/{name}'
                try:
                    size = path.stat().st_size
                    if size > 4*1024*1024 or size > budget:
                        omitted.append(arcname)
                        continue
                    raw = path.read_bytes()
                    # Error journal details are retained locally. For sharing,
                    # keep structured fields only, without free-form URLs,
                    # paths, headers or exception messages.
                    if prefix == 'errors' and '.jsonl' in name:
                        fields = {'event','observed_at','elapsed_seconds','operation_run_id',
                                  'capture_id','media_capture_id','category','phase','backend','http_status',
                                  'response_status','retryable','attempt_count','stage','current','total',
                                  'metrics','outcome','failure_count','turn_id','backend_seconds','next_eligible_epoch'}
                        clean = []
                        for line in raw.splitlines():
                            try:
                                row = json.loads(line)
                                clean.append(json.dumps({k:v for k,v in row.items() if k in fields},ensure_ascii=True))
                            except (ValueError,AttributeError):
                                continue
                        raw = ('\n'.join(clean)+'\n').encode()
                    # Network state notices can contain a user-specific host or path.
                    if prefix != 'errors' and name.startswith('network.jsonl'):
                        clean = []
                        for line in raw.splitlines():
                            try:
                                row=json.loads(line); row.pop('message',None)
                                clean.append(json.dumps(row,ensure_ascii=True))
                            except (ValueError,AttributeError):
                                continue
                        raw=('\n'.join(clean)+'\n').encode()
                    if len(raw)>budget:
                        omitted.append(arcname); continue
                    budget -= len(raw)
                    files[arcname] = raw
                except OSError:
                    omitted.append(arcname)
    for name, raw in list(files.items()):
        if not name.endswith(('/performance.jsonl','/resources.jsonl')):
            continue
        if name.endswith('/performance.jsonl'):
            columns = ('observed_at','elapsed_seconds','stage','captures_satisfied','capture_total',
                'remaining_captures','operation_processed','rolling_processed_rate_30s',
                'operation_processed_rate','rolling_save_rate_30s','operation_new_saves','archival_yield',
                'eta_seconds','acquisition_state')
        else:
            columns = ('observed_at','elapsed_seconds','cpu_seconds','process_cpu_cores_used','threads',
                'project_disk_free_bytes','rss_bytes','peak_rss_bytes','process_read_bytes','process_write_bytes')
        buffer=io.StringIO(newline='')
        writer=csv.DictWriter(buffer,fieldnames=columns,extrasaction='ignore')
        writer.writeheader()
        for line in raw.splitlines():
            try:
                row=json.loads(line)
                if isinstance(row.get('memory'),dict):
                    row.update(row['memory'])
                writer.writerow(row)
            except (ValueError,AttributeError):
                continue
        data=buffer.getvalue().encode('utf-8')
        if len(data)<=budget:
            files[name.replace('.jsonl','.csv')]=data
            budget-=len(data)
    payloads['manifest.json'] = {'format':'archive-scout-audit-context-1',
        'generated_at':system['generated_at'],'build_id':system['build_id'],
        'schema_version':SCHEMA_VERSION,'run_files':{name:hashlib.sha256(data).hexdigest() for name,data in files.items()},
        'omitted_due_to_limit_or_io':omitted,'notice':'Diagnostic observations only. No retained bodies or full database.'}
    with tempfile.TemporaryDirectory(prefix="archive-scout-diagnostics-", dir=str(output.parent)) as temp:
        temporary_output = Path(temp) / output.name
        with zipfile.ZipFile(temporary_output, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for name, payload in payloads.items():
                archive.writestr(name, json.dumps(payload, indent=2, ensure_ascii=False, default=str) + "\n")
            for name, data in files.items():
                archive.writestr(name,data)
            archive.writestr('README.md', 'Archive Scout audit context. See manifest.json for build, included run files and omissions.\n'
                'Error detail is intentionally sanitized. Performance counts are scoped; they are not coverage or evidence proof.\n')
        os.replace(temporary_output, output)
    try:
        parent = root/'diagnostics'
        exports = parent/'exports'
        if not parent.is_symlink() and not exports.is_symlink():
            exports.mkdir(parents=True,exist_ok=True)
            with tempfile.TemporaryDirectory(prefix='audit-',dir=exports) as temp:
                copy = Path(temp)/'audit-context.zip'
                shutil.copyfile(output,copy)
                os.replace(copy,exports/'audit-context.zip')
    except OSError:
        pass  # The legacy reports/diagnostics.zip remains available.
    if callback:
        callback(ProgressEvent("diagnostics", f"Diagnostics written to {output}"))
    return output
