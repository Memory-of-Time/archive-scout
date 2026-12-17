# v1.3.4 post-audit local scan and replay repair

This source-only patch retains version 1.3.4 and database schema 13. Back up
the project database before maintenance; stop other Scout processes first.
Do not run maintenance against an active acquisition. The project lease
enforces exclusive operations.

## Repair previous keyword evaluation

Short undeclared Chinese texts can be valid in both GB18030 and Big5;
a weak detector is not proof of either interpretation. The patch holds such
ambiguous cases rather than silently certifying mojibake or doing multi-codec
matching. Resolve them by inspecting the original bytes and independent
charset evidence. A retry alone cannot establish the missing charset.

No ordinary application startup triggers a historical charset repair.
Use the CLI from the patched source checkout or installed distribution:

```powershell
python run_cli.py scan-repair "D:\project\project.json" --list --format json
python run_cli.py scan-repair "D:\project\project.json" --scan-run 42 --format json
```

Replace 42 with the historical scan run ID. Repeat the second command after
an interruption; persisted checkpoint, rule fingerprint, upper document ID
and progress counters are updated with the match changes atomically. Repair
examines already-evaluated local documents belonging to that particular run,
including zero-score results. Run separately for other historical runs.
Original files are not altered or reacquired. A previous hit/count/field or
positive score that would be lost is preserved and reported as a conflict.
The repair changes derived FTS text only when the new result is compatible
with the prior match. Other runs' match rows and review identities stay intact.
Missing, changed, oversized (>64 MiB), held, ambiguously encoded or contradictory bodies are
unresolved in Errors (operation scan_repair). Exit 4 signals unresolved work.
A completed/incomplete invocation is a no-op when repeated; after correcting
unresolved local conditions, explicitly use --restart to revisit the run.
Use a DB backup if exact reproduction of pre-repair derived results is needed.
The report includes examined, repaired, unchanged, unresolved and new positive
match counts. Old run status is not rewritten: repair status is separately
visible through --list. Reports can be regenerated using the existing UI.

## Retry held processing

A retained processing-failure attempt receives two further retry opportunities
after at least approximately 2s and 10s. After the third failure the capture
remains downloaded_unscanned and its unresolved scan_failure row is visible in
Errors; no repeated processing on ordinary scanner wakeups. Old unscoped
errors receive a new retry budget when first encountered by the patched scanner.
SQLite lock/busy recovery is unchanged; missing files or demonstrated invalid
payloads retain the existing explicit acquisition-recovery path.

Use a selected Errors retry on scan_failure to locally retry retained bodies.
Alternatively reset the project-local hold budget (this only requeues; it
does not download or scan):

```powershell
python run_cli.py scan-repair "D:\project\project.json" --retry-held
```

Then use Scout's regular local retry/resume workflow. Older attempt records
remain unresolved until actual successful evaluation. No state is falsely
marked scanned because it was held.

## Connection cleanup A/B

For active text replay turns only, small known-Length raw response bodies
(<=16 KiB, <=200 ms cleanup budget) can be drained after headers have already
applied route controls. Unknown/chunked/oversized/Connection: close bodies are
closed instead; a failed or incomplete drain is discarded. HTTPX/urllib3 pooled
connections may be reused; curl is unchanged. For a production validation
comparison, restart the process with:

```powershell
$env:ARCHIVE_SCOUT_DRAIN_REPLAY = '0' # old close-unread behavior
# run Scout, save Errors diagnostic bundle, stop normally
$env:ARCHIVE_SCOUT_DRAIN_REPLAY = '1' # patched behavior, default
# restart Scout with identical project settings
```

Use matched early/middle/late windows, separately classify healthy, mixed and
outage windows, and compare validated saves/s, actual worker occupancy, reuse,
connection operations/failures, control responses, cleanup attempts/bytes/time,
mean backend and body phase time, owner commits, active-scope retry sample,
CPU/RSS/free disk, unscanned and unresolved errors. Header latency includes
connection/TLS/response wait; body phase includes local read/validation/write.
Connection timings are library operations, not SYN packet counters. Project
retry schedule totals remain explicitly labelled; active-scope prefix counts
are lower bounds unless exactness is reported. Do not change delay/workers or
bypass service restrictions to chase throughput. Disable drain if it causes
regressions. No multi-day 8/s claim is supported by loopback tests alone.
