# Archive Scout v1.4.0

**Archive Scout** is an independent, cross-platform desktop and command-line tool for researching and preserving public Wayback Machine captures. It indexes archived URLs, acquires and validates saved bodies, scans selected keyword sets, supports media discovery, and produces reports.

## Download

| Windows x64 | macOS Universal | Linux x64 |
|---|---|---|
| [Download ZIP](https://github.com/Memory-of-Time/archive-scout/releases/latest/download/ArchiveScout-Windows-x64.zip) | [Download ZIP](https://github.com/Memory-of-Time/archive-scout/releases/latest/download/ArchiveScout-macOS-Universal.zip) | [Download tar.gz](https://github.com/Memory-of-Time/archive-scout/releases/latest/download/ArchiveScout-Linux-x64.tar.gz) |

[All releases](https://github.com/Memory-of-Time/archive-scout/releases) · [Report a bug](https://github.com/Memory-of-Time/archive-scout/issues)

### Installation

- **Windows:** Open `ArchiveScout.exe` in the extracted `ArchiveScout` folder, or run `Install Archive Scout.cmd` for current-user desktop/start-menu shortcuts. See [Windows instructions](packaging/windows/README-WINDOWS.txt).
- **macOS:** Extract the ZIP and open `Archive Scout.app`. You can also use the included `ArchiveScoutCLI`. See [macOS instructions](packaging/macos/README.md).
- **Linux:** Extract the archive, run `install.sh`, or run `ArchiveScout/ArchiveScout` directly. See [Linux installer](packaging/linux/install.sh).

For source installation use Python 3.11 or 3.12 and Tk:

```bash
python -m pip install .
archive-scout-gui
archive-scout --help
```

Legacy `scout` and `scout-gui` console entry points remain available. Internally the Python module is still named `archive_scout` to preserve imports and project compatibility.

## Core workflows

- Resume-capable CDX indexing, including durable page/range checkpoints and safeguards for `collapse=urlkey`.
- Validated text acquisition with fixed request pacing, persisted transient retries, streaming retention, and independent bounded local scanning.
- Text/media routing with the configured suffix exclusions; optional media indexing, acquisition, and embedded-media discovery.
- One selected keyword set per new scan, with saved matches, score-zero coverage, reviews, search, and exports.
- Repair, integrity reports, backups, repeatable project merges, and research analysis.
- **Write report now** in Reports: background, read-only committed-state snapshots even during an active operation, including media-only projects, saved in `reports/manual/`. A separate report export does not interrupt downloads or scans.
- Resume preserves the selected direct/external media phase. GUI and CLI explicitly distinguish `incomplete` operations from a successful report export.

For existing projects, run **Rescan existing downloads with selected keyword sets** to refresh matches and snippets from saved files. Choose a minimum score of 1 and set the ranked match and snippet limits to 0 for the full eligible output. Summary reports show threshold, exclusion and required-term counts.

A normal download pass can finish with confirmed missing or archive-blocked captures recorded in Errors. These unavailable captures do not require **Resume incomplete**; they are still failures, never saved bodies. Transient failures recover automatically in fair, bounded sweeps. Unverified indexing, remaining retryable captures, size-limit refusals, and local failures still leave the operation incomplete. With Summary enabled, `reports/indexing_status.tsv` lists the selected targets, unfinished scopes, and last recorded reasons. Target retry time excludes turns spent waiting behind other targets.

An eight-requests-per-second admission target is **not** a guarantee of eight saved captures per second on the live Internet Archive. Checkpoint safety and correct coverage take priority over throughput.

Automatic Research Intelligence indexing is optional and off by default, including in the example project. Its checkbox is in **Research intelligence**; **Build / refresh index** remains available for a manual build. Existing projects retain an explicitly saved choice. See the [pipeline audit](docs/V127_PIPELINE_AUDIT.md) for embedded-media improvements, CDX failure handling, measurements and remaining limits.

## Index media URLs from a domain list

Select **Index media URLs from a domain list** and press **Start**. Select a UTF-8 `.txt` file with one `*.example.com/*` entry per line, choose **Images** or **Videos**, and set your date range. The default is 1996 through the current year. Each entry covers the named domain and its subdomains. The default minimum CDX request spacing for this operation is 0.75 seconds (CLI: override with `--requests-per-second`). Shared Wayback restrictions can extend the wait. Other operations retain their existing defaults.

Scout reads the whole inclusive range through the public CDX metadata endpoint. The GUI writes candidate originals to `indexed_urls.txt` under `reports/domain-media-index`. The CLI uses the output directory you supply. Resume with the same input bytes, media type, dates and output directory. The private v3 checkpoint keeps earlier v1 and v2 inventories separate. Stop Scout before moving or editing the output. Missing, replaced, modified-tail and short files stop recovery. The tail check cannot detect arbitrary interior edits.

Each line preserves the provider's spelling and escaping. Duplicates within the current key are suppressed up to 256 originals or 32 KiB. Overflow, different keys, overlapping input domains and retraversal can produce duplicate lines. Counts describe lines, not globally distinct files. Overlapping domains remain independent, including exclusions. A completed traversal does not establish that the provider exposed every record. Recent deltas and forward shifts can escape detection. An incomplete result retains unresolved work. No replay bodies are fetched. During discovery, **Write report now** exports the latest committed counters and output offset to a JSON snapshot alongside the inventory. It does not query the ordinary project database.

## v1.4.0 candidate changes

* The shared host gate retains provider restrictions. Isolated bare 503s use item retries. Sustained failures can trigger a single recovery probe after a fixed pause. Worker caps are unchanged. The media domain list operation has its own 0.75-second default spacing.
* Media retry adoption selects the newest eligible error by last observation and then ID. Text admission checks bounded due batches outside the writer lock and revalidates the claim inside it.
* Domain media discovery writes a growing TXT with transactional checkpoints. The unverified numbered implementation remains isolated. Production uses native JSON continuation keys. This candidate requires validation before release.

```bash
archive-scout discover-urls domains.txt --media videos --from 1996 --to 2026 --output-dir reports/domain-media-index
```

Media matching combines CDX MIME types with modern and historical filename extensions, including camera RAW, vector images, legacy video containers, and extensionless URLs labeled as media. Metadata-only matches are candidates. The format list draws on [IANA](https://www.iana.org/assignments/media-types), [MDN image formats](https://developer.mozilla.org/en-US/docs/Web/Media/Guides/Formats/Image_types), [MDN media containers](https://developer.mozilla.org/en-US/docs/Web/Media/Guides/Formats/Containers), [ImageMagick formats](https://imagemagick.org/formats/), [FFmpeg formats](https://ffmpeg.org/general.html#File-Formats), and the [Library of Congress Recommended Formats Statement](https://www.loc.gov/preservation/resources/rfs/format-pref-summary.html).

The legacy CLI `--url-filter` option still opens the original one-page search and its existing checkpoints. [Legacy discovery notes](docs/V131_DISCOVERY_AND_RESUME.md)

## v1.3.4 recovery changes

Indexing now shares connection-outage admission across the current operation, keeping unrelated targets and their retry budgets intact while a single eligible recovery probe checks the route. Body timeouts retain their transient classification, and the configured CDX read timeout is honored up to 180 seconds. Repeated stalls receive bounded automatic revisits; a repeatably invalid or unfinished scope remains visibly incomplete.

A continuation key is saved with the endpoint that issued it. For an older unfinished checkpoint whose endpoint was never recorded, Scout retains the old cursor as evidence and verifies that saved window from its beginning. Previously committed rows remain available. This can repeat part of an unfinished query; completed, unchanged, verified scopes remain reusable.

Replay avoids redundant library attempts after a definite connection refusal, retains explicit HTTP 429/503 restrictions, and detects process observation gaps. Interrupted turns retain their actual response evidence and resume without creating false connection incidents. Diagnostics distinguish logical outcomes, backend attempts, request calls and observed response headers; request calls are not claimed to be wire-level sends.

**Prevent automatic sleep during text acquisition (Windows)** is an optional Network setting and is off by default. While enabled, it requests protection against automatic system idle sleep during text acquisition and releases that request on Stop or completion. The request applies to the current power source, including battery. Leave it off to retain normal battery idle behavior. It does not request that the display stay on or prevent explicit manual sleep.

Frozen builds now embed a source manifest with the commit, runtime-source content hash, Python version and dependency versions. These are included in run diagnostics. See [v1.3.4 validation and patch instructions](docs/V134_RECOVERY_VALIDATION.md) for tests, measured limits and remaining deployment gates. Default workers and request spacing are unchanged.

### v1.3.4 follow-up add-on

Persistent replay now shares endpoint recovery credits across acquisition clients. Old completions cannot reopen a newer outage, and a definite refusal keeps the existing pooled backend available for later work. Mixed availability retains the configured worker ceiling; the follow-up does not enable automatic worker tuning.

Stop drains completed results, preserves sent-attempt accounting, and restores known unsent claims. HTTP restrictions take effect at response headers. Connection diagnostics now separate observed pooled reuse, new connection operations, response headers, and committed saves; retry backlog samples state whether counts are exact or lower bounds. See [follow-up validation and application notes](docs/V134_FOLLOWUP_VALIDATION.md). This add-on remains v1.3.4, schema 13.

## v1.3.0 large-project reliability

Dashboard refresh reads compact transaction-maintained summaries instead of repeatedly counting the complete inventory. Pending local scans use a keyset index rather than sorting project history on every batch. Unexpected scanner-supervisor failures stop further acquisition with completed files retained.

See [v1.3.0 validation and limits](docs/V130_SUSTAINABILITY.md). Local fixture measurements do not establish overnight live Wayback performance.

## Troubleshooting a project run

Scout writes runtime diagnostics to the project's `errors` folder when network diagnostics are enabled. `latest-run.json` names the newest run folder. That folder contains the effective settings, progress and resource timelines, detailed failures and retry times, representative early and recent failures, and text and media acquisition health. A stalled operation can also contain a thread-location snapshot. To share the evidence, ZIP the `errors` folder from the project that had the issue.

Scout retains four run folders and rotates their journals. Each run's overview records rotation, dropped records and final status when available. The folder contains archived URL paths and capture IDs for diagnosis. It redacts session IDs and secrets from request URLs and omits archived response bodies. The existing Diagnostics export remains available for an aggregate project report.

## Projects and compatibility

When reopening a media inventory from the previous v1.3.1 patch, run **Index media URLs only** once before a media download-only pass. Scout follows ordinary CDX continuation keys to verify earlier completion records and keeps saved media files and pending cursors. Automatic media indexing also verifies new numbered-page results before marking a target complete.

This normal-indexing update uses **SQLite schema 13**. Scout backs up supported older databases before upgrading. Existing captures, downloads, project settings and saved cursors stay available. On the next indexing run, Scout checks older completed empty queries and numbered-page scopes whose ordinary CDX coverage was uncertain. The database records the method that established completion and retains conflicting CDX observations. Use this build or a later compatible build to reopen an upgraded project.

Before replacing an installation, stop any active run and back up its project folder. Reopen the same `project.json`; there is no required project reindex. Old `Scout` CLI commands remain supported, and existing GUI preferences stored under the legacy `Scout` settings directory are recognized. See [Project migration](docs/MIGRATION.md), [Project recovery](docs/PROJECT_RECOVERY.md) and the [operations and report snapshot guide](docs/OPERATIONS.md).

## Development and verification

```bash
python -m pip install .
python scripts/verify_release.py
python scripts/run_tests.py --output validation/test-results
python scripts/benchmark_offline.py --cdx-rows 1000 --result-rows 100 --body-bytes 1024
```

The [CI test workflow](.github/workflows/tests.yml) covers Python 3.11/3.12 on Windows, Linux, Intel macOS, and Apple Silicon macOS. The [build workflow](.github/workflows/build-and-release.yml) creates platform-native packages, and verifies their contents. See [Architecture](docs/ARCHITECTURE.md), [Operations](docs/OPERATIONS.md), [Developer guide](docs/DEVELOPMENT.md), [Contributing](CONTRIBUTING.md), and [Security](SECURITY.md).

MIT-licensed. Not affiliated with the Internet Archive.

## v1.2.6 cumulative follow-up

Current-selection Rescan and media discovery, full-read evidence checks, earliest-media admission, current retry decisions, corrected scoring and hostname search, generation-safe analysis, verified merge/import identities, bounded maintenance state, and independent optional full-hostname domain extraction. See `docs/V126_AUDIT_IMPLEMENTATION.md` for changes, costs and remaining limits.

Projects migrate to schema 13 after a required backup. Keep an independent copy of project data.


### Text acquisition observability (v1.3.4 add-on)

The primary text-acquisition speed is **processed captures/sec**, a 30-second
wall-clock rate of newly committed terminal outcomes (validated retained bodies,
confirmed archive unavailability, non-text routing and legitimate policy skips).
The separate saved/sec field remains the archival throughput metric. Temporary
errors, requests, retries and existing terminal captures are not new progress.
Explicit rechecks that reopen a terminal capture subtract from net progression.
The acquisition average includes preparation and cooldown; the optional ETA uses
up to 15 minutes of observed progression and stops extrapolating during stalls.
Selected retry batches report their own scope, not whole-project completion.
Routine text updates are emitted at roughly five-second intervals; individual
health snapshots remain on disk, with one final operation line.

When network diagnostics are enabled, `diagnostics/runs/<run-id>/` stores bounded
structured histories linked to the existing Errors run ID. Sampled performance,
transport, scanning, resource, database and anomaly records are JSONL; summary
and environment are JSON. `diagnostics/latest.json` and `project_health.json`
identify the latest measured scope and last project counter sample. Configure
run retention with `ARCHIVE_SCOUT_DIAGNOSTIC_RUNS` (default 4, 1–32). Existing
Errors and standalone diagnostic paths remain compatible. No schema change.

Use **Export Audit Context** on the Dashboard or
`python run_cli.py run PROJECT_JSON --mode diagnostics` for the shareable ZIP.
The legacy `reports/diagnostics.zip` remains, mirrored into
`diagnostics/exports/audit-context.zip`. Export includes checksummed bounded
run histories, CSV views, sanitized settings, aggregate integrity/error evidence
and bounded structured failure details; it excludes capture bodies, raw logs,
the complete project DB and project.json. Review sensitive target/host metadata
before sharing. Unsupported measurements are absent/null, not guessed.
