# Archive Scout v1.3.4 — implementation and validation

**Prepared 12 December 2026 (America/New_York).** Validation timestamps are recorded in UTC in the accompanying results.

## 1. Release scope and decision

This patch is based on `Memory-of-Time/archive-scout` commit **92d840c78d89583a837ff41add6548ef0e5a94a1**, the v1.3.3 source reviewed by the audits. It implements the immediate CDX and Phoenix recovery changes, adds provenance and diagnostic accounting, and keeps SQLite **schema 13**. The deliverable is a replacement-file overlay for that repository. It contains source, tests, build-script updates and fresh validation evidence.

The patch is suitable for review, cross-platform CI and supervised validation. **It is not a certification of eight validated saves per second or unattended multi-day operation.** The required live-service, Windows power/suspension and 24–72-hour gates remain open. The existing integrity protections are retained.

Inputs used directly:

- Claude, `LARGE_INDEX_FINDINGS.md`: shared endpoint failures, body timeouts, continuation identity, count fallback, storage and counter semantics.
- Claude, `Phoenix-Followup-Audit.md` and `Phoenix-Followup-Evidence.md`: partial refusals, recovery admission, process pauses, accounting and worker-capacity observations.
- [Official engineering audit and release checklist — Revision 2](https://chatgpt.com/space/page_8878e0044ab081919b9a21494e186301): corrections to evidence attribution and the release acceptance gates.
- Supplied production error journals and the original `Archive_Scout_Audit.zip` fixture scripts. Production databases, retained bodies, Windows event logs and the original executables were not available.

Source baseline: [reviewed repository commit](https://github.com/Memory-of-Time/archive-scout/tree/92d840c78d89583a837ff41add6548ef0e5a94a1).

## 2. Applying the patch

1. Stop Archive Scout and preserve a backup of the installation and project folder.
2. Extract `ArchiveScout-1.3.4-Patch.zip`. Open the `ArchiveScout-1.3.4-Patch` folder.
3. Copy its repository files and folders into the repository root that contains `pyproject.toml`, merging folders and replacing the matching files. The top-level `archive_scout`, `scripts`, `tests`, `docs`, `packaging` and `.github` folders belong at that root. No patch-command or generated patch installer is needed.
4. For a Python installation, run `python -m pip install .` from the updated repository. For a packaged executable, rebuild through the repository's normal platform build workflow; copying Python files beside an existing frozen executable does not update that executable.
5. Reopen the same `project.json`. No project reset or database deletion is required. Keep existing request spacing and worker settings for the first supervised run.

The ZIP includes a file manifest with base and replacement hashes. It is an overlay, not a full repository or an executable release. If the repository has changed beyond the stated base, compare overlapping files before replacing them. No upstream commit, tag or release was published as part of this work.

### Existing continuation checkpoints

New CDX cursor checkpoints record their issuing endpoint in the same transaction as their rows. A new continuation remains pinned to that endpoint even if another path becomes available.

An older unfinished checkpoint may contain a token with no recorded issuer. The patch retains that token as evidence (`unattributed_resume_key`), keeps the saved rows, and conservatively starts verification of **that unfinished saved window** from its beginning. It does not claim cross-endpoint token portability. Some rows can therefore be seen again; existing capture identities handle their upsert. Completed, unchanged and verified scopes remain reusable without new CDX requests.

Schema 13 is unchanged. New plan fields are additive. The old per-target retry and error history remains available. Saved modern transport profiles are preserved across the version change, including a deliberate 0.75-second CDX interval, page grouping, worker count and replay interval.

## 3. Implemented changes and audit disposition

| Audit concern | v1.3.4 behavior | Scope and limits |
|---|---|---|
| Large index F1 / R2 IX-1: one outage becomes hundreds of target failures | One operation-owned endpoint admission state coordinates ordinary CDX paths. Corroborated setup failures close new admission, already-admitted work can settle, and one eligible probe checks recovery with bounded backoff. Setup failures and circuit waits do not consume target attempts. A newer answered response prevents an older setup failure from closing the route. | Connection setup and explicit HTTP service restrictions remain separate. Local queue maintenance and committed progress remain available. This does not identify where a refusal originated. |
| Large index F2 / R2 IX-2: timeout becomes malformed content | A timeout after headers preserves response-start and read-timeout evidence and remains transient. Incomplete transfers cannot commit rows. Genuine complete invalid documents remain visible as invalid. Repeated stalls receive up to three additional bounded automatic recovery rounds before remaining `server_stall` incomplete. | Bounded retries cannot make a permanently unanswerable query complete. A later Resume can revisit unfinished work. |
| Large index F3b / R2 IX-3: endpoint rotation with a cursor | Persist issuer, cursor and rows together; pin subsequent continuation calls. Reject an invalid stored issuer. Handle unknown legacy issuers through conservative saved-window verification. | No undocumented token portability assumption and no deletion of committed inventory. |
| Large index F4.1: hidden 120-second cap | Honor configured CDX read timeouts within the supported 30–180-second range. | A longer timeout may occupy workers longer. It is not evidence that a specific live query will finish. Run settings record the configured value; separate effective connect/read/total budget telemetry remains open. |
| Large index F3 / R2 IX-4: unusable count detour | Cache only the observed header-plus-null-row count failure by endpoint and actual query shape. Cache expires after 24 hours and contains at most 256 entries. Preserve strict count parsing and query filters/collapse. Report count fallback separately from actual numbered-page traversal. | Arbitrary malformed responses are not cached as a capability result. The null shape is not treated as zero pages. |
| Empty and terminal coverage | A blank text 200 needs a valid JSON confirmation from the same endpoint before empty coverage is accepted. Valid empty JSON remains valid. Empty pages with a nonterminal cursor keep their continuation. Completed unchanged verified reruns send zero requests in fixtures. | `rows_stored` remains an upsert-event count, not a count of new unique identities. |
| Large index F6: ambiguous counters | Final status always reports queue conservation counters with saved-window and target units distinguished. Report owner processing time separately from request wall time. In-flight plus buffered page results remain bounded by the effective worker limit. | No new claim of unique inventory size based on summed page counters. Unique inserted-versus-updated accounting, oldest outstanding scope, deferred-reason totals and full owner/write profiling remain deferred. |
| Phoenix F2 / R2 AS-04: redundant refusal fallback and recovery races | A definite refusal ends same-route library fallback for that turn. Ambiguous curl code 7, TLS, reset and protocol faults can still use appropriate fallback. Partial answered traffic prevents a false new global incident. A single recovery probe lease is retained across backend reopen and confirmation, including stale-result races. | No attribution to an archive edge, ISP or Windows retransmission mechanism is made from application logs alone. |
| Phoenix F3: process pause creates false failures | A bounded process observation-gap monitor is shared with worker checks. A genuinely overdue failed turn overlapping a recorded gap can become `interrupted_by_pause`, retaining the raw failure, bytes, headers and turn ID. Its prior capture state and attempt debit are restored; existing errors and retry history remain. | Observation gaps do not prove sleep. Complete but unpublished bodies at the final deadline boundary may still need reacquisition. Native Windows suspend/resume remains unverified. |
| Phoenix F4: attempts versus requests | Separate logical admissions/outcomes, backend attempts, request calls, observed headers/status, failure phases and proven-unsent refunds. Only a whole logical turn with no observed headers and all physical calls proven unsent qualifies for a setup refund. | Request calls are not wire-send or TCP-connection counts. No physical send is invented from entering a backend function. |
| Explicit 429/503 restrictions | Control responses and Retry-After stay authoritative even when a process gap overlaps the turn. HostGate embargoes remain independent of local pause and endpoint recovery. | Pause handling never grants permission to bypass a service restriction. |
| Optional keep-awake | Add `network.keep_system_awake` and its GUI setting. Windows execution state is acquired and released on the owning thread, nested calls preserve prior state, and cleanup covers Stop and exceptions. | **Off by default.** This is an explicit opt-in to idle-sleep inhibition during text acquisition and applies on battery too. It does not request a lit display or prevent manual sleep. Native `powercfg /requests` verification remains open. |
| Build attribution | Generate and embed the commit, dirty status, runtime-source SHA-256, source file hashes, Python/platform and dependency versions. Include compact provenance in diagnostics. Source runs hash their actual source instead of trusting a stale generated manifest. | This is traceability, not signing or binary attestation. It cannot retrospectively identify the source of old executables. |

### Changes deliberately left conditional

The audits make heavy/light CDX lanes and database trigger/WAL restructuring conditional on measurements. Neither is introduced here. The existing memory guard remains; a setting of ten CDX workers does not guarantee ten concurrent requests when the response reservation budget permits fewer. The page-result bound is tightened without removing that guard.

Replay still defaults to ten workers and 0.125-second request spacing. Existing user choices remain intact. The capacity experiment below demonstrates concurrency headroom in one local latency mix; it does not justify changing all installations' defaults or service pacing.

Media discovery, capture-match provenance and legacy URL exports remain in place. A filtered CDX inventory is not reclassified as complete video discovery. The requested 100/1,000-domain media evidence gate needs a separate representative run.

## 4. Validation environment and evidence

All automated network fixtures used localhost or deterministic mocks. No live Wayback workload was generated. The primary environment was Linux x86-64, Python **3.12.16**. The full installed dependency versions are recorded in the provenance evidence. Each benchmark retains its actual source identity. Some fixtures preceded the final saved-version compatibility cleanup; that cleanup changes only recognition of legacy versus deliberately saved transport profiles. The measured downloader, transport and CDX recovery paths were not changed afterward. The final regression suite and frozen-build smoke validate the shipped runtime tree. `socksio` was installed only to support this execution environment's proxy setting; the project's dependency policy was not changed for it.

GUI tests used a real Tk connection to Xvfb at 1280×800. The environment blocked Unix-domain display sockets, so Xvfb was reached through a local TCP display. This is Linux GUI validation, not a Windows or macOS GUI result.

### Test suite and static checks

The final canonical suite ran **1,025 tests in 283.107 seconds**, with **zero failures, zero errors and zero skips**, including the GUI tests on the virtual display. This includes **63 new v1.3.4 tests** covering CDX recovery, transport/pause handling, owner lifecycle, build provenance and saved-project compatibility.

A separate 33-test release/configuration batch also passes, including historical `prerelease` migration and 35 modern transport profiles with save/reopen round trips. All 290 Python source files parse; `pip check`, release metadata checks, Linux/macOS shell syntax and whitespace checks pass.

During finalization, the release assertions were advanced to 1.3.4, a virtual-clock fixture was isolated from process-wide pacing/embargo state, and simulated frozen/source provenance tests were isolated from the real diagnostics cache. Their behavior assertions were retained. The final canonical result above is a fresh full run after those corrections, not a sum of passing subsets.

Evidence: `validation/v134/final-tests/summary.json` and `tests.log`, `release-compatibility.log`, `static-checks.json`, `cdx-clock-isolation.log` and `build-provenance-cache-isolation.log`.

Release checks validate public version **1.3.4**, Windows numeric version `(1, 3, 4, 0)`, schema 13, CLI aliases, assets, installer paths, build manifest generation and embedding, and CI commands. Python sources are parsed, installed requirements are checked, Linux/macOS shell syntax is checked, and the diff is checked with the repository's existing CRLF files allowed.

### Original 18-case evidence matrix

`scripts/audit_digest_fixtures.py` preserves the original audit fixture and its source SHA-256 attribution. **All 18 cases pass:** eight valid accepts, six rejects, two accepts with explicitly unverified archive-digest comparison, and two unverifiable cases that remain unpublished.

The fixture independently rehashes all ten published files and compares file sizes and hashes with document and payload-evidence rows. None of the eight rejected/unverifiable cases is published. Archived compression proof bundles are checked independently: retained encoded bytes, each decoded layer's size/hash, the declared CDX digest layer, capture identity and proof-manifest identity must agree. These checks include plain/gzip/deflate/nested coding, substituted content, wrong digests, truncated transfers, misleading coding headers and unsupported or missing archive digests.

A category of `accept_unverified` is retained as such; it is not counted as a digest-verified capture. This matrix protects the pre-existing interpretation policy rather than silently tightening or weakening it.

Evidence: `validation/v134/r2-digest-18.json`.

### Actual 150-second process suspension

`scripts/benchmark_process_pause.py` runs real `download_archive` in a child with the default 20-second replay budget and 30-second gap threshold. Its independent parent server remains active. After HTTP 200 headers arrive, the child receives SIGSTOP. The server advertises 52,881 bytes but sends 26,440 bytes before closing the first response. SIGCONT follows an actual **150.000350-second** hold.

All eleven checks pass. The resumed acquisition completes in **0.114129 seconds** after SIGCONT in this fixture. It records one pause, one interrupted outcome, two actual server requests, two observed 200 responses, one final hash-verified publication and one charged capture attempt. There are no new error rows, retry rows, HostGate incidents, transport incidents or unsent refunds. The interrupted record keeps the response status, original headers, partial byte count/hash and turn ID; it correctly reports `proven_no_request_sent=false`.

A separate test covers twelve combinations of three backends, 429/503 and GET/streamed download. A simulated 150-second observation gap after response headers does not remove the response or its 60-second Retry-After embargo. The subsequent capture starts no request while embargoed.

Evidence: `validation/v134/process-pause-150s.json` and `pause-throttle-regression.log`. The actual process suspension was Linux-only.

### Fresh work against scattered historical errors

The original retry-fairness fixture uses matched populations: 58,800 completed history rows, 1,200 failing historical residues and 20,000 fresh candidates. The control puts residues at the tail; the other layout scatters them through history. Both run sequentially for 45 seconds with ten workers, 0.125-second spacing, 0.3-second successful responses and 1.5-second failing responses.

The control saved **316** fresh captures at **6.991/s**; the scattered arm saved **317** at **6.847/s**, **97.94%** of control. Fresh work was the first started replay turn and server request 1 in both. Historical retries still received 39/40 requests. The retained files and evidence hashes agree, and neither operation raised an exception. These are short fixture results, including stop/drain time; they do not establish multi-day fairness under every project layout.

Evidence: `validation/v134/r2-fresh-control.json` and `r2-fresh-scattered.json`. The control's original `--done` argument counts completed rows, while the scattered form includes residue positions; arguments were adjusted to make their actual populations equal.

### Forced crash and resume

`scripts/benchmark_kill_resume.py` preserves the original crash fixture's bodies and timing and adds read-only checkpoint inspection, independent expected identities, per-launch source identity and strict final reconciliation.

All **20 of 20** requested child processes were actually terminated with SIGKILL (return code -9). A final uninterrupted pass produced exactly **6,000 downloaded and scanned captures**, 6,000 unique document/capture identities and 6,000 unique matching scan records. Every retained body matches its independent expected hash. No previously committed identity was lost or changed at a checkpoint. There are zero missing files, bad hashes, staging leftovers, unresolved errors or foreign-key errors.

The independent parent server saw **6,038 requests** for 6,000 captures (1.006×); repeat requests across crashes are recorded rather than hidden. Total elapsed time was **259.566 seconds**, of which 221.7 seconds was the final completion pass. All 21 child launches used the same recorded runtime-source identity. This fixture used its original eight workers and **0.02-second localhost-only pacing**; its rate is not a production pacing or throughput result.

Evidence: `validation/v134/r2-kill-resume-20.json` and its log. This is actual Linux process-kill recovery, not an operating-system power-loss or Windows crash result.

### Delayed replay capacity

The real downloader fixture used 240 distinct synthetic captures per arm, 46 KB bodies, deterministic lognormal response latency with a two-second median, and three expected HTTP 404s. Each arm produced **237** saves independently verified against expected SHA-256 values, exactly 240 server requests and a successful SQLite integrity check. Request spacing stayed 0.125 seconds.

| Source / workers | End-to-end validated saves/s | Early / middle / late saves/s | CPU seconds | Peak RSS MiB |
|---|---:|---|---:|---:|
| Base v1.3.3 / 10 | 4.519 | 4.517 / 4.596 / 4.448 | 1.215 | 44.3 |
| v1.3.4 / 10 | 4.516 | 4.500 / 4.545 / 4.503 | 1.363 | 43.2 |
| v1.3.4 / 16 | 6.706 | 6.444 / 6.854 / 6.840 | 1.451 | 47.5 |
| v1.3.4 / 20 | 7.203 | 6.698 / 7.863 / 7.147 | 1.618 | 49.0 |
| v1.3.4 / 24 | 7.329 | 6.655 / 7.794 / 7.659 | 1.681 | 50.4 |

The baseline and patched ten-worker arms differ by about 0.07% in this single comparison, with no demonstrated material healthy-path regression. Larger worker counts improve throughput in this latency mix, with diminishing improvement between 20 and 24. Durations were approximately 32–52 seconds. Startup and final drain are included. These were acquisition-only arms; they do not establish scan-load, disk-pressure, WAL-growth, refusal-rate or overnight behavior at higher concurrency. No confidence interval is claimed from single arms.

Physical starts and successful saves have different denominators. At 0.125-second minimum spacing, the nominal physical-start ceiling is eight per second; failures, redirects and additional attempts can reduce useful saves. The audit's approximate 93% logical yield cannot simply be multiplied by physical-start rate without matching the populations.

Evidence: `validation/v134/latency-*.json`. Reproduce with `scripts/benchmark_replay_latency.py` against the requested source root and worker count.

### Three-million-row selected-retry startup

A synthetic database containing **3,000,000 saved historical capture/document rows** was used with 90 selected new captures. First request arrived after **0.04096 seconds**, first verified save after **0.04715 seconds**, and all 90 were saved, independently hashed and scanned in **11.19494 seconds**. At 30/60/90 saves the process peak RSS was approximately 124.7/125.6/125.9 MiB; process CPU total was 1.719 seconds.

This verifies the selected-retry startup path against a large history. Historical rows did not have corresponding body files. It is **not** a measurement of full-inventory cold startup, a 20-launch p95, real Windows disk performance, 100k-row CDX writes at five million rows or scanning three million retained bodies.

Evidence: `validation/v134/startup-3m-v134.json`; existing `scripts/benchmark_saved_text_startup.py`.

### Frozen build and package verification

The actual Linux `run_cli.py` entry point was frozen with PyInstaller **6.21.0** using the repository's CLI build options. It passed **13** smoke checks while running outside the checkout, with `PYTHONPATH` and `PYTHONHOME` removed: help, project creation, status, an offline report, a local-hash research index and final status.

A real frozen operation's diagnostic record reports `provenance_source=embedded_build_manifest`. All **139** runtime-source file hashes, source commit, dirty flag, Python and **16** dependency-version fields match the generated manifest and source. Runtime-source SHA-256: `cddab226bdc181645758e2ed8cf43ce3507964f933711da8d10fbbd32871cb07`. The build is correctly marked dirty because these replacement files have not been committed to the base repository.

The only PyInstaller warning concerned optional urllib3 Emscripten support requiring the browser-only `js` module. The Linux CLI build and exercised operations succeeded. The binary is a validation artifact and is not part of the source patch. No native Windows/macOS or frozen-GUI build was performed.

Evidence: `validation/v134/frozen-smoke.json`, `frozen-smoke.log`, `frozen-build.log` and `frozen-build-manifest.json`.

The ZIP was extracted and its **48 changed/new repository files** applied to a fresh export of the exact base commit. Every supplied file matches its SHA-256 manifest and working-source counterpart. ZIP CRC validation passes, and the resulting runtime-source hash exactly matches the final frozen-build manifest.

From that extracted overlay, release verification and parsing of all 290 Python source files pass. The complete **63-test v1.3.4 regression group passes in 7.325 seconds**, including the GUI setting on a real virtual display. Documentation and evidence were then finalized; the final archive was extracted again and every included hash rechecked. Generated bytecode, build outputs, raw historical audit bundles and production project data are excluded.

Evidence: `validation/v134/overlay-static-check.json` and `overlay-tests.log`; file/base hashes are in the root `PATCH-MANIFEST.json`.

## 5. Remaining acceptance gates

| Gate | Current status | Evidence still needed |
|---|---|---|
| CDX outage, cursor integrity and bounded recovery | Covered by targeted deterministic fixtures and regression suite. | Representative live-service behavior, particularly expensive broad scopes, and Stop latency while the operating system itself is blocked in DNS/socket work. The 125-second delayed-response comparison uses a virtual clock, not a real 125-second network transfer. |
| Original text-evidence matrix | Original 18 cases rerun with independent file/evidence checks. | Broader production bodies and all media paths; this is not universal format certification. |
| Pause/refusal protection | Actual Linux 150-second suspension plus backend/race/throttle fixtures. | Windows native suspension, sleep/standby events and power-request lifecycle on the user's machine. |
| Fresh work and interruption | Matched scattered-error comparison and forced-crash fixture. | Long production runs with different retry populations and disk behavior. |
| Higher worker capacity | Local 10/16/20/24 comparison at fixed pacing. | Controlled refusal bursts plus large bodies, scanning, disk pressure, WAL size and healthy/early/middle/late live observations before changing defaults. |
| Database scaling | Selected-retry test at three million history rows. | Twenty comparable full launches with p95 first verified save under 30 seconds; 100k-row CDX commit profiling near five million rows against the proposed five-second engineering target. |
| Media completeness | Existing routing, discovery and provenance regressions retained. | The 100 then 1,000 varied-domain runs, independent known positives and alternate/extensionless/embedded coverage. |
| Native distribution | Linux frozen CLI smoke validation; cross-platform scripts/metadata checked. | Windows/macOS frozen builds and the GitHub OS/Python test matrix for these exact files. |
| Multi-day deployment | Open. | A 24-hour controlled soak followed by 48–72 hours with interruption/resume and independent identity/hash reconciliation. |
| Eight validated saves per second | Not established. | A permitted representative live run yielding 691,200 unique verified new captures over 24 hours, with hourly rates and wall-clock losses disclosed. |

No current production project was reset or altered during validation. Old errors and unavailable captures remain evidence. Confirmed missing/redirect outcomes remain separate from validated saved bytes. The patch does not claim that a temporary service failure is a target-specific permanent loss, or that a short localhost benchmark establishes the long-run target.
