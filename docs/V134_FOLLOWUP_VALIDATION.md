# Archive Scout v1.3.4 follow-up validation

13 December 2026 · Version 1.3.4 · Schema 13

## Scope and application

This add-on extends the earlier v1.3.4 patch files. Its baseline is the published
repository commit `c6f4f7e8278b8c2449f402eccef1bb67590a0e4f`, including the CI
corrections. The public version and database schema stay unchanged.

The ZIP contains replacement files in their normal repository folders. Apply
them over the previous v1.3.4 patch set or that repository revision, replacing
matching files and adding the new ones. The three files from the CI add-on are
included at their current revisions, so a separate application of that add-on
is unnecessary. Reapplying older patch files afterward would undo newer fixes.

Close Scout before updating the source. For a packaged Windows application,
rebuild using the existing Windows build script and use the resulting executable;
copying Python source beside an old frozen executable does not update that
executable. Reopen the same project and settings. No reindex, schema migration,
project database replacement, or worker/spacing change is required.

## Decisions from the audits

The inputs were Claude's `PHOENIX_V134_OVERNIGHT_FINDINGS.md` and `EVIDENCE.md`,
plus Astra's completed `ARCHIVE_SCOUT_OFFICIAL_AUDIT_R3.md` and `PATCH_SPEC.md`.
The R3 files were retrieved separately from the older Revision 1 attachment.
All 484 checksums in the overnight context bundle were verified. A fresh GitHub
tree read matched all 367 included source blobs. The only omitted tracked blob
is the compiled test cache listed in the source verification record.

Both audits identify an actual stale-completion race and insufficient connection
observations. Their partial-failure controller recommendations differ. R3's
refusal-fraction cuts are a proposed trial algorithm; Claude's independent-loss
experiments found severe throughput loss from that class of controller. This
patch implements endpoint outage coordination, evidence fences, and diagnostics.
It preserves the configured concurrency while replies continue and does not
enable refusal-fraction AIMD, automatic A/B trials, or automatic worker increases.

### Implemented behavior

1. **Generation and probe ownership.** A completion must match the current
   backend generation and opaque probe serial before changing scheduling state.
   Old responses retain their physical and validation evidence, but cannot
   reopen a newer cooldown, change backend preference, or release a replacement
   probe. The reproduced baseline race changed zero slots to ten after an old
   success; the patched reproduction remains at zero.
2. **Shared endpoint admission.** Persistent replay clients share a bounded
   process-wide coordinator. Owners reserve credits before database claims and
   release them after worker termination. Definite refusals affect endpoint
   recovery, without treating another HTTP library as a different network route.
   Mixed availability retains the existing ceiling. Closure requires at least
   six distinct refused turns spanning ten seconds and no reply within the
   preceding thirty seconds. A closed route uses one actual eligible capture as
   its probe; two current-generation qualifying responses restore ordinary
   admission. Failed probes back off up to sixty seconds. Server deadlines take
   precedence. No lease expires into an overlapping live request.
3. **Physical-call checks.** Admission is checked again after pacing and before
   each actual library call, redirect hop, fallback, and Range request. A revoked
   unused claim is parked and refunded. A turn with an earlier request keeps its
   send evidence and remains charged. Starting an active-budget clock alone is
   not evidence that a request was sent.
4. **Service controls.** HTTP 429 and applicable HTTP 503 restrictions apply at
   first headers, before body handling or recovery votes. A delayed return does
   not restart the original Retry-After duration. If the cooldown journal write
   fails, the process retains its local embargo, reports the error type and
   unconfirmed persistence, and propagates the original error. This local
   protection does not imply cross-process or restart durability when storage
   is unavailable.
5. **Stop and exceptional cleanup.** Graceful Stop drains accepted futures and
   commits validated results that finished before Stop. Queued, unstarted, and
   conclusively unsent claims recover their prior state and debit. Sent or
   answered work retains its debit. Executor rejection restores committed but
   unsubmitted claims. An unexpected owner error drains workers before releasing
   credits; validated receipts remain available for the existing reopen/adoption
   path. A crash alone never proves that a request was unsent.
6. **Connection observations.** HTTPX and urllib3 record instrumented connect
   operations and observed pooled uses/reuses. curl reports successful new
   connections from its own write-out; its failed-dial count remains unknown.
   Per-backend response status, Connection/Keep-Alive headers, and committed-save
   counts are separate. Per-second buckets are bounded. Undefined ratios are
   null, and recent event ratios are not probabilities or SYN-packet counts.
7. **Ambiguous curl setup.** A generic curl exit 7 can suppress redundant
   fallback only when an explicitly direct route has a recent definite refusal
   for the same endpoint. It does not create proof for an attempt refund.
   Environment-dependent or otherwise unproven routes retain their fallback.
8. **Retry and timing diagnostics.** Backlog sampling reads at most 4,097 ordered
   index entries and caches the result for thirty seconds. Counts explicitly
   distinguish exact values from lower bounds and describe project schedules,
   including in-flight schedules, rather than a selected scope's ready queue.
   Worker starts, actual network turns, and permitted ceilings are distinct.
   The configured failure threshold reaches constructed transports. CDX duration
   pairs use a high-resolution monotonic clock; due times and deadlines retain
   their existing clock domain. The timing regression uses deterministic values.

The retry sampling cap limits diagnostics only; it does not truncate the retry
queue or drop capture eligibility. Route counters cover the shared endpoint
across clients and retry batches. Per-backend observations describe a transport,
while durable-save counters come from committed owner outcomes.

## Preserved contracts

The patch retains exact replay identity checks, comparable CDX digest validation,
layered encoding proof, atomic publication and receipts, unresolved/held states,
text/media routing, scanner independence, fair retry interleaving, saved project
and GUI/CLI settings, issuer-bound CDX cursors, index-before-download behavior,
explicit request pacing, and the user's worker ceiling. Confirmed unavailable
outcomes remain processed progress; they are not counted as validated saves.

No new database schema, retry queue, third-party dependency, automatic workload
trial against Wayback, live-service request, GitHub push, or release publication
was introduced by this work. The new route registry is process-local, bounded
to 128 normal endpoints plus one conservative overflow coordinator. It is not
a claim of fleet-wide admission control.

## Validation results

### Correctness and compatibility

| Check | Observed result |
|---|---|
| Full suite on the final shipped runtime source | **1,068 tests; 0 failures, 0 errors, 0 skips**, 289.206 seconds |
| GUI tests | Executed using real Tk on Linux with Xvfb; none skipped |
| Digest and representation matrix | **18 of 18 cases passed**; required rejection/withholding behavior preserved |
| Package installation | Built and installed `archive_scout-1.3.4-py3-none-any.whl` successfully |
| Release metadata | Version, installers, assets, aliases and workflow checks passed; schema 13 |
| Offline operation fixture | 1,000 CDX rows inserted; repeated ingest produced zero changed writes and zero duplicate work |
| Source provenance | 367 supplied source blobs matched the published GitHub tree; 484 context checksums verified |
| Overlay compatibility | Both previous-patch and published-source overlays matched all 141 runtime source/metadata files |

The final suite includes stale completion and replacement probe races, shared
credit ownership, cancellation before and after send, executor rejection,
exceptional owner cleanup, first-header restrictions, journal failure, real
connection reuse, representation rejection, bounded retry sampling, legacy
injected-gate compatibility, and existing GUI/CLI/project behavior. The legacy
gate cases use actual HTTPX loopback replies for both GET and file download.
A three-second restriction with 1.25 seconds of elapsed response handling retains
1.75 seconds, without applying a second pause. Production gate deadlines remain
authoritative.

Some existing fixtures needed to reflect the corrected contract: a stale success
must remain fenced; an outage must recover independently of which HTTP library
is chosen; redirect revocation must occur after the observed first hop; and the
post-claim Stop case must actually close admission after the database claim.
Their identity, result retention, retry and accounting assertions remain active.

### Healthy throughput

All six paired runs retained and independently verified **237 expected files**,
recorded the same **three expected unavailable responses**, sent exactly 240
requests, and passed SQLite integrity checks. Ten workers and the existing
125 ms request spacing were retained.

| Seed | Before: validated saves/sec | Add-on: validated saves/sec | Relative difference |
|---|---:|---:|---:|
| 17 | 4.533 | 4.538 | +0.11% |
| 31 | 4.477 | 4.469 | -0.17% |
| 47 | 4.448 | 4.477 | +0.65% |

The median was **4.477 before and 4.477 after**
(+0.00%). This is effectively unchanged within the
limits of these short local runs. Candidate early/middle/late segment rates span
4.323–4.623 validated saves/sec. These figures do not measure
the external archive service or establish an eight-save-per-second result.

### Refusals, restoration, scanner progress and Stop

The rates below include the measured Stop drain time. Every retained file passed
the independent SHA-256 check; all databases passed SQLite integrity checks.
No candidate run retained an uncommitted file or left a capture in `downloading`.

| Fixture | Committed validated saves, before → after | Saves/sec, before → after | Scanned, before → after | `downloading` after Stop, before → after |
|---|---:|---:|---:|---:|
| 65% independent refusal, seed 17 | 59 → 67 | 1.272 → 1.415 | 59 → 66 | 8 → 0 |
| 65% independent refusal, seed 31 | 60 → 62 | 1.265 → 1.320 | 60 → 62 | 9 → 0 |
| 65% independent refusal, seed 47 | 33 → 64 | 0.713 → 1.356 | 33 → 64 | 3 → 0 |
| 20-second complete outage, then restoration | 86 → 78 | 1.831 → 1.664 | 86 → 78 | 9 → 0 |

The median rate over the three mixed-refusal seeds was 1.265
before and 1.356 after (+7.22%).
The results include both admission behavior and improved retention of work at
Stop; they do not isolate a general network-efficiency gain. Seed 17 retained
one valid file as `downloaded_unscanned` when Stop interrupted scanning. That
state remains eligible for scanning on resume and was not reported as scanned.
Candidate Stop drain times were at most 2.346 seconds in these fixtures.

**The complete-outage result is a real regression in this short workload.**
With 100% refusal for twenty seconds followed by healthy service, the add-on
made **53 refused dials versus 15**, left 42 retry schedules versus 5, and committed
**78 captures versus 86**. Its aggregate rate was 9.15% lower. The outage setting
overrides the mixed-refusal probability printed in the raw fixture metadata.

The ten-second outage window begins with the first completed refusal, so normal
admission continued until about 12.5 seconds. A probe began at 15.691 seconds,
failed after the simulated 2.44-second connect occupancy, and the next six-second
recovery wait put the next probe at 24.141 seconds. Two qualifying replies restored
full dispatch at 28.164 seconds, compared with 26.314 seconds before. The final
fifteen seconds received 75 versus 74 requests, which is consistent with recovery
of ordinary capacity rather than a continuing throughput penalty.

This cost comes from requiring sustained evidence before closing and coordinating
the recovery probes. It must be weighed against avoiding capacity collapse during
mixed availability. No parameter was fitted to this single twenty-second outage.
The patch improves evidence, ownership and Stop handling; these measurements do
not support claiming a universal outage-throughput improvement.

### Resource observations

The maximum sampled candidate peak RSS was 43.5 MiB in the healthy
runs and 56.9 MiB across the refusal/outage runs. CPU time, thread
counts and early/middle/late samples are included in each JSON record. The route
registry, observation buckets and retry sampling are bounded in code, but these
short samples do not prove absence of growth across millions of captures or
multiple days. Progress-callback phase totals can omit results committed during
the final Stop drain; use the final committed counts for outcome reconciliation.

The included full-suite summary and log were regenerated after the last runtime
compatibility correction. The two healthy measurements that began before that
correction were repeated, so every packaged candidate measurement uses the final
runtime source identified below.

## Reproduction and interpretation

The canonical full suite uses `python scripts/run_tests.py --output <directory>`.
Linux GUI checks require a working display; the recorded run used Tk with Xvfb.
The package includes the new unit tests and `scripts/benchmark_replay_refusals.py`.
The latter routes selected loopback dials to an actually closed listener and
receives native TCP refusals. Its optional 2.44-second refusal duration is an
explicit simulation of occupied connection time, not a native Windows test.
It creates independent digest-bearing bodies, runs the normal local scanner,
requests Stop, checks retained SHA-256 values and SQLite integrity, and records
the remaining capture states.

Healthy paired runs use the existing `benchmark_replay_latency.py`, ten workers,
125 ms pacing, 240 captures, median two-second synthetic latency, and seeds
17/31/47. Refusal runs use the same seeds, ten workers, 125 ms pacing, two-second
responses, a 65% independent refusal model, closed connections, and 45-second
acquisition windows plus actual Stop drain time. The outage arm refuses setup
for twenty seconds, restores service, and runs to the same forty-five-second
Stop. These are separate processes using an untouched published-source copy
and the candidate on the same host. Baselines ran first; this was not a
randomized, interleaved experiment. Event order changes as scheduling changes.

Recorded sample counts, realized refusals, retained/committed files, scanner
results, and drain time must be considered together. The short fixtures expose
mechanisms and local regressions. They do not establish a stable percentage
improvement on Wayback, locate the source of the production refusals, or prove
that external rejection depends on offered load.

## Remaining deployment evidence

The candidate still needs Windows/macOS CI and native Windows behavior checks,
then representative long-running use with retained diagnostics. No 24–72-hour
candidate soak or live overnight run was performed here. At ten workers the
matched healthy fixture remains a roughly four-to-five-save-per-second workload;
this patch does not certify eight validated saves per second over multiple days.

Connection metrics now allow a later run to distinguish pool reuse, new dial
operations, backend exposure, retry buildup, and validated output. Further pool
optimization, worker sizing, or adaptive admission should be based on those
observations and matched tests, while retaining current proof and service limits.

## Package verification

The archive contains **24 repository replacement/new files** in
their ordinary locations, plus the application instructions, a file manifest,
checksums and validation evidence. It contains no project databases or saved
captures.

The previous `ArchiveScout-1.3.4-Patch.zip` was reconstructed over its
`92d840c78d89583a837ff41add6548ef0e5a94a1` source baseline, then this add-on was
applied. All 141 runtime Python and distribution-metadata files matched
the candidate after CRLF-to-LF normalization. A separate application over the
audited `c6f4f7e8278b8c2449f402eccef1bb67590a0e4f` source matched those files byte
for byte. The existing CI corrections are included in their current form.

The final runtime source manifest SHA-256 is:

```
9f8ce86c281cde887ec1321a978f645de4331307be7db8c319b9d32410bcc1b0
```

`candidate-source-manifest.json` includes individual source hashes and dependency
versions. Its local inspection commit identifies an isolated source snapshot;
it is not a newly published GitHub commit. The manifest separately identifies
the actual audited repository baseline.

`PATCH_MANIFEST.json` lists every replacement and its published baseline hash.
`SHA256SUMS.txt` covers every packaged file except itself. Packaging validates
ZIP CRCs, all listed SHA-256 values, safe relative paths, and the absence of
database/cache payloads. The standalone validation Markdown is identical to
`docs/V134_FOLLOWUP_VALIDATION.md` inside the ZIP. Raw results are under
`validation/v134-followup/`.
