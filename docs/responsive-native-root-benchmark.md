# Native root drain: reproducible harness

Related to PR01/05/07/08/09/10 in the [roadmap](responsive-sync-roadmap.md) and
the [reviewed queue](responsive-root-planning.md). The harness is part of the
implementation, not proof of complete release readiness.

See the [desktop resume, push and mobile first pull measurements](sync-performance-2026-12-26.md)
for the separate `--case resume` diagnostic with offline edits.

## What actually runs

`plugin/scripts/bench-native-root.mjs` bundles the production TypeScript into
a separate instrumented Node child. Only Obsidian is replaced with a host
shell: `TFile`, cache, vault callbacks, Notice, and the requestUrl bridge. The
real `ObsetyncSyncEngine`, DesktopIO, journal, sync-base, root-intent, root
recovery/settlement, AEAD client, and packaged SIMD WASM execute. Each run
starts a separate Rust sync-server with its own storage/device identity on
OS-assigned IPv4 loopback ports. The default binary is the release build;
`--binary` can select another explicit build.

The server gained an explicit `run --bind-address <IP>` option; its default
remains `0.0.0.0`, and no running-server configuration changes. Addresses
returned after bind contain the ports actually assigned, so the harness does
not reserve and release a supposedly free port in advance. Enrollment uses
an admin listener owned by the harness; sync requests use the real AEAD
client. The bridge refuses foreign origins and does not follow redirects.

The default corpus contains 25,000 distinct 4-KiB notes, grouped into
directories of 256. File number and generation are embedded in each object.
Generation 1 is seeded on the client and server with every WASM index chunk.
After `engine.start()` and a local-content check, generation 2 is prepared
with hashes and journal IDs. All generation-2 content is initially absent on
the server. The measured workload starts with that prepared backlog; it is not
an end-to-end startup or initial-sync measurement.

At 10,000 files or more, and in `audit-edits` at any supported size, the
measured interval uses the production `reviewFullScan` / `confirmFullScan`
path. It includes the full scan, rehashing, push, local settlement, required
re-review and joined maintenance. Smaller quiet/edits/auto cases use an
explicit `pushPending()` instead. One legacy root seeds the fixture; measured
legacy root calls are forbidden. Short commits use durable outcomes with exact
journal cuts. This is report `native-node-root-reviewed-drain-v2`, not the old
v1 push-only experiment.

Cases:

- `quiet`: the prepared queue is unchanged during the drain. A protected run
  requires one review and confirmation, one planning pass, complete source
  re-stat at selection and accepted roots of at most 256 entries. The number
  of roots is observed; 98 is not a fixed v2 requirement.
- `edits`: after API admission of the first real commit, without holding the
  response or adding artificial RTT, native writes and 70 `create` callbacks
  run; the last note receives three more `modify` generations. In a protected
  run the changed set must invalidate the review; a fresh review and
  confirmation are required. Callback latency begins on entry to the
  registered handler, not before the file is saved. This is **not** a test of
  editing during the first full audit; that
  lifecycle is covered by the separate `audit-edits` diagnostic. The report
  aggregates exact-generation latency separately from path-free root placement:
  the ordinal of the last API admission at callback time, the ordinal of the
  exact accepted admission, and their difference. The next available
  admission has distance `1`; per-probe records and paths are not retained in
  the JSON.
- `auto-edits`: a separate diagnostic gate for native writes, vault callbacks,
  and the production `MaxLatencyCoalescer` automatic push path. After the
  single explicit initial-backlog drain (reviewed when protected), the first
  `create` callback must start auto-push within 5 seconds. At least one
  later callback must arrive while the first push is running. The additional
  work must trigger a follow-up. The fixture never calls `pushPending()` a
  second time. Success requires at least two automatic invocations,
  completion of the whole automatic chain
  within 60 seconds of the first automatic push, exact acceptance of every
  non-superseded generation, empty dirty/WAL/root owners, and zero
  rejection/observer overlap/miss counters. This measures Node timers.
  Obsidian and iOS lifecycle behavior require tests on the device.
- `audit-edits`: a separate v2 stale-review diagnostic. It injects the same
  wave after 256 input rows have been consumed during the first protected
  confirmation's materialization. Consumed rows are not necessarily physical
  stat calls. No root may be admitted before the wave completes; a stale stop
  must lead to a fresh review and confirmation before any new path is admitted.
  The checks require all 70 live cuts and all original bulk cuts exactly once,
  but do not require the v1 `[64, 6]` prefix or a particular root ordering.
  The report records per-root review/confirmation ordinals, entry and live-cut
  counts, and separate review/injection timings. This is synthetic Node/native
  filesystem evidence, not a device responsiveness result. Its summary labels
  current injection evidence as materialization rows; older v2 records that
  used physical stat calls remain explicitly labelled as such.

An invalidated protected review may be retried only for the expected stale
plan error, with the scope still current, up to three review attempts.
Unrelated review errors and leftover work fail the run. After the callback
writer completes, `edits` and `audit-edits` can make one additional explicit
`pushPending()` if work remains; that time is included. `auto-edits` instead
requires the joined automatic chain, with no second explicit drain.
Source/generation drift is tracked separately from review invalidation.

`diagnostics.sourceDriftCountersVersion` defines the counter semantics. In
v2, `sourceOrGenerationDrifts` equals the sum of `retentionsAccepted` and
`terminalFailures`: the former is observed exactly when the production
reviewed queue successfully decides to retain, and the latter at
`recordSyncFailure`. Old reports without the marker counted terminal failures
only; absent v2 fields in those reports do not mean zero retained drift.
Accepted retention means that the final decision to retry was accepted, not
that the next attempt itself completed. Completion is proved separately by
joined work, empty dirty/WAL/root-intent owners, an exact server snapshot, and
cold-process readback. The auto diagnostic additionally requires zero terminal
failures; a successful edits report can retain a recorded terminal drift after
its allowed retry.

## Measurements and verification

The harness records the number of full reviews and selected re-stat
operations, graphs actually created and selection visits, bounded claims,
completed host yields, root boundaries, native filesystem calls/bytes, and
network body bytes. Traversals and claims observe the real methods; they are
not a second queue algorithm. Instrumentation has explicit limit/drop/error
counters: success requires a complete observation set with no active,
unfinished methods.

The v2 audit case records the expected stale-review stops separately and
requires them to match the review invalidation counter. It does not assert
the historical `RootReviewPreempted` signal or the old prefix schedule.
Unexpected instrumented errors or incomplete observations fail the run.

Synchronous WASM `begin_candidate`, update, commit/abort, root/index exports,
and hashing are measured separately from actual-completion latency for
metadata/read, journal, base publication, API, and root runtime. This matters:
a root of 256 files does not itself bound an internal WASM graph walk.
Durations of nested methods cannot be added as independent wall time.

Each result defines the timing boundaries explicitly:

- `durationMs` starts after setup, generation-2 preparation and maintenance
  joins. It ends after the measured review/drain, callback work and final
  maintenance joins. If a background check started during cleanup, the
  fixture waits for the engine to be idle before sampling counters (10 s
  timeout). This includes any check batches that already overlapped the
  drain. The remaining verification runs outside this interval.
  `bulkFilesPerSecond` divides the prepared bulk count by
  this duration; the live cases also do additional work inside that interval.
- `review.reviewMs` sums calls to `reviewFullScan`; `review.confirmationMs`
  sums calls to `confirmFullScan`, including their scan and push work.
  `pushTiming.elapsedMs` sums observed `pushPending()` calls. These durations
  can overlap and are not additive. The review object is `null` for
  non-protected workloads.
- `startupCheckMs` is the time spent polling after `engine.start()` has
  returned until the local check is no longer pending and the engine is idle.
  `publicationCheckMs` is the same wait after `durationMs` ends. Both reject
  failed or changed files and time out after 300 seconds. Work may already
  have completed or overlapped earlier phases, so neither value measures the
  full check, and adding them to `durationMs` does not yield end-to-end time.
  They are per-run fields in `results`, not summary distributions.
- `firstRootAcceptedMs` and `lastRootAcceptedMs` start at the measured
  interval; callback latencies start at the synthetic callback, after the
  native write and probe hash. They are not save-to-paint or startup latency.

For the bounded live-probe set, path, journal epoch, own ID, and hash are
matched to the real accepted cut. Callback → journal completion, callback →
accepted server reply, and callback → durable-adapter ACK are separate. A
generation replaced by an accepted newer generation is not reported as an
exact published version. Passing requires the hash of the precise generation
named by the accepted watermark.

After the drain, the server returns a complete paged snapshot; every hash,
the semantic root, and stream sequence are checked. The measured child then
closes the engine, API, settings writer, and server. A **new process** reads
the same client files: it loads sync-base/journal/intents, requires an empty
WAL backlog and no pending intent, verifies every real source hash/stat,
rebuilds the complete packaged-WASM graph, and compares the final root. The
cold rebuild has its own timings; they are not part of the drain.

## Running it

The runner needs Node.js 20+, the plugin's installed dependencies,
`plugin/wasm/sync_core_simd.js` and `sync_core_simd_bg.wasm`, a SIMD-capable
host, Linux `/proc`, and loopback access. The selected server binary must be
compatible with the fixture.

Build the server from the project root, then run the benchmark from `plugin/`:

```sh
rtk proxy cargo build --release -p sync-server --bin sync-server --locked
cd plugin
rtk proxy node scripts/bench-native-root.mjs --check
rtk proxy node scripts/bench-native-root.mjs --smoke --case all
rtk proxy node scripts/bench-native-root.mjs --smoke --case auto-edits
rtk proxy node scripts/bench-native-root.mjs --smoke --case audit-edits
rtk proxy node scripts/bench-native-root.mjs --case all --runs 5 --output /tmp/obsetync-native-root-results-review-v2.json
# Optional full-corpus diagnostics, each a separate run:
rtk proxy node scripts/bench-native-root.mjs --case auto-edits --runs 1 --output /tmp/obsetync-native-root-results-auto-v2.json
rtk proxy node scripts/bench-native-root.mjs --case audit-edits --runs 1 --output /tmp/obsetync-native-root-results-audit-v2.json
```

`--case auto-edits` and `--case audit-edits` are explicit-only, report
`diagnosticOnly=true`, and are not included in `--case all`. Audit smoke uses
512 files so its injection occurs inside a materialization larger than 256
rows.

`--check` bundles only and starts no listener. `--smoke` uses 32 files and one
run except for the 512-file audit case. Defaults are 25,000 files and three
runs per case. `--files` accepts 32–25,000, `--runs` accepts 1–9, and
`--binary` accepts an absolute server path; `--smoke` cannot be combined with
`--files` or `--runs`. Audit requires more than 256 files. For `--case all`,
order alternates quiet→edits then edits→quiet; five repeats mean ten measured
children and a 3/2 first-order split.

V2 quiet/edits reports always have `localSamplingEligible=false`,
`localQualificationEligible=false`, `releaseEligible=false`, and an
unevaluated, non-passing result gate. The auto and audit reports are separate
diagnostics with all three eligibility flags false. The former 2,000 ms
exact-callback and three root-opportunity thresholds belong to the v1 local
qualification; they do not qualify this review-and-rescan workload. The
diagnostic success checks and exact final-state verification still apply.
Output is created exclusively at a matching
`/tmp/obsetync-native-root-results-*.json` path; an existing
report is not overwritten. Credentials and concrete file paths are not included
in JSON. Each measured/cold child is isolated from the previous Node/WASM heap.
The runner uses its own detached Linux process group and `/proc`: a signal or
timeout does not count as a successful drain. Graceful or forced termination
requires that no executable descendants remain; an unfinished owner produces
an explicit error and preserves the temporary fixtures. A forcibly killed
server is not reported as having passed orderly cleanup; its own temporary
storage may remain for separate inspection. Stop other project benchmarks and
builds first. Quiet/edits summaries retain previous median aliases and add
distributions; other diagnostic cases have their own summary fields. Across
isolated runs, p50 is the interpolated median and p95 is exact nearest-rank.
With at most nine runs, that p95 equals the maximum and is not presented as a
reliable population tail.
For edits and auto summaries, `perRunCallbackToExactAcceptedP95Ms` is the
distribution of each run's internal p95 for exact accepted generations, not
pooled callbacks; quiet has no callback samples. Quiet/edits also retains the
older `perRunCallbackToAcceptedP95Ms` accepted-cut alias. Audit v2 uses the summary
name `callbackToExactAcceptedP95Ms` for the same distribution. The root
admission opportunity summary likewise aggregates per-run internal p95 counts;
this is placement evidence, not wall-clock, network, or device latency. A
single run is not presented as statistics or an old/new performance
improvement.

## Historical v1 qualification and initial-review diagnostic

The following reports predate the current v2 protected review and are kept as
historical v1 evidence, not current-tree qualification or a comparable v2
baseline. The historical local qualification ran five isolated `quiet` and
five isolated `edits` processes against 25,000 files, alternating case order
in pairs. Raw report, if still available in the original temporary directory:
`/tmp/obsetync-native-root-results-qualification-preemption-r16.json`,
1,270,479 bytes, SHA-256
`0f78198e6a6186e03f30d65f9895daabca1ff935affe21183f83e1d9ddb12d99`;
instrumentation bundle SHA-256
`949c49c5c8a66c62b305a79ed58ef8b525bea01db0378021ebd3efcee05f1708`.

That historical report passed the then-current local deterministic
qualification: exact-generation callback p95 was 1,279.184 ms against the
2,000-ms limit, and exact root admission opportunity p95 was 3 against the
limit of 3. Quiet median drain was 115,252.600 ms at 216.915 files/s; edits
median drain was 119,894.049 ms at 208.517 files/s. Every measured and cold child verified the exact rebuilt
root, an empty journal and root-intent store, and zero source/generation drift,
terminal failure, unexpected failure, observer miss, or observer overlap.
Its recorded result set `localQualificationEligible=true`, but left
`releaseEligible=false`: it is not a real-device UI/RSS result or a
same-durability reference-pipeline comparison.

The separate historical v1 `audit-edits` diagnostic report for 25,000 files was
`/tmp/obsetync-native-root-results-audit-preemption-r15.json`, SHA-256
`501d0c00eac9d3d8414db9f4e3505b11451b251a71548a44270f8d907b3eb39e`.
In that earlier implementation it interrupted the first whole-review attempt,
published the bounded live prefix as roots `[64, 6]`, then completed exactly
one mandatory whole review and all 25,000 static entries. Cold verification
passed with no unfinished owner. Exact callback p95 was 2,432.294 ms, compared
with 7,325.154 ms before initial-review preemption. This was 432.294 ms above
the then-current local two-second target. Callback-to-initial-review-return p95 was 2,077.230 ms because the
synthetic injector deliberately awaited all 73 sequential journal writes
inside one host yield. The result is retained as an honest stress boundary;
it does not replace that earlier quiet/edits qualification or real Obsidian
input-to-paint evidence.

## Earlier v1 diagnostic run (not qualification)

After content-pack coalescing (`responsive-stage-228`) and bounded cleanup (`responsive-stage-230`), one
quiet run of the complete 25,000-file corpus was performed. The raw JSON has
SHA-256
`4a13a42a7c078b4c2fccddcfd7f9b05af176e90392c7b913ad83cdd1e45365c9`
and size 124,509 bytes; the instrumentation bundle SHA-256 is
`82268c8afdb30d0c389ba2cf16e70cc386b4af3219ece0f2e7aa5df3049d1bf9`.

The drain took 136,674.463 ms (182.916 files/s); the first root was accepted
after 6,148.768 ms and the last after 136,566.537 ms. The 98 content-check and
98 content-put calls each transferred no more than 256 objects; the entire
wire used 784 requests. Heartbeat p95 did not exceed 32 ms, with a maximum of
143.866 ms. The exact cold root, 25,000 source hashes, absence of a pending
journal and root intent, and zero drift, terminal failures, and unfinished
operations were verified.

This is a diagnostic observation: the report itself explicitly contains
`localSamplingEligible=false` and `releaseEligible=false` because the edits
case and five repeats of each case are absent. Compared with the single
previous `v1-safe-final` report, whose SHA-256 is
`313b907deaf6aa55386a4a3d621d516b5088f6da50dfa16740d1229ca9d6b3b9`,
duration is 13.81% lower, throughput is 16.02% higher, and wire requests are
63.57% lower. Single sequential runs do not prove causality or a release
improvement.

This report also predates bounded sync-base admission (`responsive-stage-231`) and the
identity-bound desktop reader (`responsive-stage-232`). The reader change requires a new
native run, and the path still requires Windows/macOS qualification.

## Result boundaries

- The native adapter operates only on its own private canonical `/tmp`
  fixture. It verifies types, paths, links, and native completion. Additional
  `lstat/open/fstat/close` guards are included in the counters and wall time;
  this is not an exact model of Obsidian/Electron IPC or Windows/9p cost.
- Native timestamps are rounded down to the millisecond convention in the
  same way for cache and adapter stat. This is an explicit host-shell
  translation, not invented metadata success or stable identity under
  same-stat drift.
- Client write/readback means completion of the native API. The harness does
  not add `fsync`, does not prove power-loss behavior, and does not kill the
  server for durability qualification. Actual server durability is not
  weakened.
- The workload uses HTTP, tree v1 and small notes. Protected v2 cases include
  explicit review. In both paths, the client rehashes selected files at push.
  WS switching, CRDT/editor binding, workers, the native large-file pipeline,
  end-to-end startup, and device suspend/resume are not qualified here.
- Desktop tuning is fixed; feed min=max, and the governor does not run.
  `perfTrace` retains its normal per-operation lag sampler. Source hashes are
  prepared before measurement. A matching journal hint can save a duplicate
  scan read. Every selected source is re-statted and read for publication.
  The server verifies uploaded bytes.
  WASM hashing runs on the Node main thread, with no worker pool.
- The 16-ms heartbeat measures an interval between Node callbacks, **not
  input-to-paint**. Process memory and the capacity of one specific WASM
  linear memory are sampled; this is not allocator-used memory, a guaranteed
  maximum RSS, or a mobile-memory gate. The shared transient-pool peak
  includes seed work; the before/after snapshot exposes that boundary rather
  than presenting the whole-lifetime peak as the measured-phase peak.
- Cold readback after orderly completion is not crash recovery. A separate
  fresh-process harness already covers SIGKILL after object ACK but before the
  root, and after an accepted root but before the local receipt (`responsive-stage-210`,
  `responsive-stage-218`), but does not replace a complete power-loss/cut matrix. The other
  restart boundaries, real iOS/Android/macOS/Windows host bridges, long-term
  memory, a reference pipeline with the same durability, and the roadmap's
  70% throughput gate remain open.

The smoke run, single-run pilot, frozen baseline, and two historical v1
median-of-three series passed. They predate the historical five-run gate and
do not qualify the current v2 workload. A historical repeat using **v2 drift
counter semantics**, not the current v2 review workload, recorded 1/2/2
accepted retentions in the edits runs, zero
terminal failures, and completion of every run with one plan/explicit drain
and an exact cold root. The results, rejected intermediate candidate, old
counter boundary, and source/raw identities are recorded in the
[report](responsive-sync-progress.md) and
[derived evidence](native-root-read-concurrency-2026-09-05.json). This remains
historical actual packaged-WASM/native-FS throughput and cold evidence for
that snapshot; the existence of the harness and a Node heartbeat does not
close the v2 qualification gap, device UI/RSS/reload, or overall release
readiness.
