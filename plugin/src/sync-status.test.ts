import assert from "node:assert/strict";
import type {
    PerfActiveOperation,
    PerfOperationKind,
    PerfOperationWindow,
    PerfPhase,
} from "./perf-trace";
import { SyncStatusPresenter, type SyncStatusTruth } from "./sync-status";
import { progressMessage, syncReport } from "./sync-progress";
import { syncOverview } from "./sync-health";

function renderActiveSyncStatus(
    base: string,
    operations: readonly PerfActiveOperation[],
    truth?: SyncStatusTruth,
): string {
    return new SyncStatusPresenter().render(base, operations, truth);
}

function operation(options: {
    id?: string;
    kind?: PerfOperationKind;
    phase?: PerfPhase;
    phaseMs?: number;
    sinceProgressMs?: number;
    visible?: boolean;
    completed?: number;
    total?: number | null;
    prepared?: number;
    confirmed?: number;
    committed?: number;
    cuts?: number;
    deletes?: number;
} = {}): PerfActiveOperation {
    return {
        operationId: options.id ?? "push-1",
        kind: options.kind ?? "push",
        durationMs: 20_000,
        sinceProgressMs: options.sinceProgressMs ?? 2_000,
        visible: options.visible ?? true,
        filesTotal: options.total === undefined ? 100 : options.total,
        filesCompleted: options.completed ?? 10,
        bytesTransferred: 0,
        preparedFiles: options.prepared ?? 0,
        serverConfirmedFiles: options.confirmed ?? 0,
        rootCommittedPaths: options.committed ?? 0,
        rootCommittedCuts: options.cuts ?? 0,
        trackedDeletesCommitted: options.deletes ?? 0,
        requestCount: 1,
        wsFrameCount: 1,
        retries: 0,
        activePhases: options.phase ? [{
            name: options.phase,
            count: 1,
            durationMs: options.phaseMs ?? 2_000,
        }] : [],
        phases: {},
        eventLoopLagP95Ms: null,
        eventLoopLagExcludedSamples: 0,
    };
}

function window(options: {
    id?: string;
    kind?: PerfOperationKind;
    sequence?: number;
    files?: number;
    bytes?: number;
    durationMs?: number;
    visible?: boolean;
} = {}): PerfOperationWindow {
    const durationMs = options.durationMs ?? 1_000;
    return {
        sequence: options.sequence ?? 1,
        startedAtMs: 0,
        endedAtMs: durationMs,
        operationId: options.id ?? "push-1",
        kind: options.kind ?? "push",
        outcome: "success",
        durationMs,
        activeDurationMs: options.visible === false ? 0 : durationMs,
        continuousVisible: options.visible !== false,
        filesCompleted: options.files ?? 0,
        bytesTransferred: options.bytes ?? 0,
        retries: 0,
        backpressureEvents: 0,
        peakBatchBytes: 0,
        eventLoopLagP95Ms: null,
        demand: {},
    };
}

const idleTruth: SyncStatusTruth = {
    busy: false,
    pendingChanges: 0,
    deferredChanges: 0,
    rootPending: false,
    rootRecovering: false,
    rootRecoveryRequired: false,
    error: false,
};

assert.equal(renderActiveSyncStatus("↑ 10/100", []), "↑ 10/100");
assert.equal(
    renderActiveSyncStatus("↑ 10/100", [operation({
        phase: "ws_ack_wait", sinceProgressMs: 1_499,
    })]),
    "↑ 10/100 · awaiting server ACK",
);
assert.equal(
    renderActiveSyncStatus("↑ 10/100", [operation({ phase: "ws_ack_wait", phaseMs: 12_200 })]),
    "↑ 10/100 · awaiting server ACK 12s",
);
assert.equal(
    renderActiveSyncStatus("↑ 10/100", [operation({ phase: "ws_credit_wait", visible: false })]),
    "↑ 10/100 · in background",
);
assert.equal(
    renderActiveSyncStatus("sync ↑", [
        operation({ phase: "hash", phaseMs: 9_000 }),
        operation({ id: "push-2", phase: "root_commit", phaseMs: 2_500 }),
    ]),
    "↑ 10/100 · committing root 2.5s",
);
assert.equal(
    renderActiveSyncStatus("sync ↑", [operation({ sinceProgressMs: 5_500 })]),
    "↑ 10/100 · waiting between batches 5.5s",
);
for (const [phase, blocker] of [
    ["scheduler_wait", "waiting for scheduler"],
    ["ws_send_queue", "waiting for WS send"],
    ["read", "reading file"],
    ["hash", "hashing"],
    ["check", "checking remote objects"],
    ["upload", "uploading batch"],
    ["apply", "applying remote files"],
    ["checkpoint", "saving resume checkpoint"],
] as const) {
    assert.match(
        renderActiveSyncStatus("sync ↑", [operation({ phase, phaseMs: 3_200 })]),
        new RegExp(`${blocker} 3\\.2s$`),
        `${phase} was not exposed as the exact timed blocker`,
    );
}
for (const protectedStatus of [
    "sync off", "sync ✗", "sync ⚠ review", "sync ⚠ re-enroll", "sync ⏸ root not published",
]) {
    assert.equal(
        renderActiveSyncStatus(protectedStatus, [operation({ phase: "ws_ack_wait" })]),
        protectedStatus,
    );
}

const presenter = new SyncStatusPresenter();
presenter.observeWindow(window({ sequence: 1, files: 10 }), operation({
    phase: "hash", phaseMs: 100, sinceProgressMs: 100,
}));
presenter.observeWindow(window({ sequence: 2, files: 10 }), operation({
    phase: "hash", phaseMs: 100, sinceProgressMs: 100,
}));
assert.equal(
    presenter.render("sync ✓", [operation({
        phase: "hash", phaseMs: 500, sinceProgressMs: 1_000, completed: 20,
    })], idleTruth),
    "↑ 20/100 · 10.0 f/s · ETA 8.0s · hashing",
    "an old checkmark hid current phase/progress or the trusted smoothed ETA",
);
assert.equal(
    presenter.render("sync ✓", [operation({
        phase: "ws_ack_wait", phaseMs: 2_000, sinceProgressMs: 2_000, completed: 20,
    })], idleTruth),
    "↑ 20/100 · awaiting server ACK 2.0s",
    "a stale rate/ETA survived a real no-progress blocker",
);

presenter.observeWindow(window({ sequence: 3, visible: false }), operation({ visible: false }));
assert.equal(
    presenter.render("sync ✓", [operation({
        phase: "hash", visible: false, sinceProgressMs: 12_000, completed: 20,
    })], { ...idleTruth, visibilityPaused: true }),
    "↑ 20/100 · paused by OS visibility; no progress 12s",
    "a suspended window was presented as throughput or ETA",
);
presenter.observeWindow(window({ sequence: 4, files: 10 }), operation({
    phase: "hash", phaseMs: 100, sinceProgressMs: 100,
}));
assert.equal(
    presenter.render("sync ✓", [operation({
        phase: "hash", phaseMs: 500, sinceProgressMs: 0, completed: 30,
    })], idleTruth),
    "↑ 30/100 · 10.0 f/s · hashing",
    "ETA resumed before two fresh post-suspension samples",
);

const byteRate = new SyncStatusPresenter();
byteRate.observeWindow(window({ id: "pull-1", kind: "pull",
    bytes: 2 * 1024 * 1024, durationMs: 2_000 }), operation({
    id: "pull-1", kind: "pull", phase: "download", phaseMs: 100, sinceProgressMs: 100,
}));
assert.equal(
    byteRate.render("sync ↓", [operation({ id: "pull-1", kind: "pull", total: null,
        completed: 0, phase: "download", phaseMs: 500, sinceProgressMs: 100 })], idleTruth),
    "↓ working · content 1.0 MiB/s · downloading batch",
    "content throughput was mislabeled as file or protocol throughput",
);

const outlier = new SyncStatusPresenter();
outlier.observeWindow(window({ sequence: 1, files: 1_000 }), operation({
    phase: "hash", phaseMs: 100, sinceProgressMs: 100,
}));
outlier.observeWindow(window({ sequence: 2, files: 10 }), operation({
    phase: "hash", phaseMs: 100, sinceProgressMs: 100,
}));
assert.equal(
    outlier.render("sync ↑", [operation({ phase: "hash", phaseMs: 100,
        sinceProgressMs: 100, completed: 20 })], idleTruth),
    "↑ 20/100 · 10.0 f/s · hashing",
    "one metadata-resolution burst poisoned the later ETA",
);

const ordered = new SyncStatusPresenter();
const hashSnapshot = operation({ phase: "hash", phaseMs: 100,
    sinceProgressMs: 100, completed: 20 });
ordered.observeWindow(window({ sequence: 10, files: 10 }), hashSnapshot);
ordered.observeWindow(window({ sequence: 11, files: 10 }), hashSnapshot);
ordered.observeWindow(window({ sequence: 9, visible: false }), operation({ visible: false }));
assert.match(
    ordered.render("sync ↑", [hashSnapshot], idleTruth),
    /10\.0 f\/s · ETA 8\.0s/,
    "an out-of-order hidden window erased newer visible throughput",
);
ordered.observeWindow(window({ sequence: 12, files: 0 }), hashSnapshot);
ordered.observeWindow(window({ sequence: 11, files: 1_000 }), hashSnapshot);
assert.equal(
    ordered.render("sync ↑", [hashSnapshot], idleTruth),
    "↑ 20/100 · hashing",
    "a counter-reset window retained rate or an older window resurrected it",
);

const phaseFence = new SyncStatusPresenter();
phaseFence.observeWindow(window({ sequence: 1, files: 10 }), hashSnapshot);
phaseFence.observeWindow(window({ sequence: 2, files: 10 }), hashSnapshot);
const secretOperation = operation({ id: "/private/vault/secret.md", phase: "root_commit",
    phaseMs: 200, sinceProgressMs: 100, completed: 20 });
assert.equal(
    phaseFence.render("sync ↑", [secretOperation, operation({ id: "push-1",
        phase: "root_commit", phaseMs: 300, sinceProgressMs: 100, completed: 20 })], idleTruth),
    "↑ 20/100 · committing root",
    "a prior hash rate survived a root phase change or an operation ID leaked",
);

assert.equal(
    renderActiveSyncStatus("sync ↑", [operation({ completed: 20, total: 10,
        phase: "hash", phaseMs: 100, sinceProgressMs: 100 })]),
    "↑ 20/? · hashing",
    "completed>total produced a negative ETA or false completion",
);
assert.equal(
    renderActiveSyncStatus("sync ↑", [operation({ completed: 10, prepared: 10,
        confirmed: 8, committed: 4, cuts: 1, deletes: 1,
        phase: "root_commit", phaseMs: 300, sinceProgressMs: 100 })]),
    "↑ 10/100 · prep 10 volatile · server 8 confirmed · root 4 paths/1 cut · deletes 1 committed · committing root",
    "durable milestones were collapsed into generic or falsely-synced progress",
);
assert.equal(
    renderActiveSyncStatus("sync ↑", [operation({ prepared: Number.NaN,
        confirmed: -1, committed: Number.POSITIVE_INFINITY, cuts: 0, deletes: 0,
        phase: "check", phaseMs: 100, sinceProgressMs: 100 })]),
    "↑ 10/100 · checking remote objects",
    "invalid milestone counters escaped into status text",
);
assert.equal(
    renderActiveSyncStatus("sync ↑", [operation({ completed: Number.POSITIVE_INFINITY,
        total: Number.NaN, phase: "hash", phaseMs: Number.POSITIVE_INFINITY })]),
    "↑ working · hashing unknown",
    "non-finite counters escaped into status text",
);
for (const base of [
    "↑ 10/100 · 12.5 f/s · 1.2 MB/s",
    "↓ 10/?",
    "10/100 files applied · ✓4 verified · ↓6 (110 KB) · 2 f/s",
]) {
    assert.equal(renderActiveSyncStatus(base, []), base, "fallback progress lost its measured rate");
}
for (const base of ["sync Работа/планы.pdf", "sync 2026/10/28", "sync 10/100/файл"]) {
    assert.equal(renderActiveSyncStatus(base, []), "sync …", "a vault path escaped status filtering");
}
assert.equal(
    renderActiveSyncStatus("sync /private/vault/secret.md", []),
    "sync …",
    "a path-like base status leaked into the status bar",
);
assert.equal(
    renderActiveSyncStatus(`sync ⚠ review /private/vault/secret.md`, [], {
        ...idleTruth, error: true,
    }),
    "sync ⚠ review",
    "review lost precedence over an error or leaked a path",
);
assert.equal(
    renderActiveSyncStatus("sync ⏸ root not published", [], { ...idleTruth, error: true }),
    "sync ✗",
    "a stale pause hid the engine error state",
);
const capped = renderActiveSyncStatus(`sync … ${"x".repeat(1_000)}`, []);
assert.equal(capped.length, 180, "status text escaped its fixed display cap");
assert.ok(capped.endsWith("…"), "capped status did not signal truncation");

assert.equal(
    presenter.render("sync ✓", [], { ...idleTruth, pendingChanges: 3 }),
    "sync … · 3 pending",
    "root equality hid queued local changes",
);
assert.equal(
    presenter.render("sync ✓", [], { ...idleTruth, deferredChanges: 2 }),
    "sync ⚠ 2 pending",
    "root equality hid deferred work",
);
const checking = { ...idleTruth, busy: true, localCheck: { remaining: 33, failed: 0 } };
assert.equal(presenter.render("sync ✓", [], checking), "sync … checking 33 local files");
assert.equal(presenter.render("sync ✓", [], { ...idleTruth, unsavedEdits: true }), "sync … waiting for Obsidian to save");
assert.equal(presenter.render("sync ✓", [], { ...checking, visibilityPaused: true }), "sync ⏸ mobile hidden");
assert.equal(presenter.render("sync ✓", [], { ...idleTruth, localCheck: { remaining: 0, failed: 2 } }),
    "sync ⚠ 2 local files unverified");
assert.equal(presenter.render("sync ✓", [], { ...idleTruth, pendingChanges: 3, deferredChanges: 1,
    localCheck: { remaining: 0, failed: 1 } }), "sync ⚠ 1 local file unverified");
assert.equal(
    presenter.render("sync ✓", [], { ...idleTruth, busy: true }),
    "sync … · waiting for engine",
    "root equality hid an owner outside a perf span",
);
assert.equal(
    presenter.render("sync ✓", [], { ...idleTruth, rootPending: true }),
    "sync ⏸ root recovery",
    "root equality hid pending recovery",
);
assert.equal(
    presenter.render("sync ✓", [], { ...idleTruth, error: true }),
    "sync ✗",
    "root equality hid the engine error state",
);

const bounded = new SyncStatusPresenter();
for (let i = 0; i < 20; i++) bounded.observeWindow(window({
    id: `op-${i}`, sequence: i + 1, files: 1,
}));
assert.equal(bounded.diagnostics([]).trackedRates, 16, "status estimator retained unbounded operations");

const phone = new SyncStatusPresenter();
const apply = operation({ kind: "pull", phase: "apply", completed: 20, sinceProgressMs: 200 });
const save = { ...apply, activePhases: [...apply.activePhases, { name: "write" as const, count: 1, durationMs: 25 }] };
const echo = { ...apply, activePhases: [...apply.activePhases, { name: "pull_echo" as const, count: 1, durationMs: 15 }] };
phone.observeWindow(window({ kind: "pull", sequence: 1, files: 20 }), save);
phone.observeWindow(window({ kind: "pull", sequence: 2, files: 0 }), echo);
assert.equal(phone.progress([save])?.etaMs, null);
phone.observeWindow(window({ kind: "pull", sequence: 3, files: 20 }), save);
assert.equal(phone.progress([save])?.etaMs, null);
phone.observeWindow(window({ kind: "pull", sequence: 4, files: 0 }), echo);
assert.equal(phone.progress([apply])?.etaMs, 8_000);
assert.equal(phone.progress([{ ...echo, filesTotal: null }])?.etaMs, null);
assert.equal(phone.progress([{ ...echo, sinceProgressMs: 5_000 }])?.etaMs, null);
assert.equal(phone.progress([{ ...echo, filesCompleted: 100 }])?.etaMs, null);
assert.equal(phone.progress([{ ...echo, visible: false }]), undefined);
phone.reset();
assert.equal(phone.progress([apply])?.etaMs, null, "pre-suspension ETA survived a return to the foreground");

const check = (at: number, remaining: number, generation = 1, total = 100) =>
    phone.progress([], { generation, remaining, total }, at)!;
assert.equal(check(0, 100).etaMs, null);
assert.equal(check(1_000, 90).fileRate, 10);
assert.equal(check(1_001, 90).etaMs, null, "two views counted the same sample twice");
assert.equal(check(2_000, 80).etaMs, 8_000);
assert.equal(check(3_000, 72, 1, 102).etaMs, 7_200, "new work changed completed count");
assert.equal(check(4_000, 72, 1, 102).etaMs, null, "stalled check retained time");
assert.equal(check(5_000, 62, 1, 102).etaMs, null);
assert.equal(check(6_000, 52, 1, 102).etaMs, 5_200);
assert.equal(check(7_000, 42, 2).etaMs, null, "replacement check reused the previous rate");
assert.equal(check(8_000, 32, 2).etaMs, null);
assert.equal(check(16_000, 22, 2).etaMs, null, "suspended renderer retained the old rate");
assert.equal(check(17_000, 0), undefined);

// A fresh mobile pull warms up at 64 files per batch, then widens to 128.
const large = new SyncStatusPresenter();
const bulk = { ...apply, filesTotal: 33_807, filesCompleted: 0 };
for (const [i, files] of [64, 64, 128, 128, 64].entries()) {
    bulk.filesCompleted += files;
    large.observeWindow(window({ kind: "pull", sequence: i + 1, durationMs: 2_000, files }), bulk);
    const progress = large.progress([bulk])!;
    if (i < 3) assert.equal(progress.etaMs, null, "long forecast included the initial ramp");
    else assert(progress.etaMs! > 10 * 60_000 && progress.etaMs! < 12 * 60_000, "one burst moved the estimate by minutes");
}
large.observeWindow(window({ kind: "pull", sequence: 6, durationMs: 2_000, files: 1 }), bulk);
assert.equal(large.progress([bulk])?.etaMs, null, "smoothing masked a real slowdown");

// A small tail and a verification-only window can split one batch across three ticks.
for (const tail of [[4, 0], [0, 4]]) {
    const bursts = new SyncStatusPresenter();
    const job = { ...apply, filesTotal: 33_807, filesCompleted: 0 };
    let sequence = 0;
    const tick = (files: number) => {
        job.filesCompleted += files;
        bursts.observeWindow(window({ kind: "pull", sequence: ++sequence, files }), job);
        return bursts.progress([job])!;
    };
    for (let i = 0; i < 8; i++) tick(32);
    tick(tail[0]);
    assert(tick(tail[1]).etaMs, "a split batch lost a steady estimate");
    assert.equal(bursts.progress([{ ...job, sinceProgressMs: 2_000 }])?.etaMs, null);
    assert.equal(tick(92).fileRate, 32, "the extra second must include the tail and verification time");
    tick(0);
    assert.equal(tick(0).etaMs, null, "a stopped transfer kept its estimate");
}

// Never turn a full file counter, stale confirmation or a saved edit into permission to quit.
const fresh = { ...syncOverview(null), title: "In sync", mode: "ready" as const, confirmed: true };
const idle = { mobile: true, automatic: true, setup: "", paused: false, interrupted: false, delay: null,
    starting: false, stopped: false, work: undefined };
assert.match(progressMessage(fresh, idle).guidance, /can close Obsidian/);
assert.doesNotMatch(progressMessage(fresh, { ...idle, mobile: false }).guidance, /can close/);
const receiving = { ...phone.progress([apply])!, completed: 50, total: 130, etaMs: 92_000, quietMs: 0 };
const active = { ...idle, work: receiving };
const display = progressMessage(fresh, active);
assert.match(display.count, /50 of 130 files · 80 left/);
assert.match(display.estimate, /2 min left in this step/);
assert.match(display.guidance, /Keep Obsidian on screen/);
for (const state of [active, { ...active, paused: true }, { ...idle, interrupted: true }, { ...idle, setup: "Review first sync" },
    { ...idle, delay: 0 }, { ...idle, starting: true }, { ...idle, stopped: true },
    { ...active, work: { ...receiving, completed: 130, etaMs: null } }]) {
    const result = progressMessage(fresh, state);
    assert(!result.ready && !result.guidance.includes("can close"));
}
assert(!progressMessage(fresh, { ...active, paused: true }).estimate);
assert(!progressMessage(fresh, { ...active, work: { ...receiving, total: null } }).estimate.includes("min"));
assert.match(progressMessage(fresh, { ...active, work: { ...receiving, kind: "push" } }).estimate, /process this batch/);
for (const phase of ["tree_index_upload", "root_commit"] as const) {
    const work = phone.progress([operation({ phase, total: 64, completed: 16 })]);
    const commit = progressMessage(fresh, { ...idle, work });
    assert(!commit.ready && commit.publishing && !commit.count.includes("left"));
    assert.match(commit.estimate, phase === "root_commit" ? /server confirmation/ : /file index/);
    const waiting = progressMessage(fresh, { ...idle,
        work: { ...work!, completed: 1, total: 1, quietMs: 12_000 } });
    assert.equal(waiting.count, "1 file processed in this batch");
    assert(!waiting.ready && waiting.estimate.startsWith(commit.estimate));
    assert.match(waiting.estimate, /No progress for 12s/);
}
assert.match(progressMessage(fresh, { ...active, work: { ...receiving, quietMs: 11_000 } }).estimate, /No progress for 11s/);
assert.match(progressMessage({ ...fresh, mode: "queued", confirmed: false }, { ...idle, automatic: false }).guidance, /Sync Now/);
assert.equal(progressMessage({ ...fresh, mode: "attention", confirmed: false, title: "Sync stopped" }, active).work, undefined);
assert.equal(progressMessage(fresh, idle, undefined, "Cannot read file").ready, false);

// The admin view uses the same decision as the phone and exports no host strings.
{
    const changed = new AbortController();
    const incoming = { needsCheck: false, unfetched: 0, unverified: 0, held: 0, excluded: 0 };
    const engine = {
        getState: () => "idle", isBusy: () => false, getIncomingStatus: () => incoming,
        getVisibleQueueSize: () => 0, getDeferredChangeCount: () => 0, getLastSyncTimestamp: () => Date.now(),
        getSyncWarning: () => null, hasPendingRootWork: () => false, isReenrollmentRequired: () => false,
        isBulkChangeReviewRequired: () => false, isPushBlocked: () => false, getLastRepairSummary: () => null,
        getLastError: () => null, hasConfirmedMatch: () => true, untilNextWork: () => changed.signal,
    };
    const resources = { workers: { limit: 1, ready: 1, busy: 1, queued: 3 }, read_limit: 1, network_limit: 4, apply_limit: 2 };
    function report(runtime: typeof idle | typeof active, options: object = {}) {
        const plugin = { syncProgress: () => runtime, syncResources: () => resources, recentTransfer: () => undefined };
        return syncReport(plugin as unknown as Parameters<typeof syncReport>[0],
            { ...engine, ...options } as unknown as Parameters<typeof syncReport>[1]);
    }
    const ready = report(idle);
    assert.equal(ready.sync.state, "ready");
    assert.equal(ready.until, changed.signal);
    assert.equal(report({ ...idle, paused: true }).sync.state, "paused");
    assert.equal(report({ ...idle, starting: true }).sync.state, "starting");
    assert.equal(report(idle, { hasUnsavedEdits: () => true }).sync.state, "saving");
    assert.equal(report(idle, { getIncomingStatus: () => ({ ...incoming, needsCheck: true }) }).sync.state, "waiting");
    const error = report(idle, { getState: () => "error", getLastError: () => ({
        origin: "push", limit: "memory", message: "private/path.md"
    }) });
    assert.equal(error.sync.state, "error");
    assert.equal(error.sync.reason, "memory");
    assert.doesNotMatch(JSON.stringify(error), /private/);
    const progress = report(active);
    assert.equal(progress.sync.state, "pull");
    assert.equal(progress.sync.completed, 50);
    assert.equal(progress.sync.eta_ms, 92_000);
    assert.deepEqual(progress.sync.workers, resources.workers);
    assert(!progress.until);
}

console.log("sync-status.test: passed");
