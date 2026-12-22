import { App } from "obsidian";
import { ObsetyncSettingTab, DEFAULT_SETTINGS } from "../../plugin/src/settings";
import { ActivityModal, FileHistoryModal, FirstNoteViews, FullScanModal } from "../../plugin/src/sync-activity";
import { ObsetyncConflictModal } from "../../plugin/src/conflict-ui";
import { ObsetyncDebugModal } from "../../plugin/src/debug-modal";
import { formatLocalStorageReport } from "../../plugin/src/local-storage-report";
import { renderIncomingList } from "../../plugin/src/incoming-list";

const state = location.pathname.slice(1).replace(/\.html$/, ""), app = new App();
const now = Date.now(), hash = "1".repeat(64), path = "Projects/Example/Plan.md";
const eventLog = []; window.__fixtureEvents = eventLog;
const interrupted = state === "interrupted-move";
const recovery = state === "recovery-review";
const withQueue = state === "queue" || state === "scan-review" || interrupted || recovery;
const preview = state === "first-note";
const firstConflict = state === "first-sync-conflict" || state === "first-sync-equal";
let firstConflictPending = firstConflict;
// Deliberately exceed the engine's eight-path contract to test the UI cap.
const failedPaths = [`Notes/研究/${"長".repeat(80)}/<b>draft</b>.md`,
    ...Array.from({ length: 9 }, (_, i) => `Notes/Synthetic unreadable ${i + 2}.md`)];
const localChecks = {
    "local-check-running": { total: 1000, remaining: 250, failed: 0, changed: 0 },
    "local-check-offline-changed": { remaining: 0, failed: 0, changed: 3 },
    "local-check-failed": { remaining: 0, failed: 2, changed: 0, failedPaths: failedPaths.slice(0, 2) },
    "local-check-failed-activity": { remaining: 0, failed: 10, changed: 0, failedPaths },
    "local-check-failed-debug": { remaining: 0, failed: 10, changed: 0, failedPaths },
};
const offlineChanged = state === "local-check-offline-changed";
const fileLimit = state === "file-limit";
const refusal = state === "incoming-limit" ? { origin: "pull", limit: "input" }
    : state === "merge-limit" ? { origin: "push", limit: "merge" } : null;
const memory = state === "memory-hold", offline = state === "offline-38d" || offlineChanged;
const firstSyncReview = state === "enrollment-review" || state === "first-sync-overlimit";
const queueSize = () => withQueue ? 1042 : offlineChanged || fileLimit || refusal || state === "local-check-failed" ? 3 : firstConflictPending ? 2 : 0;
const engine = {
    getIncomingStatus: () => ({ unfetched: offline ? 2 : 0, unverified: 0, held: 0, excluded: 0, needsCheck: preview || !!refusal || memory || recovery || interrupted }),
    getVisibleQueueSize: queueSize,
    getOldestPendingTimestamp: () => withQueue || offlineChanged ? now - 36e5 : 0,
    getPendingChangeCount: queueSize,
    getDeferredChangeSummary: () => ({ count: 0 }),
    getLastSyncTimestamp: () => preview ? 0 : now - (offline ? 38 * 864e5 : 30000),
    getSyncWarning: () => fileLimit ? "Sync is still incomplete" : null,
    getState: () => preview ? "pulling" : memory || recovery || interrupted || refusal ? "error" : "idle",
    hasInterruptedRemoval: () => interrupted,
    isReenrollmentRequired: () => false,
    hasPendingRootWork: () => memory || interrupted || recovery || state === "merge-limit",
    isBulkChangeReviewRequired: () => withQueue || offlineChanged,
    isPushBlocked: () => false,
    getLastRepairSummary: () => null,
    isBusy: () => preview,
    untilNextWork: () => undefined,
    hasConfirmedMatch: () => !preview && !offline && !memory && !withQueue && !refusal && !fileLimit,
    getSyncBaseCount: () => 33807, getVaultFileCount: () => 33809,
    getTreeFileCount: () => 33807, getTreeRootHash: () => hash,
    getTreeBaseRoot: () => hash, getLastObservedServerRoot: () => offline ? null : hash,
    getLastError: () => refusal ? { ...refusal, message: "Synthetic refusal", ts: now } : memory ? { origin: "root-recovery", message: "Synthetic memory admission stopped recovery", limit: "memory", ts: now } : null,
    getRootSyncStatus: () => ({ reason: fileLimit ? "file limit reached" : memory ? "Memory limit; retry in recovery mode" : null }),
    getLocalCheck: () => localChecks[state] ?? null,
    hasFirstSyncConflict: () => firstConflictPending,
    reviewFirstSyncConflict: async () => { eventLog.push("review-conflict"); return {
        path: "Notes/Synthetic.md", copyPath: state === "first-sync-equal" ? null : "Notes/Synthetic saved.md",
        localText: "Synthetic local version", remoteText: state === "first-sync-equal" ? "Synthetic local version" : "Synthetic server version" }; },
    confirmFirstSyncConflict: async () => { eventLog.push("confirm-conflict"); firstConflictPending = false; },
    pendingPreview: query => {
        const total = queueSize();
        const exact = query.includes("/");
        const rows = [];
        let scanned = 0;
        for (let i = 1; i <= (exact ? total : Math.min(total, 1000)) && rows.length < 30; i++) {
            const file = `Projects/Example/Note ${i}.md`;
            if (exact ? file === query : file.toLowerCase().includes(query.toLowerCase())) rows.push(file);
            scanned++;
        }
        return { rows, scanned: exact ? rows.length : scanned, total, exact };
    },
    setAutoSync() {}, setUploadPriority() {}, stop() {},
};
const plan = { serverUrl: "https://synthetic.invalid", vaultId: "fixture-vault", deviceId: "fixture-device",
    localFiles: 12, remoteFiles: 36, root: hash, includeConfig: false, ignores: [".git/", "cache/"] };
const versions = [
    { created_ms: now, current: true, root: "a".repeat(64), device_id: "fixture-desktop", total_files: 36 },
    { created_ms: now - 864e5, current: false, root: "b".repeat(64), device_id: "fixture-phone", total_files: 35 },
];
const delta = { path, hash: "d".repeat(64), size: 31, action: "modified" };
const deleted = { path: "Notes/Deleted synthetic note.md", hash: "e".repeat(64), size: 12, action: "deleted" };
const review = { components: Array.from({ length: 62 }, (_, index) => ({ path: `Notes/Synthetic ${String(index + 1).padStart(3, "0")}.md`,
    action: index < 20 ? "deleted" : index < 50 ? "modified" : "created" })), created: 12, modified: 30, deleted: 20 };
const plugin = {
    firstNoteViews: preview ? new FirstNoteViews() : null,
    settings: { ...DEFAULT_SETTINGS, ignorePatterns: [...DEFAULT_SETTINGS.ignorePatterns],
        serverUrl: "https://synthetic.invalid", vaultId: "fixture-vault", deviceName: "Synthetic device",
        enrolled: state !== "onboarding", firstSyncPending: firstSyncReview },
    syncEngineOrNull: () => state === "onboarding" || firstSyncReview ? null : engine,
    authorizeSettingsMutation() {}, saveSettings: async () => {},
    enroll: async () => { eventLog.push("connect"); plugin.settings.enrolled = true; plugin.settings.firstSyncPending = true; },
    reviewConnection: () => ({ serverUrl: "https://synthetic.invalid", deviceName: "Synthetic device", vaultId: "fixture-vault",
        journal: 0, queued: 0, blocking: null, firstSyncPending: false }),
    disconnect: async () => { eventLog.push("disconnect"); },
    reviewFirstSync: async () => {
        if (state === "first-sync-overlimit") {
            eventLog.push("capacity-review");
            throw new Error(__FIXTURE_FIRST_SYNC_CAPACITY_ERROR__);
        }
        return plan;
    },
    typingLatencySnapshot: () => ({ state: "idle" }),
    app,
    syncProgress: check => ({ mobile: true, delay: null, automatic: true,
        work: check?.remaining ? { kind: "verify", total: check.total, completed: check.total - check.remaining,
            fileRate: 2, etaMs: 125000, quietMs: 0 } : undefined }),
    syncDetails: work => [work ? "2 files/s" : "", "Hash workers · 0 busy · 1/1 ready · 0 queued"].filter(Boolean),
    syncNow: async () => { eventLog.push("sync-now"); },
    getLocalStorageReport: () => {
        eventLog.push("local-report");
        return formatLocalStorageReport({ journalEntries: 7, oldestPendingAt: now - 36e5,
            queuedPaths: 7, trackedFiles: 33807, root: { loaded: true, pending: true, recovering: false, recoveryRequired: false },
            prepared: { ready: true, closed: false, records: 5, estimatedRetainedBytes: 1024,
                limits: { records: 100, retainedBytes: 65536 } } }, now);
    },
    showActivity: () => { eventLog.push("activity"); new ActivityModal(app, plugin).open(); },
    showHistory: () => eventLog.push("history"),
    showDebugInfo: () => new ObsetyncDebugModal(app, { summary: { version: "1.13.1", platform: "mobile",
        engineState: "idle", enrolled: true, pendingChanges: 4, hasError: false,
        failedPaths: localChecks[state]?.failedPaths },
        loadDetailed: async live => { eventLog.push(live ? "network-check" : "local-details"); return "Synthetic local report\nPrivate/fixture.md"; } }).open(),
    fullScan: async () => { eventLog.push("review-scan"); new FullScanModal(app, "fixture-vault · Synthetic device · .obsidian excluded · 2 ignore patterns",
        review, () => eventLog.push("confirm-scan"), () => eventLog.push("release-scan")).open(); },
    captureHistoryScope: () => () => {}, getRootHistory: async () => versions,
    readHistoryPage: async entry => ({ deltas: entry.parent ? [delta, deleted] : state === "search" ? [deleted] : [delta], nextCursor: null }),
    readHistoryText: async () => "Synthetic first line\nSynthetic second line\n",
    rollbackRoot: async () => { eventLog.push("restore-vault"); },
    restoreHistoryCopy: async () => { eventLog.push("restore-copy"); return "Synthetic restored.md"; },
};

async function click(text, root = document) {
    const button = [...root.querySelectorAll("button")].find(node => node.textContent.trim() === text);
    if (!button) throw new Error("fixture expected control missing");
    button.click();
    await new Promise(resolve => setTimeout(resolve, 0));
}
function incomingFixture() {
    const mount = document.querySelector("main");
    const rows = [
        "Notes/Reading list.md", "Projects/Design/Sketches.md", "Work/Today.md",
        "Notes/研究/<draft>.md", "Projects/Ideas for a longer synthetic title.md", "Journal/2026-01-01.md",
        ...Array.from({ length: 12 }, (_, i) => `Notes/Synthetic ${String(i + 1).padStart(2, "0")}.md`),
        "Attachment.zip",
    ];
    const state = window.__fixtureIncoming = { scope: 0, opens: [], saved: [], calls: [], slowSignal: null, releaseSlow: null, failedOnce: false };
    let controller, dispose;
    const render = () => {
        const scope = state.scope;
        controller = new AbortController();
        const source = {
            signal: controller.signal,
            progress: state.progress = new EventTarget(),
            local: path => scope === 1 || path === rows[0] || path === rows[2] || state.saved.includes(path),
            page: async (query, cursor, signal) => {
                state.calls.push({ scope, query });
                if (query === "fail" && !state.failedOnce) {
                    state.failedOnce = true;
                    throw new Error("synthetic private error");
                }
                // Ignore cancellation deliberately; an obsolete result must not repaint the new scope.
                if (query === "slow") return new Promise(resolve => {
                    state.slowSignal = signal;
                    state.releaseSlow = () => resolve({ rows: [{ path: "Old scope/stale.md", size: 1 }], next: null });
                });
                const matches = rows.filter(path => path.toLowerCase().includes(query.toLowerCase()));
                const offset = cursor?.offset ?? 0;
                const page = matches.slice(offset, offset + 6).map(path => ({ path, size: 42 }));
                return { rows: page, next: offset + 6 < matches.length ? { offset: offset + 6 } : null };
            },
            open: async (path, signal) => {
                if (signal.aborted) return;
                if (path === "Attachment.zip") state.saved.push(path);
                else state.opens.push({ scope, path });
            },
        };
        dispose = renderIncomingList(mount, source);
    };
    window.__fixtureIncomingSwitch = () => { controller.abort(); dispose(); state.scope++; render(); };
    render();
}

async function start() {
    document.documentElement.classList.add(new URL(location.href).searchParams.get("theme") === "dark" ? "theme-dark" : "theme-light");
    if (innerWidth <= 768) document.body.classList.add("is-mobile");
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText: async text => { window.__fixtureCopied = text; eventLog.push("copy"); } } });
    if (state === "incoming-files") {
        incomingFixture();
        await Promise.resolve();
    } else if (["onboarding", "enrollment-review", "first-sync-overlimit", "normal", "offline-38d", "interrupted-move", "recovery-review", "memory-hold", "file-limit", "incoming-limit", "merge-limit", "rollback",
        "local-check-running", "local-check-offline-changed", "local-check-failed",
        "settings-filters", "settings-timing", "settings-support", "local-report", "disconnect"].includes(state)) {
        new ObsetyncSettingTab(app, plugin).display();
        const sections = { "settings-filters": "What to sync", "settings-timing": "Timing and presence",
            "settings-support": "Support and diagnostics", "local-report": "Support and diagnostics" };
        if (sections[state]) {
            const summary = [...document.querySelectorAll("summary")].find(node => node.textContent.trim() === sections[state]);
            if (summary && !summary.parentElement.open) summary.click();
            document.documentElement.dataset.fixtureSection = summary ? "expanded" : "missing";
        }
        if (interrupted) document.querySelector(".obsetync-overview details").open = true;
        if (firstSyncReview) await click("Check vault");
        if (state === "local-report") await click("Check local data");
        if (state === "disconnect") {
            const connection = [...document.querySelectorAll("summary")]
                .find(node => node.textContent.trim() === "Device and connection");
            if (connection && !connection.parentElement.open) connection.click();
            await click("Review disconnection");
        }
        if (state === "rollback") {
            // Current settings can group history under a collapsed section.
            const history = [...document.querySelectorAll("summary")]
                .find(node => node.textContent.trim() === "History and repair");
            if (history && !history.parentElement.open) history.click();
            await click("Load history");
            await click("Review changes", document.querySelector(".obsetync-history-list"));
        }
    } else if (preview || state === "queue" || state === "activity" || state === "local-check-failed-activity" || firstConflict) {
        new ActivityModal(app, plugin).open();
        if (preview) {
            plugin.firstNoteViews.show({ root: hash, path: "Notes/" + "Заметка".repeat(22) + ".md",
                text: '<img src="local">\n![[image]]\n' + "א".repeat(240) + "\nLine\n".repeat(80) });
            document.querySelector(".obsetync-note-preview summary").click();
        }
        if (firstConflict) await click("Compare first sync conflict");
    } else if (state === "scan-review") {
        await plugin.fullScan();
    } else if (state === "conflict") {
        const original = "Notes/Synthetic.md", other = "Notes/Synthetic.conflict-tablet.md";
        const bytes = p => new TextEncoder().encode(p === original ? "A synthetic original\n" : "A synthetic conflict\n");
        const io = { stat: async p => ({ size: bytes(p).length, mtime: 10 }),
            readFileIdentityVerified: async p => bytes(p) };
        new ObsetyncConflictModal(app, io, [{ original, preservedAs: other }]).open();
        await click("Compare");
    } else if (state === "debug" || state === "local-check-failed-debug") {
        plugin.showDebugInfo();
    } else if (state === "search" || state === "history") {
        new FileHistoryModal(app, plugin, state === "history" ? path : null, () => {}).open();
        if (state === "search") await click("Search recent revisions");
        if (state === "history") { await new Promise(resolve => setTimeout(resolve, 0)); await click("Preview version"); }
    } else throw new Error("unknown synthetic state");
    document.documentElement.dataset.fixtureReady = "true";
}
void start().catch(() => { document.documentElement.dataset.fixtureError = "render-failed"; });
