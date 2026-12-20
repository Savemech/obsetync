import { App } from "obsidian";
import { ObsetyncSettingTab, DEFAULT_SETTINGS } from "../../plugin/src/settings";
import { ActivityModal, FileHistoryModal, FullScanModal } from "../../plugin/src/sync-activity";
import { ObsetyncConflictModal } from "../../plugin/src/conflict-ui";
import { ObsetyncDebugModal } from "../../plugin/src/debug-modal";
import { formatLocalStorageReport } from "../../plugin/src/local-storage-report";

const state = location.pathname.slice(1).replace(/\.html$/, ""), app = new App();
const now = Date.now(), hash = "1".repeat(64), path = "Projects/Example/Plan.md";
const eventLog = []; window.__fixtureEvents = eventLog;
const withQueue = state === "queue" || state === "scan-review";
const firstConflict = state === "first-sync-conflict" || state === "first-sync-equal";
let firstConflictPending = firstConflict;
const memory = state === "memory-hold", offline = state === "offline-38d";
const firstSyncReview = state === "enrollment-review" || state === "first-sync-overlimit";
const engine = {
    getIncomingStatus: () => ({ unfetched: offline ? 2 : 0, unverified: 0, held: 0, excluded: 0, needsCheck: false }),
    getVisibleQueueSize: () => withQueue ? 1042 : firstConflictPending ? 2 : 0,
    getOldestPendingTimestamp: () => withQueue ? now - 36e5 : 0,
    getPendingChangeCount: () => withQueue ? 1042 : firstConflictPending ? 2 : 0,
    getDeferredChangeSummary: () => ({ count: 0 }),
    getLastSyncTimestamp: () => now - (offline ? 38 * 864e5 : 30000),
    getSyncWarning: () => null,
    getState: () => memory ? "error" : "idle",
    isReenrollmentRequired: () => false,
    hasPendingRootWork: () => memory,
    isBulkChangeReviewRequired: () => withQueue,
    isPushBlocked: () => false,
    getLastRepairSummary: () => null,
    isBusy: () => false,
    hasConfirmedMatch: () => !offline && !memory && !withQueue,
    getSyncBaseCount: () => 33807, getVaultFileCount: () => 33809,
    getTreeFileCount: () => 33807, getTreeRootHash: () => hash,
    getTreeBaseRoot: () => hash, getLastObservedServerRoot: () => offline ? null : hash,
    getLastError: () => memory ? { origin: "root-recovery", message: "Synthetic memory admission stopped recovery", limit: "memory", ts: now } : null,
    getRootSyncStatus: () => ({ reason: memory ? "Memory limit; retry in recovery mode" : null }),
    hasFirstSyncConflict: () => firstConflictPending,
    reviewFirstSyncConflict: async () => { eventLog.push("review-conflict"); return {
        path: "Notes/Synthetic.md", copyPath: state === "first-sync-equal" ? null : "Notes/Synthetic saved.md",
        localText: "Synthetic local version", remoteText: state === "first-sync-equal" ? "Synthetic local version" : "Synthetic server version" }; },
    confirmFirstSyncConflict: async () => { eventLog.push("confirm-conflict"); firstConflictPending = false; },
    pendingPreview: query => {
        const total = firstConflictPending ? 2 : 1042;
        const rows = Array.from({ length: firstConflictPending ? 2 : 30 }, (_, i) => `Projects/Example/Note ${i + 1}.md`)
            .filter(value => !query || value.toLowerCase().includes(query.toLowerCase()));
        return { rows, scanned: firstConflictPending ? 2 : 1000, total, exact: false };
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
    activityStatus: () => memory ? "Local recovery stopped" : "Synthetic activity",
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
        engineState: "idle", enrolled: true, pendingChanges: 4, hasError: false },
        loadDetailed: async live => { eventLog.push(live ? "network-check" : "local-details"); return "Synthetic local report\nPrivate/fixture.md"; } }).open(),
    fullScan: async () => new FullScanModal(app, "fixture-vault · Synthetic device · .obsidian excluded · 2 ignore patterns",
        review, () => eventLog.push("confirm-scan"), () => eventLog.push("release-scan")).open(),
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
async function start() {
    document.documentElement.classList.add(new URL(location.href).searchParams.get("theme") === "dark" ? "theme-dark" : "theme-light");
    if (innerWidth <= 768) document.body.classList.add("is-mobile");
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText: async () => eventLog.push("copy") } });
    if (["onboarding", "enrollment-review", "first-sync-overlimit", "normal", "offline-38d", "memory-hold", "rollback",
        "settings-filters", "settings-timing", "settings-support", "local-report", "disconnect"].includes(state)) {
        new ObsetyncSettingTab(app, plugin).display();
        const sections = { "settings-filters": "What to sync", "settings-timing": "Timing and presence",
            "settings-support": "Support and diagnostics", "local-report": "Support and diagnostics" };
        if (sections[state]) {
            const summary = [...document.querySelectorAll("summary")].find(node => node.textContent.trim() === sections[state]);
            if (summary && !summary.parentElement.open) summary.click();
            document.documentElement.dataset.fixtureSection = summary ? "expanded" : "missing";
        }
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
    } else if (state === "queue" || state === "activity" || firstConflict) {
        new ActivityModal(app, plugin).open();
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
    } else if (state === "debug") {
        plugin.showDebugInfo();
    } else if (state === "search" || state === "history") {
        new FileHistoryModal(app, plugin, state === "history" ? path : null, () => {}).open();
        if (state === "search") await click("Search recent revisions");
        if (state === "history") { await new Promise(resolve => setTimeout(resolve, 0)); await click("Preview version"); }
    } else throw new Error("unknown synthetic state");
    document.documentElement.dataset.fixtureReady = "true";
}
void start().catch(() => { document.documentElement.dataset.fixtureError = "render-failed"; });
