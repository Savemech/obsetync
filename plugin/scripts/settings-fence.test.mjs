import assert from "node:assert/strict";
import test from "node:test";
import { build } from "esbuild";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../", import.meta.url));
const controls = new Map();
const buttons = new Map();
const fields = new Map();
const labels = [];

class Element {
    classList = { toggle() {} };
    ownerDocument = { hidden: false, defaultView: { setInterval() {}, clearInterval() {} },
        addEventListener() {}, removeEventListener() {} };
    hasAttribute() { return false; }
    empty() {}
    addClass() {}
    querySelectorAll() { return []; }
    createDiv() { return new Element(); }
    createEl(tag, props) {
        const el = new Element();
        if (tag === "button") buttons.set(props.text, el);
        if (props?.cls) fields.set(props.cls, el);
        if (props?.text) labels.push(props.text);
        return el;
    }
    setText(text) { labels.push(text); }
    focus() {}
    createSpan() { return new Element(); }
    setAttribute() {}
}

class Control {
    constructor(owner, kind) { this.owner = owner; this.kind = kind; this.inputEl = { rows: 0, addClass() {} }; }
    buttonEl = new Element();
    setPlaceholder() { return this; }
    setValue() { return this; }
    addOption() { return this; }
    setButtonText() { return this; }
    setWarning() { return this; }
    setCta() { return this; }
    removeCta() { return this; }
    onChange(callback) { controls.set(`${this.owner.name}:${this.kind}`, callback); return this; }
    onClick(callback) { controls.set(`${this.owner.name}:${this.kind}`, callback); return this; }
}

const bundled = await build({
    absWorkingDir: root,
    entryPoints: ["src/settings.ts"],
    bundle: true,
    platform: "node",
    format: "esm",
    target: "node20",
    write: false,
    logLevel: "silent",
    plugins: [{
        name: "settings-ui-fixture",
        setup(builder) {
            builder.onResolve({ filter: /^obsidian$/ }, () => ({ path: "obsidian", namespace: "fixture" }));
            builder.onLoad({ filter: /^obsidian$/, namespace: "fixture" }, () => ({ contents: `
                export class App {}
                export class PluginSettingTab {
                    hide() {}
                    constructor(app, plugin) { this.app = app; this.plugin = plugin; this.containerEl = app.containerEl; }
                }
                export class Setting {
                    constructor(container) { this.container = container; this.name = ""; }
                    setName(name) { this.name = name; return this; }
                    setDesc() { return this; }
                    setHeading() { return this; }
                    addText(callback) { callback(new globalThis.__settingsFence.Control(this, "text")); return this; }
                    addTextArea(callback) { callback(new globalThis.__settingsFence.Control(this, "textarea")); return this; }
                    addToggle(callback) { callback(new globalThis.__settingsFence.Control(this, "toggle")); return this; }
                    addDropdown(callback) { callback(new globalThis.__settingsFence.Control(this, "dropdown")); return this; }
                    addButton(callback) { callback(new globalThis.__settingsFence.Control(this, "button")); return this; }
                }
                export class Notice { hide() {} constructor(message) { globalThis.__settingsFence.notices.push(String(message)); } }
            `, loader: "js" }));
        },
    }],
});

globalThis.__settingsFence = { Control, notices: [], reports: 0 };
globalThis.window ??= { setTimeout() {} };
const source = Buffer.from(bundled.outputFiles[0].contents).toString("base64");
const { ObsetyncSettingTab, DEFAULT_SETTINGS } = await import(`data:text/javascript;base64,${source}`);

function fixture(enrolled = true) {
    controls.clear(); buttons.clear(); fields.clear(); labels.length = 0;
    let exposeEngine = false;
    let blocked = true;
    const effects = { authorized: 0, saves: 0, stops: 0, enrolls: 0, syncs: 0,
        scans: 0, reconciles: 0, histories: 0, rollbacks: 0, forces: 0 };
    const engine = {
        setAutoSync(value) { effects.autoSync = value; },
        setUploadPriority(value) { effects.priority = value; },
        setDownloadPriority(value) { effects.download = value; },
        stop() { effects.stops++; },
        async reconcileContent() { effects.reconciles++; return { smallUploaded: 0, largeUploaded: 0, treeChunksUploaded: 0 }; },
        async forceSync() { effects.forces++; },
        getLastError: () => null, isReenrollmentRequired: () => false, hasPendingRootWork: () => false,
        isBulkChangeReviewRequired: () => false, isPushBlocked: () => false, getLastRepairSummary: () => null,
        getPendingChangeCount: () => 0, getVisibleQueueSize: () => 0, getDeferredChangeSummary: () => ({ count: 0 }), isBusy: () => false,
        getTreeRootHash: () => "root", getTreeBaseRoot: () => "root", getLastObservedServerRoot: () => "root",
        getIncomingStatus: () => ({ unfetched: 0, held: 0, excluded: 0, needsCheck: false }),
        getSyncWarning: () => null, hasConfirmedMatch: () => true, untilNextWork: () => undefined, getOldestPendingTimestamp: () => 0,
        getState: () => "idle", getLastSyncTimestamp: () => 0, getSyncBaseCount: () => 0, getVaultFileCount: () => 0,
    };
    const plugin = {
        syncProgress: () => ({ automatic: true, delay: null }),
        settings: { ...structuredClone(DEFAULT_SETTINGS), enrolled, serverUrl: "http://fixture", vaultId: "vault", deviceName: "fixture" },
        authorizeSettingsMutation() {
            effects.authorized++;
            if (blocked) throw new Error("handoff blocked");
        },
        async saveSettings() { effects.saves++; },
        async enroll() { effects.enrolls++; },
        reviewConnection() {
            plugin.authorizeSettingsMutation();
            return { queued: effects.queued ?? 0, journal: 0, serverUrl: plugin.settings.serverUrl,
                deviceName: plugin.settings.deviceName, vaultId: plugin.settings.vaultId,
                blocking: effects.queued ? "Review queued edits" : null };
        },
        async disconnect() { plugin.authorizeSettingsMutation(); effects.stops++; },
        async syncNow() { effects.syncs++; },
        async fullScan() { effects.scans++; },
        captureHistoryScope() {
            const vaultId = plugin.settings.vaultId;
            return () => { if (plugin.settings.vaultId !== vaultId) throw new Error("Vault changed"); };
        },
        async getRootHistory() { effects.histories++; return [
            { created_ms: 1, current: false, total_files: 1, device_id: "device-123456789", root: "a".repeat(64) },
            { created_ms: 1, current: true, total_files: 1, device_id: "device-123456789", root: "b".repeat(64) },
        ]; },
        async readHistoryPage(entry, cursor) {
            assert.equal(entry.parent, "b".repeat(64));
            assert.equal(entry.root, "a".repeat(64));
            return cursor ? { deltas: [{ action: "added", path: "old.md" }], nextCursor: null }
                : { deltas: [{ action: "deleted", path: "new.md" }], nextCursor: Uint8Array.of(1) };
        },
        async rollbackRoot(target, expected) {
            assert.equal(target, "a".repeat(64)); assert.equal(expected, "b".repeat(64));
            effects.rollbacks++; effects.forces++;
        },
        syncEngineOrNull: () => exposeEngine ? engine : null,
        showDebugInfo() { globalThis.__settingsFence.reports++; },
        getLocalStorageReport() { return "Counters loaded without disk access."; },
        async showBrowserCapabilityProbe() {},
        typingLatencySnapshot: () => ({ state: "not-run" }),
        toggleTypingLatencyCapture() {},
    };
    const tab = new ObsetyncSettingTab({ containerEl: new Element() }, plugin);
    tab.display();
    exposeEngine = true;
    return { plugin, tab, effects, setBlocked(value) { blocked = value; } };
}

async function invoke(key, value) {
    const callback = key === "Sync Now:button" ? buttons.get("Sync Now")?.onclick : controls.get(key);
    assert.equal(typeof callback, "function", `missing actual settings callback ${key}`);
    try { await callback(value); } catch (error) { assert.match(String(error), /handoff blocked/); }
}

test("blocked handoff fences every settings mutation before memory or engine side effects", async () => {
    const connecting = fixture(false);
    const original = structuredClone(connecting.plugin.settings);
    for (const key of ["Server URL:text", "Vault ID:text", "Device Name:text"]) await invoke(key, "changed");
    assert.deepEqual(connecting.plugin.settings, original);
    assert.equal(connecting.effects.authorized, 3);
    const { plugin, effects } = fixture(true);
    const before = structuredClone(plugin.settings);
    for (const [key, value] of [
        ["Sync Interval:text", "9"], ["Startup delay:text", "45"], ["Upload edits automatically:toggle", false], ["Sync Obsidian config (.obsidian/):toggle", true],
        ["Ignore patterns:textarea", "changed/**"], ["Realtime sync:toggle", false], ["Share presence:toggle", false],
        ["Upload priority:dropdown", "newest"], ["Download priority:dropdown", "newest"], ["Disconnect device:button", undefined],
    ]) await invoke(key, value);
    assert.deepEqual(plugin.settings, before);
    assert.equal(effects.saves, 0); assert.equal(effects.stops, 0);
    assert.equal(effects.authorized, 10);
});

test("enrolled identity is read-only and disconnect requires a current, separate approval", async () => {
    const f = fixture(true);
    f.setBlocked(false);
    for (const field of ["Server URL:text", "Vault ID:text", "Device Name:text"]) assert(!controls.has(field));
    f.effects.queued = 2;
    await invoke("Disconnect device:button");
    assert(labels.includes("Review queued edits"));
    assert(!buttons.has("Disconnect this device"));
    f.effects.queued = 0;
    await invoke("Disconnect device:button");
    const stale = buttons.get("Disconnect this device");
    buttons.get("Cancel").onclick();
    await stale.onclick();
    await invoke("Disconnect device:button");
    const hidden = buttons.get("Disconnect this device");
    f.tab.hide();
    await hidden.onclick();
    assert.equal(f.effects.stops, 0);
    f.tab.display();
    await invoke("Disconnect device:button");
    const confirm = buttons.get("Disconnect this device");
    await Promise.all([confirm.onclick(), confirm.onclick()]);
    assert.equal(f.effects.stops, 1);
});

test("HTTP consent is tied to one attempt at the selected sync address", async () => {
    const f = fixture(false), calls = [];
    f.setBlocked(false);
    f.plugin.enroll = async (code, consent) => { calls.push([code, consent]); };
    await invoke("Allow one enrollment over HTTP:toggle", true);
    await invoke("Server URL:text", "http://other");
    for (const allow of [false, true, false]) {
        if (allow) await invoke("Allow one enrollment over HTTP:toggle", true);
        await invoke("Enrollment Code:text", " abcd-1234 ");
        await invoke("Enrollment Code:button");
        assert.deepEqual(calls.at(-1), ["ABCD-1234", allow]);
    }
    assert.equal(calls.length, 3);
});

test("pasted setup stays local until Connect and an expired HTTP code leaves recovery controls", async () => {
    const f = fixture(false);
    f.setBlocked(false);
    const setup = { obsetync: 1, server: "http://setup.invalid:27182", vault: "incoming", name: "Tab",
        key: btoa("s".repeat(32)), code: "ABCD-1234", expires: Math.floor(Date.now() / 1000) + 600 };
    const original = structuredClone(f.plugin.settings);
    let attempts = 0;
    f.plugin.enroll = async (input, consent) => {
        attempts++;
        assert.deepEqual(input, setup);
        assert.equal(consent, true);
        throw new Error("This setup has expired. Create a new code in Add Device.");
    };
    const input = fields.get("obsetync-setup");
    const text = JSON.stringify(setup);
    input.value = text.slice(0, 30);
    input.oninput();
    assert.equal(input.value, text.slice(0, 30), "a partial keyboard insertion must survive");
    input.value += text.slice(30);
    input.oninput();
    assert.equal(input.value, "");
    assert.equal(attempts, 0);
    const connect = buttons.get("Connect");
    await connect.onclick();
    assert.equal(attempts, 0);
    await invoke("Allow one enrollment over HTTP:toggle", true);
    await Promise.all([connect.onclick(), connect.onclick()]);
    assert.equal(attempts, 1);
    assert.equal(connect.disabled, true);
    assert(labels.some(label => /This setup has expired/.test(label)));
    assert.equal(labels.some(label => label?.includes(setup.code)), false);
    buttons.get("Use another setup").onclick();
    assert.notEqual(fields.get("obsetync-setup"), input);
    await connect.onclick();
    assert.equal(attempts, 1);
    assert.deepEqual(f.plugin.settings, original);
    assert.equal(f.effects.saves, 0);
});

test("first sync requires a current plan and a separate click, including after a review error", async () => {
    const f = fixture(true), calls = [];
    f.setBlocked(false);
    f.plugin.settings.firstSyncPending = true;
    const plan = { localFiles: 2, remoteFiles: 17, root: "1".repeat(64), includeConfig: false, ignores: ["temporary/"] };
    f.plugin.reviewFirstSync = async approved => {
        calls.push(approved);
        if (calls.length === 1) throw new Error("offline");
        if (!approved) return plan;
        assert.equal(approved, plan);
        f.plugin.settings.firstSyncPending = false;
        return null;
    };
    f.tab.display();
    const start = buttons.get("Start first sync"), check = buttons.get("Check vault");
    assert.equal(start.hidden, true);
    await check.onclick();
    await start.onclick();
    assert.equal(calls.length, 1);
    assert(labels.some(label => /offline/.test(label)));
    assert(labels.some(label => label === "Sync is paused. offline"));
    await check.onclick();
    assert.equal(start.hidden, false);
    assert(labels.some(label => /2 visible local files · 17 server files/.test(label)));
    assert(labels.some(label => /conflict copies/.test(label)));
    assert(labels.some(label => /temporary/.test(label)));
    await Promise.all([start.onclick(), start.onclick()]);
    assert.deepEqual(calls, [undefined, undefined, plan]);
    assert.equal(f.plugin.settings.firstSyncPending, false);
});

test("first sync shows a capacity refusal and cannot start from a stale preview", async () => {
    const f = fixture(true), calls = [];
    f.setBlocked(false); f.plugin.settings.firstSyncPending = true;
    const plan = { localFiles: 100_000, remoteFiles: 65_536, root: "1".repeat(64), includeConfig: false, ignores: [] };
    f.plugin.reviewFirstSync = async approved => {
        calls.push(approved);
        if (calls.length === 1) return plan;
        throw new Error("First sync paused. The server reports 65,537 entries and this version supports up to 65,536. Keep this vault and its sync data. Use a compatible version or a separately verified smaller archive.");
    };
    f.tab.display();
    const start = buttons.get("Start first sync"), review = buttons.get("Check vault");
    await review.onclick(); assert.equal(start.hidden, false);
    assert(labels.some(label => /preliminary/i.test(label) && /memory|paths/i.test(label)));
    await start.onclick(); assert.equal(start.hidden, true);
    assert.match(labels.at(-1), /^First sync paused\. The server reports/);
    assert.match(labels.at(-1), /65,537.*65,536/);
    assert.match(labels.at(-1), /compatible version.*verified smaller archive/);
    await start.onclick(); assert.deepEqual(calls, [undefined, plan]);
    assert.equal(f.plugin.settings.firstSyncPending, true); assert.equal(f.effects.syncs, 0);
});

test("an engine failure after approval stays visible on reopen with one retry action", async () => {
    const f = fixture(true);
    f.setBlocked(false);
    f.plugin.settings.firstSyncPending = true;
    f.plugin.syncEngineOrNull = () => null;
    f.plugin.reviewFirstSync = async approved => {
        if (!approved) return { remoteFiles: 3, localFiles: 0, root: "root", ignores: [] };
        f.plugin.settings.firstSyncPending = false;
        throw new Error("Cannot write the vault");
    };
    f.tab.display();
    await buttons.get("Check vault").onclick();
    await buttons.get("Start first sync").onclick();
    f.tab.hide();
    buttons.clear();
    labels.length = 0;
    f.tab.display();
    assert(labels.some(label => /First sync stopped.*Cannot write the vault/.test(label)));
    assert(!buttons.has("Start first sync"));
    const retry = buttons.get("Retry sync");
    await Promise.all([retry.onclick(), retry.onclick()]);
    assert.equal(f.effects.syncs, 1);
});

test("claimed credentials with a failed save expose recovery in the settings tab", async () => {
    const f = fixture(false);
    f.setBlocked(false);
    f.plugin.enroll = async () => {
        f.plugin.settings.enrolled = true;
        f.plugin.settings.firstSyncPending = true;
        throw new Error("Select Check vault to retry");
    };
    await invoke("Enrollment Code:text", "ABCD-1234");
    await invoke("Enrollment Code:button");
    assert(controls.has("Disconnect device:button"), "Tab did not refresh after claim");
    assert.equal(globalThis.__settingsFence.notices.at(-1), "Select Check vault to retry");
    assert.equal(buttons.has("Sync Now"), false);
    let checked = false;
    f.plugin.reviewFirstSync = async () => { checked = true; throw new Error("disk full"); };
    await buttons.get("Check vault").onclick();
    assert.equal(checked, true);
    assert.equal(f.effects.syncs, 0);
    assert.equal(buttons.get("Start first sync").hidden, true);
});

test("auto-sync toggle updates the running engine and persists the preference", async () => {
    const f = fixture();
    f.setBlocked(false);
    for (const enabled of [false, true]) {
        await invoke("Upload edits automatically:toggle", enabled);
        assert.equal(f.effects.autoSync, enabled);
        assert.equal(f.plugin.settings.autoSync, enabled);
    }
    assert.equal(f.effects.saves, 2);
});

test("upload priority reaches the running engine from the dropdown", async () => {
    const f = fixture(true);
    f.setBlocked(false);
    await invoke("Upload priority:dropdown", "newest");
    assert.equal(f.effects.priority, "newest");
    assert.equal(f.plugin.settings.syncPriority, "newest");
    assert.equal(f.effects.saves, 1);
});

test("download order is independent of upload priority", async () => {
    const f = fixture(true);
    f.setBlocked(false);
    for (const choice of ["newest", "server"]) {
        await invoke("Download priority:dropdown", choice);
        assert.equal(f.effects.download, choice);
        assert.equal(f.plugin.settings.downloadPriority, choice);
        assert.equal(f.plugin.settings.syncPriority, DEFAULT_SETTINGS.syncPriority);
    }
    assert.equal(f.effects.saves, 2);
});

test("poll interval rejects malformed and overflowing timer delays", async () => {
    const f = fixture(true);
    f.setBlocked(false);
    for (const value of ["", "30abc", "5.5", "4", "2147484", "Infinity"]) {
        await invoke("Sync Interval:text", value);
    }
    assert.equal(f.effects.saves, 0);
    for (const value of ["5", "2147483"]) {
        await invoke("Sync Interval:text", value);
        assert.equal(f.plugin.settings.syncIntervalMs, Number(value) * 1000);
    }
});

test("startup delay defaults to 30 seconds and accepts only bounded whole seconds", async () => {
    const f = fixture(true);
    f.setBlocked(false);
    assert.equal(f.plugin.settings.startupDelayMs, 30000);
    for (const value of ["", " ", "-1", "301", "1.5", "NaN", "Infinity"]) {
        await invoke("Startup delay:text", value);
    }
    assert.equal(f.plugin.settings.startupDelayMs, 30000);
    assert.equal(f.effects.saves, 0);
    await invoke("Startup delay:text", "0");
    assert.equal(f.plugin.settings.startupDelayMs, 0);
    await invoke("Startup delay:text", "300");
    assert.equal(f.plugin.settings.startupDelayMs, 300000);
});

test("blocked handoff fences enrollment and direct sync/server mutation actions", async () => {
    const enrolled = fixture(false);
    await invoke("Enrollment Code:text", "ABCD-1234");
    await invoke("Enrollment Code:button");
    assert.equal(enrolled.effects.enrolls, 0);

    const active = fixture(true);
    await invoke("Sync Now:button");
    await invoke("Show debug info:button");
    await invoke("Full Rescan:button");
    await invoke("Reconcile with server:button");
    await invoke("Server root history:button");
    assert.equal(active.effects.histories, 0, "history cannot open a current transport after handoff");
    assert.equal(active.effects.syncs, 0); assert.equal(active.effects.scans, 0);
    assert.equal(active.effects.reconciles, 0); assert.equal(active.effects.rollbacks, 0);
    assert.equal(active.effects.forces, 0);

    const rollback = fixture(true);
    rollback.setBlocked(false);
    await invoke("Server root history:button");
    assert.equal(rollback.effects.histories, 1);
    const rollbackButton = [...controls.keys()].find(key => key.startsWith("1970-") && key.endsWith(":button"));
    assert(rollbackButton, "actual history renderer did not create its rollback callback");
    await invoke(rollbackButton);
    rollback.setBlocked(true);
    await buttons.get("Restore entire vault").onclick();
    assert.equal(rollback.effects.rollbacks, 0);
    assert.equal(rollback.effects.forces, 0);
});

test("restore reviews a pinned diff and requires an explicit current confirmation", async () => {
    for (const step of ["cancel", "hide", "vault", "no-current", "retry", "accept"]) {
        const f = fixture(true);
        f.setBlocked(false);
        if (step === "no-current") f.plugin.getRootHistory = async () => [
            { created_ms: 1, current: false, total_files: 1, device_id: "device", root: "a".repeat(64) }];
        await invoke("Server root history:button");
        const review = [...controls.keys()].find(key => key.startsWith("1970-") && key.endsWith(":button"));
        if (step === "no-current") { assert.equal(review, undefined); continue; }
        await invoke(review);
        assert.equal(f.effects.rollbacks, 0);
        assert(labels.some(label => label.includes("1 removed") && label.includes("1 added")));
        const confirm = buttons.get("Restore entire vault");
        assert.ok(confirm);
        if (step === "cancel") buttons.get("Cancel").onclick();
        if (step === "hide") f.tab.hide();
        if (step === "vault") f.plugin.settings.vaultId = "changed";
        if (step === "retry") await invoke("Server root history:button");
        await Promise.all([confirm.onclick(), confirm.onclick()]);
        assert.equal(f.effects.rollbacks, step === "accept" ? 1 : 0);
    }
});

test("an interrupted move needs file recovery before a queued scan", () => {
    const f = fixture();
    f.setBlocked(false);
    const engine = f.plugin.syncEngineOrNull();
    engine.isBulkChangeReviewRequired = () => true;
    engine.hasInterruptedRemoval = () => true;
    engine.hasPendingRootWork = () => true;
    engine.getState = () => "error";
    f.tab.display();
    assert(labels.includes("Check files after an interrupted move"));
    assert(labels.includes("How to check the files"));
    assert(labels.some(label => label.includes("pending-removal-v1") && label.includes(".trash")));
    assert(buttons.has("Retry sync"));
    assert(!buttons.has("Review changes"));
    assert.equal(f.effects.scans, 0);
    assert.equal(f.effects.syncs, 0);
});

test("retry recovers an uncertain publication before offering a new review", async () => {
    const f = fixture();
    f.setBlocked(false);
    const engine = f.plugin.syncEngineOrNull();
    engine.isBulkChangeReviewRequired = () => true;
    engine.hasPendingRootWork = () => true;
    engine.getState = () => "error";
    f.tab.display();
    assert(labels.includes("Local recovery stopped"));
    assert(!buttons.has("Review changes"));
    assert(!buttons.has("Reconcile with server"));
    await buttons.get("Retry sync").onclick();
    assert.equal(f.effects.syncs, 1);
    assert.equal(f.effects.scans, 0);
});

test("overview leads a held offline edit through the guarded review action", async () => {
    const f = fixture();
    f.setBlocked(false);
    const engine = f.plugin.syncEngineOrNull();
    engine.isBulkChangeReviewRequired = () => true;
    engine.getLocalCheck = () => ({ remaining: 0, failed: 0, changed: 1 });
    f.tab.display();
    const review = buttons.get("Review changes");
    assert(review);
    assert(labels.includes("Local changes need review"));
    await Promise.all([review.onclick(), review.onclick()]);
    assert.equal(f.effects.scans, 1);
    f.tab.hide();
    await review.onclick();
    assert.equal(f.effects.scans, 1);
    assert.equal(f.effects.syncs, 0);
});

test("manual sync reports missing files even with matching roots and no local queue", async () => {
    const f = fixture();
    f.setBlocked(false);
    const engine = f.plugin.syncEngineOrNull();
    engine.getIncomingStatus = () => ({ unfetched: 2, held: 0, excluded: 0, needsCheck: true });
    await invoke("Sync Now:button");
    assert.match(globalThis.__settingsFence.notices.at(-1), /2 not received/);
    engine.getIncomingStatus = () => ({ unfetched: 0, held: 0, excluded: 0, needsCheck: false });
    await invoke("Sync Now:button");
    assert.match(globalThis.__settingsFence.notices.at(-1), /^In sync/);
});

test("overview keeps repair actions out of onboarding and shows the retry at a memory hold", async () => {
    fixture(false);
    assert(!labels.includes("History and repair"));
    assert(!buttons.has("Sync Now"));
    const f = fixture();
    f.setBlocked(false);
    const engine = f.plugin.syncEngineOrNull();
    engine.getState = () => "error";
    engine.getLastError = () => ({ origin: "push", ts: 1, limit: "memory", message: "private details" });
    f.tab.display();
    for (const section of ["What to sync", "Timing and presence", "History and repair",
        "Device and connection", "Support and diagnostics"]) assert(labels.includes(section));
    assert(labels.includes("Sync paused at the memory limit"));
    const stale = buttons.get("Retry sync");
    f.tab.display();
    await stale.onclick();
    assert.equal(f.effects.syncs, 0);
    const retry = buttons.get("Retry sync");
    await Promise.all([retry.onclick(), retry.onclick()]);
    assert.equal(f.effects.syncs, 1);
    await invoke("Local sync data:button");
    assert(labels.includes("Counters loaded without disk access."));
});

test("a stale or blocked settings tab cannot open support information", async () => {
    for (const end of ["open", "hide", "refresh", "blocked"]) {
        const f = fixture();
        f.setBlocked(end === "blocked");
        const before = globalThis.__settingsFence.reports;
        const click = controls.get("Show debug info:button");
        if (end === "hide") f.tab.hide();
        if (end === "refresh") f.tab.display();
        await click();
        assert.equal(globalThis.__settingsFence.reports - before, end === "open" ? 1 : 0);
    }
});

test("reconcile only reports all content present after a completed check", async () => {
    const f = fixture();
    f.setBlocked(false);
    for (const [result, expected] of [
        [{ skipped: "busy" }, /already running/],
        [{ skipped: "inactive" }, /inactive/],
        [{ deferred: 2, drifted: 1, readErrors: 1, uploadErrors: 0 }, /2 deferred/],
        [{ deferred: 0 }, /Server already has all content/],
    ]) {
        f.plugin.syncEngineOrNull().reconcileContent = async () => ({
            smallUploaded: 0, largeUploaded: 0, treeChunksUploaded: 0, ...result,
        });
        const start = globalThis.__settingsFence.notices.length;
        await invoke("Reconcile with server:button");
        const notices = globalThis.__settingsFence.notices.slice(start);
        assert.equal(notices.length, 1);
        assert.match(notices[0], expected);
    }
});
