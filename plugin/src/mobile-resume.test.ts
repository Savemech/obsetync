import { strict as assert } from "node:assert";
import { TFile } from "obsidian";
import { ObsetyncMobileIO } from "./platform";
import { ResourceVisibilityGate } from "./resource-governor";
import { JOURNAL_STORE_PATH } from "./journal";
import { ROOT_INTENT_PATH } from "./root-intent";
import { SYNC_BASE_STORE_PATH } from "./sync-base";
import { readStoreTestFrame } from "./segmented-store-test-io";
import { fixture, hashFor, pathAt, rows, turns } from "./engine-root-test-fixture";

// Real engine, WAL/base, and mobile wrapper. The adapter, server, tree and
// lifecycle events are synthetic; no native iOS or physical crash is claimed.
async function run(): Promise<void> {
    const globals = globalThis as any;
    const oldNotice = globals.__obsetyncTestNotice;
    globals.__obsetyncTestNotice = () => ({ setMessage() {}, hide() {} });
    const visibility = new ResourceVisibilityGate("mobile", true);
    const f = await fixture(1);
    const cycles = 100;
    const { engine } = await f.create("mobile-resume", { visibilityGate: visibility, autoSync: false });
    const path = pathAt(0);
    const adapter = {
        async stat(p: string) {
            const value = f.source.get(p);
            return value === undefined ? null : { type: "file", size: 1, mtime: 1 };
        },
        async readBinary(p: string) {
            await f.control.beforeRead?.(p);
            const value = f.source.get(p);
            if (value === undefined) throw Object.assign(new Error("missing"), { code: "ENOENT" });
            return Uint8Array.of(value).buffer;
        },
        async exists(p: string) { return f.source.has(p); },
    };
    engine.io = new ObsetyncMobileIO({ vault: { adapter,
        getFiles: () => [...f.source].map(([p]) => ({ path: p, stat: { size: 1, mtime: 1 } })) } } as any);
    f.control.contentMissing = true;
    const timeout = () => new Promise<void>(resolve => setTimeout(resolve, 0));
    try {
        for (let cycle = 0; cycle < cycles; cycle++) {
            const version = cycle + 2, mode = cycle % 5;
            const prior = hashFor(version - 1);
            f.source.set(path, version);
            const modify = engine.eventRefs.find((ref: any) => ref.event === "modify");
            assert(modify);
            await modify.callback(Object.assign(new TFile(), { path, stat: { size: 1, mtime: 1 } }));
            assert.equal(engine.hasConfirmedMatch(), false, `cycle ${cycle}: dirty edit reported confirmed`);
            let hit = false, uploadAborted = false;
            const hide = () => {
                assert.equal(visibility.setVisible(false, cycle % 2 ? "freeze" : "pagehide"), false);
                assert.equal(visibility.setVisible(false, "pagehide"), false, "duplicate hide created another epoch");
            };
            if (mode === 0) {
                f.control.beforePut = async signal => {
                    if (hit) return;
                    hit = true; hide();
                    uploadAborted = signal?.aborted === true;
                    throw new DOMException("synthetic interrupted upload", "AbortError");
                };
            } else if (mode === 1) {
                f.control.beforeRead = async () => { if (!hit) { hit = true; hide(); } };
            } else if (mode === 2) {
                f.control.beforeRootAnswer = async () => {
                    if (hit) return;
                    hit = true; hide();
                    throw new Error("synthetic network loss after accepted root");
                };
            } else if (mode === 3) {
                f.control.boundary = event => {
                    if (!hit && rows(event, JOURNAL_STORE_PATH).some(row => row.op === "ack")) {
                        hit = true; hide(); throw new Error("synthetic disk failure before ACK WAL");
                    }
                };
            } else { hit = true; hide(); }
            const push = mode === 4 ? Promise.resolve() : engine.pushPending();
            for (let turn = 0; turn < 80 && !hit; turn++) { await turns(); await timeout(); }
            assert(hit, `cycle ${cycle}: injection boundary not reached`);
            await push.catch(() => {});
            if (mode === 0) assert(uploadAborted, `cycle ${cycle}: active upload was not aborted`);
            assert.equal(visibility.snapshot().paused, true);
            assert.equal(engine.hasConfirmedMatch(), false, `cycle ${cycle}: hidden work reported confirmed`);
            assert.equal(f.source.get(path), version, `cycle ${cycle}: local edit disappeared`);
            const cold = await f.cold();
            if (mode === 0 || mode === 1 || mode === 4) {
                assert.equal(cold.base.getHash(path), prior);
                assert(cold.journal.unsynced().some(row => row.path === path));
                assert.equal(f.server.requests.length, cycle);
            } else {
                assert.equal(f.server.entries.get(path)?.hash, hashFor(version), "accepted server write not recorded");
                assert(cold.pending || cold.journal.unsynced().some(row => row.path === path), "durable recovery lost ownership");
            }
            f.control.beforePut = undefined;
            f.control.beforeRead = undefined;
            f.control.beforeRootAnswer = undefined;
            f.control.boundary = undefined;
            assert.equal(visibility.setVisible(true), true);
            assert.equal(visibility.setVisible(true), false, "duplicate foreground created a second resume");
            await engine.lifecycleResume;
            // Some intentional I/O failures require a manual retry after resume.
            if (f.journal.unsyncedCount() || engine.hasPendingRootWork()) await engine.forceSync();
            const settled = await f.cold();
            assert.equal(f.source.get(path), version);
            assert.equal(f.server.entries.get(path)?.hash, hashFor(version), `cycle ${cycle}: server lost the edit`);
            assert.equal(settled.base.getHash(path), hashFor(version), `cycle ${cycle}: cold base lost the edit`);
            assert.equal(settled.base.treeBaseRoot, f.server.root);
            assert.equal(settled.journal.unsyncedCount(), 0, `cycle ${cycle}: journal not retired`);
            assert.equal(settled.pending, null, `cycle ${cycle}: root intent not resolved`);
            assert.equal(f.server.requests.length, cycle + 1, `cycle ${cycle}: duplicate or missing publication`);
            assert.equal(visibility.snapshot().activeWork, 0);
        }
        assert.equal(f.server.queries >= 1, true, "network loss never required outcome recovery");
        // A short sequence only exercises log replay. Also cross snapshot rotation in all three stores.
        for (const dir of [JOURNAL_STORE_PATH, ROOT_INTENT_PATH, SYNC_BASE_STORE_PATH]) {
            const head = readStoreTestFrame(f.storage, `${dir}/head.json`);
            assert(head.snapshot.cut > 0 && head.snapshot.cut < head.sequence, `${dir}: expected a snapshot followed by new records`);
        }
        console.log(`mobile-resume.test: ${cycles} synthetic hide/resume cycles with compaction, disk and network interruption passed`);
    } finally {
        visibility.dispose();
        await f.close();
        if (oldNotice === undefined) delete globals.__obsetyncTestNotice;
        else globals.__obsetyncTestNotice = oldNotice;
    }
}
async function foregroundObligations(): Promise<void> {
    const globals = globalThis as any;
    const oldNotice = globals.__obsetyncTestNotice;
    globals.__obsetyncTestNotice = () => ({ setMessage() {}, hide() {} });
    const visibility = new ResourceVisibilityGate("mobile", true);
    const f = await fixture(1);
    const { engine } = await f.create("foreground-obligations", { visibilityGate: visibility, autoSync: false });
    const wait = async (condition: () => boolean) => {
        for (let i = 0; i < 500 && !condition(); i++) await new Promise(resolve => setTimeout(resolve, 2));
        assert(condition(), "foreground obligation did not settle");
    };
    const deferred = () => {
        let release!: () => void;
        const promise = new Promise<void>(resolve => { release = resolve; });
        return { promise, release };
    };
    try {
        // A foreground request arriving during an unrelated operation waits
        // for its owner, then performs both pull and object reconciliation.
        const blocked = deferred();
        let entered = false;
        const busy = engine.trackOperation(async () => {
            engine.syncing = true; entered = true;
            await blocked.promise; engine.syncing = false;
        }, undefined);
        assert(entered);
        visibility.setVisible(false, "pagehide");
        visibility.setVisible(true);
        assert.equal(engine.lifecycleResume, null);
        const beforeChecks = f.server.checks;
        f.control.contentMissing = true;
        blocked.release(); await busy;
        await wait(() => !engine.lifecycleResume && !engine.mobileResumeOwed);
        assert.equal(f.server.checks, beforeChecks + 1);
        assert(f.server.uploadedKinds.includes(0), "foreground did not restore the missing content");
        f.control.contentMissing = false;

        // A new root notification after a pull has begun is not consumed by
        // the earlier cycle. More notifications coalesce into one follow-up.
        const held = deferred();
        let seen = false;
        f.control.beforeContentCheck = async () => { if (!seen) { seen = true; await held.promise; } };
        const initialDiffs = f.server.diffs;
        const confirmed: number[] = [];
        engine.onStatusUpdate = (text: string) => {
            if (text === "sync ✓") confirmed.push(f.server.diffs - initialDiffs);
        };
        visibility.setVisible(false, "pagehide"); visibility.setVisible(true);
        await wait(() => seen);
        engine.requestMobilePull(); engine.requestMobilePull();
        held.release();
        await wait(() => !engine.lifecycleResume && !engine.mobilePullOwed);
        assert.equal(f.server.diffs, initialDiffs + 2);
        assert.deepEqual(confirmed, [2], "do not announce a match before checking the newer notification");
        engine.onStatusUpdate = () => {};
        f.control.beforeContentCheck = undefined;

        // A second visibility epoch cannot be cleared by the first cycle.
        const secondEpoch = deferred();
        let checking = false;
        f.control.beforeContentCheck = async () => { if (!checking) { checking = true; await secondEpoch.promise; } };
        const epochChecks = f.server.checks;
        visibility.setVisible(false, "pagehide"); visibility.setVisible(true);
        await wait(() => checking);
        visibility.setVisible(false, "pagehide"); visibility.setVisible(true);
        secondEpoch.release();
        await wait(() => !engine.lifecycleResume && !engine.mobileResumeOwed);
        assert.equal(f.server.checks, epochChecks + 2);
        f.control.beforeContentCheck = undefined;

        // Work hidden by the timer is deferred until the foreground cycle;
        // that full cycle satisfies the older poll without an extra pull.
        const hiddenDiffs = f.server.diffs, hiddenChecks = f.server.checks;
        visibility.setVisible(false, "pagehide");
        engine.requestMobilePull();
        await new Promise(resolve => setTimeout(resolve, 20));
        assert.equal(f.server.diffs, hiddenDiffs);
        visibility.setVisible(true);
        await wait(() => !engine.lifecycleResume && !engine.mobileResumeOwed &&
            !engine.mobilePullOwed);
        assert.equal(f.server.diffs, hiddenDiffs + 1);
        assert.equal(f.server.checks, hiddenChecks + 1);

        // Completing a resumed scan must not consume the full-cycle debt.
        const oldScan = engine.fullScan;
        let scans = 0;
        engine.fullScan = async () => { scans++; };
        engine.fullScanLifecyclePending = true;
        const scanChecks = f.server.checks;
        visibility.setVisible(false, "pagehide"); visibility.setVisible(true);
        await wait(() => !engine.lifecycleResume && !engine.mobileResumeOwed);
        assert.equal(scans, 1);
        assert.equal(f.server.checks, scanChecks + 1);
        engine.fullScan = oldScan;

        // Failed object reconciliation retains the foreground obligation until
        // a later timer or notification explicitly permits another attempt.
        let rejected = 0;
        f.control.beforeContentCheck = async () => { rejected++; throw new Error("synthetic object check failure"); };
        visibility.setVisible(false, "pagehide"); visibility.setVisible(true);
        await wait(() => !engine.lifecycleResume && engine.mobileWorkSuspended);
        assert(engine.mobileResumeOwed);
        assert.equal(rejected, 1);
        await new Promise(resolve => setTimeout(resolve, 20));
        assert.equal(rejected, 1);
        f.control.beforeContentCheck = undefined;
        assert.equal(engine.hasConfirmedMatch(), false);
        await engine.forceSync();
        assert.equal(engine.mobileResumeOwed, null, "manual retry should complete the pending foreground cycle");

        // A review fence retains the full cycle, while later remote signals
        // still receive their own pull. Completing review releases the debt.
        engine.bulkChangeReviewRequired = true;
        visibility.setVisible(false, "pagehide"); visibility.setVisible(true);
        await wait(() => !engine.lifecycleResume && engine.mobileWorkSuspended);
        assert(engine.mobileResumeOwed);
        const reviewDiffs = f.server.diffs;
        engine.requestMobilePull();
        await wait(() => !engine.lifecycleResume && engine.mobileWorkSuspended);
        assert.equal(f.server.diffs, reviewDiffs + 1);
        assert(engine.mobileResumeOwed);
        await engine.trackOperation(() => engine.completeBulkChangeApproval("test"), undefined);
        await wait(() => !engine.lifecycleResume && !engine.mobileResumeOwed);

        // A failed request retains its debt without a tight retry loop.
        const original = engine.api.getDiff;
        let failures = 0;
        engine.api.getDiff = async () => { failures++; throw new Error("synthetic offline"); };
        engine.requestMobilePull();
        await wait(() => !engine.lifecycleResume && engine.mobileWorkSuspended);
        assert.equal(failures, 1);
        await new Promise(resolve => setTimeout(resolve, 20));
        assert.equal(failures, 1);
        assert(engine.mobilePullOwed);
        engine.api.getDiff = original;
        engine.requestMobilePull();
        await wait(() => !engine.lifecycleResume && !engine.mobilePullOwed);
    } finally {
        visibility.dispose();
        await f.close();
        if (oldNotice === undefined) delete globals.__obsetyncTestNotice;
        else globals.__obsetyncTestNotice = oldNotice;
    }
}
const unfinished = () => assert.fail("mobile resume test stalled");
process.once("beforeExit", unfinished);
void run().then(foregroundObligations).finally(() => process.off("beforeExit", unfinished))
    .catch(error => { console.error(error); process.exitCode = 1; });
