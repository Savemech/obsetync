import { strict as assert } from "node:assert";
import { TFile } from "obsidian";
import { fixture, gate, hashFor, pathAt, rows } from "./engine-root-test-fixture";
import { ROOT_INTENT_PATH } from "./root-intent";
import { ResourceVisibilityGate } from "./resource-governor";
import { syncOverview } from "./sync-health";
import { ObsetyncMobileIO } from "./platform";
import { hashFileStreaming } from "./push";
import { blake3 } from "@noble/hashes/blake3.js";
import { configureHashTuning, getHashTuning, hashTuningForRuntime } from "./hash-runtime";
import { workSchedulerSnapshot, yieldWork } from "./work-scheduler";

(globalThis as any).window ??= globalThis;
(globalThis as any).__obsetyncTestNotice = () => ({ setMessage() {}, hide() {} });

async function eventually(predicate: () => boolean) {
    for (let i = 0; i < 500; i++) {
        if (predicate()) return;
        await new Promise(resolve => setTimeout(resolve, 10));
    }
    assert.fail("saved file check did not settle");
}

async function inconsistentAbsence() {
    for (const action of ["modified", "created", "deleted"] as const) {
        const f = await fixture(1), path = pathAt(action === "created" ? 1 : 0);
        try {
            const { engine } = await f.create("stale-stat", { active: false, autoSync: false });
            f.source.set(path, 2);
            await f.journal.append({ action, path, ts: 2, synced: false });
            const stat = engine.io.stat.bind(engine.io);
            engine.io.stat = (p: string) => p === path ? Promise.resolve(null) : stat(p);
            const statBulk = engine.io.statBulk.bind(engine.io);
            engine.io.statBulk = () => { const files = statBulk(); files.delete(path); return files; };
            await engine.start();
            assert.equal(f.server.requests.length, 0, "missing metadata contradicted by a present file");
            assert.equal(f.server.entries.get(path)?.hash, action === "created" ? undefined : hashFor(1));
            assert(!engine.hasConfirmedMatch());
            assert((await f.cold()).journal.unsyncedCount() > 0);
            engine.io.stat = stat;
            engine.io.statBulk = statBulk;
            await engine.forceSync();
            await eventually(() => !engine.getLocalCheck()?.remaining && !engine.isBusy());
            assert.equal(f.server.entries.get(path)?.hash, hashFor(2));
            assert.equal((await f.cold()).journal.unsyncedCount(), 0);
        } finally { await f.close(); }
    }
}

async function silentWriteDuringPush() {
    for (const action of ["modified", "created", "renamed", "deleted", "live", "lost", "lost-delete"] as const) {
        const f = await fixture(1);
        const path = pathAt(action === "created" || action === "renamed" ? 1 : 0);
        try {
            const { engine } = await f.create("replay", { active: false, autoSync: false });
            const live = action === "live" || action === "lost" || action === "lost-delete";
            const removed = action === "lost-delete" || action === "deleted";
            if (live) {
                await engine.start();
                await eventually(() => !engine.getLocalCheck() && !engine.isBusy());
                if (removed) {
                    f.source.delete(path);
                    const id = await f.journal.append({ action: "deleted", path, ts: 2, synced: false });
                    engine.pendingChanges.add({ action: "deleted", path }, id);
                } else await f.event(engine, path, 2);
            } else {
                if (action === "deleted") f.source.delete(path);
                else f.source.set(path, 2);
                if (action === "renamed") f.source.delete(pathAt(0));
                await f.journal.append({ action, path,
                    oldPath: action === "renamed" ? pathAt(0) : undefined, ts: 2, synced: false });
            }
            const stat = engine.io.stat.bind(engine.io), statBulk = engine.io.statBulk.bind(engine.io);
            engine.io.stat = (p: string) => p === path && f.source.has(p)
                ? Promise.resolve({ mtime: 2, size: 1 }) : stat(p);
            engine.io.statBulk = () => {
                const files = statBulk();
                if (removed) files.delete(path);
                else files.set(path, { mtime: 2, size: 1 });
                return files;
            };
            f.control.beforeRootAnswer = async () => {
                f.source.set(path, 3);
                if (action.startsWith("lost")) throw new Error("response lost after publication");
            };
            if (live) await engine.forceSync();
            else await engine.start();
            if (action.startsWith("lost")) {
                assert(engine.hasPendingRootWork(), action);
                await engine.forceSync();
                assert(!engine.hasPendingRootWork(), action);
            }
            await eventually(() => !engine.getLocalCheck()?.remaining && !engine.isBusy());
            assert.equal(f.server.entries.get(path)?.hash, removed ? undefined : hashFor(2));
            assert.equal(f.source.get(path), 3);
            assert(!engine.hasConfirmedMatch(), action);
            const cold = await f.cold();
            assert.equal(cold.journal.unsyncedCount(), 1, action);
            assert(cold.base.bulkChangeApproval, action);
            assert.equal(f.server.requests.length, 1, action);
        } finally { await f.close(); }
    }
}

async function recreatedDuringInterruptedDelete() {
    for (const fault of ["native-commit", "lost-then-rebuild", "check-io", "retire", "during-retire", "after-retire"] as const) {
        const f = await fixture(2), path = pathAt(0);
        try {
            const { engine } = await f.create("delete");
            f.source.delete(path);
            const id = await f.journal.append({ action: "deleted", path, ts: 2, synced: false });
            engine.pendingChanges.add({ action: "deleted", path }, id);
            f.control.commitFailure = fault === "native-commit";
            const late = fault === "during-retire" || fault === "after-retire";
            if (late) f.control.boundary = async event => {
                if (rows(event, ROOT_INTENT_PATH).some(row => row.op === "retire")) f.source.set(path, 3);
            };
            f.control.beforeRootAnswer = async () => {
                if (!late) f.source.set(path, 3);
                if (fault === "after-retire") {
                    const store = engine.rootRuntime.intents, retire = store.retire.bind(store);
                    store.retire = async (id: unknown) => { await retire(id); throw new Error("after retire"); };
                }
                if (fault === "lost-then-rebuild") throw new Error("accepted with lost reply");
                if (fault === "check-io") f.control.statErrors.set(path, new Error("disk busy"));
                if (fault === "retire") engine.rootRuntime.intents.retire = async () => { throw new Error("before retire"); };
            };
            await engine.pushPending();
            f.control.boundary = undefined;
            if (fault === "during-retire") {
                await engine.pullRemote();
                assert(!engine.hasConfirmedMatch(), "a recreation while closing the receipt blocks confirmation");
                assert.equal((await f.cold()).journal.unsyncedCount(), 1);
            }
            if (fault === "after-retire") {
                const before = await f.cold();
                assert.equal(before.pending, null);
                assert.equal(before.journal.unsyncedCount(), 0, "restart before the final live check");
            }
            await engine.stopAndDrain();
            if (fault === "check-io") assert((await f.cold()).pending?.terminal, "retain a receipt until stat succeeds");
            f.control.beforeRootAnswer = undefined;
            if (fault === "retire") {
                const before = await f.cold();
                assert(before.pending?.terminal);
                assert.equal(before.journal.unsyncedCount(), 1);
            }
            f.control.statErrors.clear();
            f.control.commitFailure = false;
            const next = await f.create("reopen", { active: false });
            // The just re-created file is missing from Obsidian's index.
            next.engine.io.statBulk = () => new Map([[pathAt(1), { size: 1, mtime: 1 }]]);
            if (fault === "lost-then-rebuild") {
                const rebuild = next.tree.rebuild_from_entries_in_version;
                next.tree.rebuild_from_entries_in_version = () => { throw new Error("rebuild interrupted"); };
                await assert.rejects(next.engine.start(), /rebuild interrupted/);
                next.tree.rebuild_from_entries_in_version = rebuild;
            }
            await next.engine.start();
            await eventually(() => !next.engine.getLocalCheck()?.remaining && !next.engine.isBusy());
            const cold = await f.cold();
            assert.equal(f.source.get(path), 3);
            assert.equal(f.server.entries.has(path), false);
            assert(!next.engine.hasConfirmedMatch(), fault);
            assert.equal(cold.journal.unsyncedCount(), 1, fault);
            assert.equal(cold.journal.oldestUnsynced()?.path, path);
            assert(cold.base.bulkChangeApproval, fault);
            assert.equal(cold.pending, null);
            assert.equal(f.server.requests.length, 1, fault);
        } finally { await f.close(); }
    }
}

async function boundedPublicationChecks() {
    const f = await fixture(1200);
    try {
        const { engine } = await f.create("many-published");
        const paths = [...f.source.keys()];
        await engine.checkPublishedFiles(paths.slice(0, 3));
        const first = engine.getLocalCheck();
        assert.deepEqual([first.total, first.remaining], [3, 3]);
        await engine.checkPublishedFiles([paths[2]]);
        assert.equal(engine.getLocalCheck().total, 3, "repeated publication double-counted a pending check");
        await engine.checkPublishedFiles(paths);
        assert.equal(engine.getLocalCheck()?.remaining, paths.length);
        assert.equal(engine.getLocalCheck()?.total, paths.length);
        assert.notEqual(engine.getLocalCheck()?.generation, first.generation);
        assert.equal(engine.localCheck.published.size, 0, "collapse a long drain into the current base snapshot");
        f.source.set(pathAt(0), 2);
        engine.io.stat = async () => ({ mtime: 1, size: 1 });
        engine.scheduleLocalCheck();
        await eventually(() => !!engine.getLocalCheck()?.changed);
        assert(!engine.hasConfirmedMatch());
        assert.equal((await f.cold()).journal.unsyncedCount(), 1);
    } finally { await f.close(); }
}

async function silentChange() {
    const f = await fixture(1), path = pathAt(0);
    try {
        const { engine } = await f.create("offline", { active: false, autoSync: true });
        f.source.set(path, 2);
        engine.io.stat = async () => ({ mtime: 1, size: 1 });
        engine.io.statBulk = () => new Map([[path, { mtime: 1, size: 1 }]]);
        await engine.start();
        assert(!engine.hasConfirmedMatch());
        assert.equal(syncOverview(engine).title, "Checking saved files");
        await eventually(() => !engine.getLocalCheck()?.remaining && !engine.isBusy());
        assert.equal(f.source.get(path), 2);
        assert.equal(f.server.entries.get(path)?.hash, hashFor(1));
        assert.equal(f.server.requests.length, 0);
        const cold = await f.cold();
        assert.equal(cold.base.getHash(path), hashFor(1));
        assert.equal(cold.journal.unsyncedCount(), 1);
        assert(cold.base.bulkChangeApproval);
        assert(!engine.hasConfirmedMatch());
        assert.equal(syncOverview(engine).title, "Local changes need review");
        const review = await engine.reviewFullScan(() => true);
        assert.deepEqual(review.components.map((c: any) => c.path), [path]);
        await engine.confirmFullScan(review);
        assert.equal(f.server.entries.get(path)?.hash, hashFor(2));
        assert.equal((await f.cold()).journal.unsyncedCount(), 0);
    } finally { await f.close(); }
}

async function failedRead() {
    const f = await fixture(2);
    try {
        const { engine } = await f.create("read-error", { active: false });
        f.control.beforeRead = async path => { if (path === pathAt(0)) throw new Error("offline read failure"); };
        await engine.start();
        await eventually(() => !engine.getLocalCheck()?.remaining && !engine.isBusy());
        assert.equal(engine.getLocalCheck()?.failed, 1);
        assert.deepEqual(engine.getLocalCheck()?.failedPaths, [pathAt(0)]);
        assert.equal(syncOverview(engine).title, "1 local file unverified");
        engine.pendingChanges.add({ path: pathAt(1), action: "modified" });
        assert.equal(syncOverview(engine).title, "1 local file unverified");
        assert.match(syncOverview(engine).queue, /1 queued locally/);
        assert.equal(engine.pendingIdleStatus(), "sync ⚠ 1 local file unverified");
        engine.pendingChanges.claim(engine.pendingChanges.capture(), [pathAt(1)]);
        assert(!engine.hasConfirmedMatch());
        assert.equal(f.server.requests.length, 0);
        const retried: string[] = [];
        f.control.beforeRead = async path => { retried.push(path); };
        await engine.forceSync();
        await eventually(() => !engine.getLocalCheck() && !engine.isBusy());
        assert.deepEqual(retried, [pathAt(0)], "retry must not read verified neighbours again");
        assert(engine.hasConfirmedMatch());
        assert.equal(f.server.requests.length, 0);
        assert.equal((await f.cold()).journal.unsyncedCount(), 0);
    } finally { await f.close(); }
}

async function manyFailedReads() {
    const f = await fixture(10), visibility = new ResourceVisibilityGate("mobile", true);
    try {
        const { engine } = await f.create("many-failures", { active: false, visibilityGate: visibility });
        let reads = 0;
        f.control.beforeRead = async () => { reads++; throw new Error("offline read failure"); };
        await engine.start();
        await eventually(() => !engine.getLocalCheck()?.remaining && !engine.isBusy());
        assert.equal(engine.getLocalCheck()?.failedPaths.length, 8);
        assert.equal(engine.getLocalCheck()?.failed, 10);
        visibility.setVisible(false);
        visibility.setVisible(true);
        await engine.resumeMobileLifecycle();
        await eventually(() => !engine.isBusy() && !engine.lifecycleResume);
        assert.equal(reads, 10, "foreground must not restart a completed scan");
        assert.equal(engine.getLocalCheck()?.remaining, 0);
        f.control.beforeRead = async path => {
            if (path === pathAt(9)) throw new Error("ninth recovery still blocked");
        };
        await engine.forceSync();
        await eventually(() => !engine.getLocalCheck()?.remaining && !engine.isBusy());
        assert.deepEqual(engine.getLocalCheck()?.failedPaths, [pathAt(9)]);
        assert(!engine.hasConfirmedMatch());
    } finally { visibility.dispose(); await f.close(); }
}

async function pendingReadWhileHidden() {
    const f = await fixture(3), hold = gate(), visibility = new ResourceVisibilityGate("mobile", true);
    try {
        const { engine } = await f.create("hidden", { active: false, visibilityGate: visibility });
        const reads: string[] = [];
        f.control.beforeRead = async path => {
            reads.push(path);
            if (reads.length === 1) await hold.wait();
        };
        await engine.start();
        await hold.entered;
        visibility.setVisible(false);
        hold.resolve();
        await visibility.waitForQuiescence();
        assert.equal(reads.length, 1);
        assert.equal(engine.getLocalCheck().remaining, 3);
        assert(!engine.hasConfirmedMatch());
        visibility.setVisible(true);
        await engine.resumeMobileLifecycle();
        await eventually(() => !engine.getLocalCheck() && !engine.isBusy());
        assert.equal(reads.length, 4);
        assert.equal(reads[0], reads[1]);
        assert(engine.hasConfirmedMatch());
    } finally { hold.resolve(); visibility.dispose(); await f.close(); }
}

async function liveWorkOvertakesBackgroundRead() {
    const f = await fixture(2), hold = gate();
    try {
        const { engine } = await f.create("live-edit", { active: false });
        f.control.beforeRead = async path => {
            if (path === pathAt(0)) await hold.wait();
        };
        await engine.start();
        await hold.entered;
        await f.event(engine, pathAt(1), 2);
        await engine.pushPending();
        assert.equal(f.server.entries.get(pathAt(1))?.hash, hashFor(2));
        assert(!engine.hasConfirmedMatch());
        hold.resolve();
        await eventually(() => !engine.getLocalCheck() && !engine.isBusy());
        assert.equal(f.server.requests.length, 1);
        assert.equal((await f.cold()).journal.unsyncedCount(), 0);
    } finally { hold.resolve(); await f.close(); }
}

async function stopJoinsTheRead() {
    const f = await fixture(2), hold = gate();
    try {
        const { engine } = await f.create("stop", { active: false });
        let reads = 0;
        f.control.beforeRead = async () => { reads++; await hold.wait(); };
        await engine.start();
        await hold.entered;
        let done = false;
        const stopped = engine.stopAndDrain().then(() => { done = true; });
        await new Promise(resolve => setTimeout(resolve, 10));
        assert(!done, "released runtime during a pending native read");
        hold.resolve();
        await stopped;
        assert.equal(reads, 1);
        assert.equal(engine.getLocalCheck(), null);
        assert.equal(f.server.requests.length, 0);
        assert.equal(engine.localCheckTimer, null);
    } finally { hold.resolve(); await f.close(); }
}

async function desktopVerificationWindows() {
    const previous = getHashTuning();
    const f = await fixture(5), hold = gate();
    try {
        configureHashTuning({ ...hashTuningForRuntime("desktop"), readConcurrency: 2 });
        const { engine } = await f.create("parallel-check");
        engine.io.getAbsolutePath = (path: string) => path;
        const reads: string[] = [];
        engine.hashStableFile = async (path: string, stat: unknown) => {
            reads.push(path);
            if (reads.length === 2) await hold.wait();
            if (path === pathAt(2)) throw new Error("unreadable sibling");
            return { hash: hashFor(path === pathAt(1) ? 2 : 1), stat };
        };
        engine.beginLocalCheck();
        const first = engine.checkLocalBatch(performance.now());
        await hold.entered;
        assert.deepEqual(reads, [pathAt(0), pathAt(1)]);
        assert.equal(engine.getLocalCheck().remaining, 5);
        engine.syncing = true;
        hold.resolve();
        await first;
        assert.equal(engine.getLocalCheck().remaining, 5, "an interrupted window must keep its rows");
        engine.syncing = false;
        configureHashTuning({ ...getHashTuning(), readConcurrency: 1 });
        await eventually(() => !engine.getLocalCheck()?.remaining && !engine.isBusy());
        assert.deepEqual(reads.slice(2), [...f.source.keys()]);
        assert.equal(engine.getLocalCheck().changed, 1);
        assert.deepEqual(engine.getLocalCheck().failedPaths, [pathAt(2)]);
        const cold = await f.cold();
        assert.equal(cold.journal.oldestUnsynced()?.path, pathAt(1));
        assert(cold.base.bulkChangeApproval);
        assert(!engine.hasConfirmedMatch());
    } finally { hold.resolve(); await f.close(); configureHashTuning(previous); }
}

async function desktopCheckRetriesAfterSchedulerPressure() {
    const previous = getHashTuning(), f = await fixture(1);
    try {
        configureHashTuning(hashTuningForRuntime("desktop"));
        const { engine } = await f.create("busy-scheduler");
        let reads = 0;
        f.control.beforeRead = () => { reads++; };
        engine.beginLocalCheck();
        const busy = Promise.allSettled(Array.from({ length: workSchedulerSnapshot().maxPendingJobs },
            () => yieldWork({ lane: "interactive" })));
        engine.scheduleLocalCheck();
        await Promise.resolve();
        assert(engine.localCheckTimer != null, "maintenance admission failure needs a timer retry");
        await busy;
        await eventually(() => !engine.getLocalCheck() && !engine.isBusy());
        assert.equal(reads, 1);
        assert.equal(engine.getLastError(), null);
    } finally { await f.close(); configureHashTuning(previous); }
}

async function mobileChecksRespectInputAndLag() {
    type EditorChange = (editor?: unknown, info?: { file: TFile }) => void;
    type Indexed = (file: TFile, saved: string) => void;
    const f = await fixture(15), refs = new Set<EditorChange>();
    try {
        const indexed = new Set<Indexed>();
        Object.assign(f.app, { metadataCache: {
            on(event: string, handler: Indexed) {
                assert.equal(event, "changed");
                indexed.add(handler);
                return handler;
            },
            offref(ref: Indexed) { indexed.delete(ref); },
        } });
        Object.assign(f.app.workspace, {
            on(event: string, handler: EditorChange) {
                assert.equal(event, "editor-change");
                refs.add(handler);
                return handler;
            },
            offref(ref: EditorChange) { refs.delete(ref); },
            getLeavesOfType: () => [],
        });
        const { engine } = await f.create("input", { active: false });
        await engine.start();
        // Step one scheduled turn at a time, independently of wall-clock timer jitter.
        function unschedule() {
            clearTimeout(engine.localCheckTimer);
            engine.localCheckTimer = null;
        }
        unschedule();
        assert.equal(refs.size, 1);
        let reads = 0;
        f.control.beforeRead = async () => {
            if (++reads === 1) for (const edit of refs) edit();
        };
        await engine.checkLocalBatch(performance.now());
        unschedule();
        assert.equal(reads, 1, "an editor event must end the current slice after its read");
        assert.equal(engine.localCheck.pauseMs, 32);
        engine.localEditUntil = 0;
        await engine.checkLocalBatch(performance.now() - 50);
        unschedule();
        assert.equal(reads, 2, "a late timer must start at most one read");
        assert.equal(engine.localCheck.pauseMs, 32);
        await engine.checkLocalBatch(performance.now());
        unschedule();
        assert(reads >= 3 && reads <= 6);
        assert(engine.localCheck.pauseMs >= 8 && engine.localCheck.pauseMs <= 32);
        engine.scheduleLocalCheck();
        await eventually(() => !engine.getLocalCheck() && !engine.isBusy());
        assert.equal(reads, 15);
        assert(engine.hasConfirmedMatch());
        const displayed = engine.untilNextWork();
        const file = Object.assign(new TFile(), { path: pathAt(0), stat: { size: 1, mtime: 5 } });
        let draft = "A";
        const editor = { lineCount: () => 1, getLine: () => draft };
        Object.assign(f.app.workspace, { getLeavesOfType: () => [{ view: { file, editor } }] });
        for (const edit of refs) edit(editor, { file });
        assert(displayed.aborted, "permission to close survived an editor event until the next tick");
        assert.equal(syncOverview(engine).mode, "saving", "an editor change must mask the old green state");
        assert(engine.hasConfirmedMatch(), "UI-only edit hints cannot change durable sync authority");
        draft = "B";
        for (const edit of refs) edit(editor, { file });
        f.source.set(file.path, 5);
        await engine.eventRefs.find((ref: { event: string }) => ref.event === "modify").callback(file);
        assert.equal(indexed.size, 1);
        for (const update of indexed) update(file, "A");
        assert(engine.hasUnsavedEdits(), "saving the earlier draft must not clear a newer edit");
        Object.assign(f.app.workspace, { getLeavesOfType: () => [] });
        for (const update of indexed) update(file, "A");
        assert(engine.hasUnsavedEdits(), "switching tabs did not save the second edit");
        for (const update of indexed) update(file, "B");
        assert.equal(engine.hasUnsavedEdits(), false);
        assert.equal(syncOverview(engine).confirmed, false, "save is not upload confirmation");
        await engine.stopAndDrain();
        assert.equal(refs.size, 0);
        assert.equal(indexed.size, 0);
    } finally { await f.close(); }
}

async function mobileProgressDoesNotRebuildTheRoot() {
    const f = await fixture(48);
    try {
        const { engine, treeState } = await f.create("progress", { active: false });
        const progress: string[] = [];
        engine.onStatusUpdate = (text: string) => { if (text.startsWith("sync … checking ")) progress.push(text); };
        await engine.start();
        const initial = treeState.rootHashReads;
        const startedAt = performance.now();
        progress.length = 0;
        await eventually(() => !engine.getLocalCheck() && !engine.isBusy());
        assert.equal(treeState.rootHashReads - initial, 1, "read the root only at final confirmation");
        assert(progress.length <= Math.ceil((performance.now() - startedAt) / 250), "progress repainted on every slice");
        assert(engine.hasConfirmedMatch());
    } finally { await f.close(); }
}

async function mobileReadGuard() {
    const f = await fixture(1);
    try {
        const { engine } = await f.create("guard", { active: false });
        const path = pathAt(0), expected = { mtime: 1, size: 1 };
        let latest = expected, stats = 0, reads = 0;
        const adapter = {
            stat: async () => { stats++; return { type: "file", ...latest }; },
            readBinary: async () => { reads++; return Uint8Array.of(1).buffer; },
        };
        const io = new ObsetyncMobileIO({ vault: { adapter } } as any);
        const run = () => hashFileStreaming(path, io, engine.wasm, undefined, 1, undefined, undefined, expected);
        assert.equal(await run(), hashFor(1));
        assert.deepEqual({ stats, reads }, { stats: 1, reads: 1 });
        latest = { mtime: 1, size: 96 << 20 };
        await assert.rejects(run(), /changed before/);
        latest = { mtime: 10, size: 1 };
        await assert.rejects(run(), /changed before/);
        assert.equal(reads, 1, "failed preconditions reached the adapter read");
    } finally { await f.close(); }
}

async function mobileWithoutRanges() {
    for (const size of [1 << 20, 96 << 20]) {
        const f = await fixture(1), path = pathAt(0);
        const fits = size === 1 << 20;
        // Never allocate the refused attachment, even in the fixture.
        const payload = new Uint8Array(fits ? size : 1);
        const hash = Buffer.from(blake3(payload)).toString("hex");
        try {
            f.base.setEntry(path, hash, 1, size);
            f.server.entries.set(path, { hash, mtime: 1, size });
            const seed = await f.create("seed", { active: false });
            f.base.setTreeBaseRoot(seed.tree.root_hash_hex());
            await f.base.save();
            f.server.root = f.base.treeBaseRoot!;
            const { engine } = await f.create("no-ranges", { active: false });
            let reads = 0;
            const adapter = {
                stat: async (target: string) => target === path ? { type: "file", mtime: 1, size } : null,
                readBinary: async () => { reads++; return payload.buffer; },
                exists: async (target: string) => target === path,
            };
            engine.io = new ObsetyncMobileIO({ vault: { adapter, getFiles: () => [{ path, stat: { mtime: 1, size } }] } } as any);
            await engine.start();
            await eventually(() => !engine.getLocalCheck()?.remaining && !engine.isBusy());
            assert.equal(reads, fits ? 1 : 0, "mobile verification must admit before any whole-file read");
            assert.equal(engine.hasConfirmedMatch(), fits);
            assert.equal(engine.getLocalCheck()?.failed ?? 0, fits ? 0 : 1);
            assert.equal(f.server.requests.length, 0);
        } finally { await f.close(); }
    }
}

async function run() {
    await inconsistentAbsence();
    await silentWriteDuringPush();
    await recreatedDuringInterruptedDelete();
    await boundedPublicationChecks();
    await silentChange();
    await failedRead();
    await manyFailedReads();
    await pendingReadWhileHidden();
    await liveWorkOvertakesBackgroundRead();
    await stopJoinsTheRead();
    await desktopVerificationWindows();
    await desktopCheckRetriesAfterSchedulerPressure();
    const previous = getHashTuning();
    // The test hasher enforces 64 KiB updates.
    configureHashTuning({ ...hashTuningForRuntime("mobile"), feedBytes: 65536, maxFeedBytes: 65536 });
    try {
        await mobileChecksRespectInputAndLag();
        await mobileProgressDoesNotRebuildTheRoot();
        await mobileReadGuard();
        await mobileWithoutRanges();
    } finally { configureHashTuning(previous); }
    console.log("saved-files-check.test: offline edit, read failure, mobile resume, live work and drain passed");
}

const unfinished = () => assert.fail("unfinished local checks");
process.once("beforeExit", unfinished);
void run().finally(() => process.off("beforeExit", unfinished)).catch(error => { console.error(error); process.exitCode = 1; });
