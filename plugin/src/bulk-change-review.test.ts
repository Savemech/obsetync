import { strict as assert } from "node:assert";
import { DirtyPathSet, type DirtyFileChange } from "./dirty-set";
import { fixture, gate, hashFor, observe, pathAt, turns } from "./engine-root-test-fixture";
import { configureHashTuning, getHashTuning, hashTuningForRuntime } from "./hash-runtime";
import { ROOT_REVIEW_LIMITS } from "./root-reviewed-queue";
import { ResourceVisibilityGate } from "./resource-governor";

(globalThis as any).__obsetyncTestNotice = () => ({ setMessage() {}, hide() {} });

async function sameCountDifferentPathsMustBeReviewed() {
    const f = await fixture(400), a = await f.create("bulk-review");
    try {
        for (let i = 0; i < 100; i++) f.source.delete(pathAt(i));
        await assert.rejects(a.engine.fullScan(), /review/i);
        assert.equal(f.server.requests.length, 0);
        const review = await a.engine.reviewFullScan(() => true);
        assert.equal(review.deleted, 100);
        assert.equal(review.components.length, 100);
        assert(Object.isFrozen(review) && Object.isFrozen(review.components));
        assert.equal(a.engine.discardFullScanReview({ ...review }), false, "foreign copy discarded the owner");
        await assert.rejects(a.engine.confirmFullScan({ ...review }), /review/i);
        assert.equal(a.engine.fullScanReview.snapshot.review, review, "foreign confirmation consumed current review");
        f.source.set(pathAt(0), 1); f.source.delete(pathAt(100));
        await assert.rejects(a.engine.confirmFullScan(review), /review/i);
        assert.equal(a.engine.discardFullScanReview(review), false, "consumed review remained owned");
        assert.equal(f.server.requests.length, 0, "replacement deletion was published");
        await assert.rejects(a.engine.confirmFullScan(review), /review/i);
        const discarded = await a.engine.reviewFullScan(() => true);
        assert.equal(a.engine.discardFullScanReview(discarded), true);
        await assert.rejects(a.engine.confirmFullScan(discarded), /review/i);
        const next = await a.engine.reviewFullScan(() => true);
        assert.equal(next.deleted, 100);
        await a.engine.confirmFullScan(next);
        assert.equal(f.server.entries.has(pathAt(0)), true);
        assert.equal(f.server.entries.has(pathAt(100)), false);
        assert.equal(f.server.entries.size, 300);
        assert.equal(f.base.bulkChangeApproval, null);
    } finally { await f.close(); }
}

async function settingsAndApiScopeFence() {
    const f = await fixture(200), a = await f.create("scope-review");
    try {
        for (let i = 0; i < 100; i++) f.source.delete(pathAt(i));
        await assert.rejects(a.engine.reviewFullScan(() => false), /settings/i);
        let current = true;
        const review = await a.engine.reviewFullScan(() => current);
        current = false;
        await assert.rejects(a.engine.confirmFullScan(review), /settings/i);
        assert.equal(f.server.requests.length, 0);
        const second = await a.engine.reviewFullScan(() => true);
        f.control.assertApiScope = () => { throw new Error("changed identity"); };
        await assert.rejects(a.engine.confirmFullScan(second), /settings|identity/i);
        assert.equal(f.server.requests.length, 0);
    } finally { f.control.assertApiScope = undefined; await f.close(); }
}

async function changedActionMetadataOrDirtyGenerationRequiresReview() {
    for (const kind of ["action", "metadata", "dirty-generation"] as const) {
        const f = await fixture(2), a = await f.create(`changed-${kind}`);
        try {
            f.source.set(pathAt(0), 2);
            const review = await a.engine.reviewFullScan(() => true);
            assert.equal(review.components[0].action, "modified");
            if (kind === "action") f.source.delete(pathAt(0));
            else if (kind === "metadata") f.source.set(pathAt(0), 3);
            else await f.queue(a.engine, [pathAt(0)], 2);
            await assert.rejects(a.engine.confirmFullScan(review), /review/i);
            assert.equal(f.server.requests.length, 0, `${kind} escaped stale review`);
        } finally { await f.close(); }
    }
}

async function failedScanLeavesRestartFence() {
    const f = await fixture(10), a = await f.create("failed-review");
    try {
        f.source.set(pathAt(0), 2);
        a.engine.bulkChangeReviewRequired = true;
        const review = await a.engine.reviewFullScan(() => true);
        f.control.beforeRead = () => { throw new Error("synthetic read failure"); };
        await assert.rejects(a.engine.confirmFullScan(review), /synthetic read failure/);
        f.control.beforeRead = undefined;
        assert(f.base.bulkChangeApproval, "failure lost durable review fence");
        assert((await f.cold()).base.bulkChangeApproval, "fence was not persisted");
        const b = await f.create("restart-review");
        assert.equal(b.engine.isBulkChangeReviewRequired(), true, "restart did not expose the durable stop");
        await f.queue(b.engine, [pathAt(1)], 2);
        await b.engine.pushPending(true);
        assert.equal(f.server.requests.length, 0, "small post-restart queue bypassed fence");
        assert.equal(b.engine.bulkChangeReviewRequired, true);
        assert(f.base.bulkChangeApproval, "old marker was cleared before fresh approval");
    } finally { f.control.beforeRead = undefined; await f.close(); }
}

async function changedScopeBeforeRootDispatch() {
    const f = await fixture(10), a = await f.create("dispatch-scope");
    try {
        f.source.set(pathAt(0), 2);
        a.engine.bulkChangeReviewRequired = true;
        let current = true, checked = false;
        const review = await a.engine.reviewFullScan(() => current);
        f.control.beforeContentCheck = () => { checked = true; current = false; };
        await assert.rejects(a.engine.confirmFullScan(review), /review again/i);
        assert(checked, "test did not reach content-check boundary");
        assert.equal(f.server.requests.length, 0, "changed settings reached root dispatch");
        assert.equal(a.engine.bulkChangeReviewRequired, true);
        assert(f.base.bulkChangeApproval, "changed settings lost the durable stop fence");
    } finally { f.control.beforeContentCheck = undefined; await f.close(); }
}

async function newQueuedPathCannotInheritApproval() {
    const f = await fixture(10), a = await f.create("new-path");
    try {
        f.source.set(pathAt(0), 2);
        a.engine.bulkChangeReviewRequired = true;
        const review = await a.engine.reviewFullScan(() => true);
        let added = false;
        f.control.beforeRead = async () => {
            if (added) return;
            added = true;
            await f.queue(a.engine, [pathAt(1)], 2);
        };
        await assert.rejects(a.engine.confirmFullScan(review), /review again/i);
        assert(added, "test did not enqueue a new path during scanning");
        assert.equal(f.server.requests.length, 0, "unreviewed path reached root publication");
        assert.equal(a.engine.bulkChangeReviewRequired, true);
        assert(f.base.bulkChangeApproval);
    } finally { f.control.beforeRead = undefined; await f.close(); }
}

async function desktopScanJoinsTheAdmittedGroupOnError() {
    const f = await fixture(5), { engine } = await f.create("desktop-scan");
    const previous = getHashTuning(), first = gate(), fourth = gate();
    try {
        configureHashTuning(hashTuningForRuntime("desktop"));
        for (let i = 0; i < 5; i++) f.source.set(pathAt(i), 2);
        const reads: string[] = [], resolutions: string[] = [];
        engine.io.getAbsolutePath = (path: string) => { resolutions.push(path); return null; };
        f.control.beforeRead = async path => {
            reads.push(path);
            if (path === pathAt(0)) await first.wait();
            if (path === pathAt(1)) throw new Error("unreadable sibling");
            if (path === pathAt(3)) await fourth.wait();
        };
        const review = await engine.reviewFullScan(() => true);
        const scan = observe(engine.confirmFullScan(review));
        await Promise.all([first.entered, fourth.entered]);
        fourth.resolve();
        await turns();
        assert(!scan.state.settled, "scan released the owner before the first read settled");
        first.resolve();
        await scan.done;
        assert.match(String(scan.state.error), /unreadable sibling/);
        const expected = [0, 1, 2, 3].map(pathAt);
        assert.deepEqual(reads.sort(), expected);
        assert.deepEqual(resolutions.sort(), expected, "small scan resolved a path outside the actual read");
        assert.equal(f.server.requests.length, 0);
        assert.equal(f.journal.unsyncedCount(), 0);
        assert((await f.cold()).base.bulkChangeApproval);
    } finally { first.resolve(); fourth.resolve(); configureHashTuning(previous); await f.close(); }
}

async function sameMetadataCannotRestoreAnOlderDirtyHash() {
    const previous = getHashTuning();
    for (const runtime of ["mobile", "unknown"] as const) for (const current of [1, 3]) {
        const f = await fixture(1), { engine } = await f.create("same-metadata");
        try {
            configureHashTuning(hashTuningForRuntime(runtime));
            const path = pathAt(0);
            const [originalId] = await f.queue(engine, [path], 2);
            // Version 2's mtime and size survive both a revert to base and
            // a new edit. The server already has the stale object.
            let scanRead = false;
            engine.io.readFile = async (target: string) => {
                assert.equal(target, path);
                if (engine.state === "scanning") scanRead = true;
                return new Uint8Array([current]);
            };
            const review = await engine.reviewFullScan(() => true);
            await engine.confirmFullScan(review);
            assert(scanRead, "scan trusted mtime and size alone");
            assert.equal(f.server.entries.get(path)?.hash, hashFor(current), "stale dirty hash reached the server");
            if (current === 1) assert.equal(f.server.cuts.flat().find(row => row.path === path)?.throughId,
                originalId, "a metadata-only revert appended an unnecessary scan generation");
            const cold = await f.cold();
            assert.equal(cold.base.getHash(path), hashFor(current));
            assert.equal(cold.journal.unsyncedCount(), 0);
        } finally { configureHashTuning(previous); await f.close(); }
    }
}

async function desktopReviewedGenerationIsReadByPush() {
    const previous = getHashTuning();
    const f = await fixture(5), { engine } = await f.create("reviewed-desktop");
    try {
        configureHashTuning(hashTuningForRuntime("desktop"));
        const [changed, reverted, stale, inherited, unhashed, created] = Array.from({ length: 6 }, (_, i) => pathAt(i));
        const versions = new Map([[changed, 3], [reverted, 1], [stale, 4], [inherited, 5], [unhashed, 7], [created, 6]]);
        const rows = [...versions.keys()].map(path => ({
            path, action: path === created ? "created" as const : "modified" as const,
            hash: hashFor(2), mtime: 2, size: 1, ts: 2, synced: false,
        }));
        const ids = await f.journal.appendBatch(rows);
        rows.forEach((row, i) => {
            f.source.set(row.path, 2);
            engine.pendingChanges.add(row.path === unhashed ? { ...row, hash: undefined } : row, ids[i]);
        });
        const newer = await f.journal.append(rows[2]);
        engine.pendingChanges.add(rows[3]); // Carries a watermark but does not own it.
        const scanned: string[] = [], sent = new Set<string>();
        engine.io.readFile = async (path: string) => {
            if (engine.state === "scanning") scanned.push(path); else sent.add(path);
            return Uint8Array.of(versions.get(path)!); // Same stat as the old, server-known object.
        };
        await engine.confirmFullScan(await engine.reviewFullScan(() => true));
        assert.deepEqual(scanned.sort(), [stale, inherited, unhashed].sort());
        const cuts = new Map(f.server.cuts.flat().map(cut => [cut.path, cut.throughId]));
        for (const [i, { path }] of rows.entries()) {
            if (scanned.includes(path)) assert(cuts.get(path)! > newer);
            else assert.equal(cuts.get(path), ids[i]);
        }
        const cold = await f.cold();
        for (const [path, version] of versions) {
            assert(sent.has(path), "push trusted the reviewed digest");
            assert.equal(f.server.entries.get(path)?.hash, hashFor(version));
            assert.equal(cold.base.getHash(path), hashFor(version));
        }
        assert.equal(cold.journal.unsyncedCount(), 0);
    } finally { configureHashTuning(previous); await f.close(); }
}

async function reviewedPlanStatBound(mode: "desktop" | "mobile" | "with-delete") {
    const previous = getHashTuning(), count = 320;
    const visibilityGate = mode === "mobile" ? new ResourceVisibilityGate("mobile", true) : undefined;
    const f = await fixture(count), { engine } = await f.create("plan-stats", { visibilityGate });
    try {
        configureHashTuning(hashTuningForRuntime(mode === "mobile" ? "mobile" : "desktop"));
        const paths = Array.from({ length: count }, (_, i) => pathAt(i));
        await f.queue(engine, paths, 2);
        if (mode === "with-delete") f.source.delete(paths.at(-1)!);
        engine.setUploadPriority("sequential");
        const stat = engine.io.stat.bind(engine.io);
        const checked = new Set<string>();
        engine.io.stat = async (path: string) => { checked.add(path); return stat(path); };
        let initialChecks = 0;
        f.control.beforeRootAnswer = async () => {
            initialChecks ||= checked.size;
            if (visibilityGate) {
                assert.equal(f.server.diffs, 0, "a poll interrupted the approved batch sequence");
                engine.requestMobilePull();
            }
            for (const cut of f.server.cuts.at(-1)!) assert(checked.has(cut.path), "selected without a fresh stat");
        };
        await engine.confirmFullScan(await engine.reviewFullScan(() => true));
        if (visibilityGate) {
            assert(f.server.cuts.length > 1);
            await engine.lifecycleResume;
            assert.equal(f.server.diffs, 1, "notifications must coalesce after the last approved batch");
        }
        assert.equal(initialChecks, mode === "desktop" ? f.server.publicationSizes[0] : count,
            `${mode} first publication waited for ${initialChecks} stats`);
        assert.equal(checked.size, count);
        assert.equal((await f.cold()).journal.unsyncedCount(), 0);
    } finally { configureHashTuning(previous); await f.close(); }
}

async function reviewedDesktopSelectionStillStopsOnDrift() {
    const previous = getHashTuning();
    for (const drift of ["missing", "resized", "unreadable"]) {
        const f = await fixture(1), { engine } = await f.create("drift-" + drift);
        try {
            configureHashTuning(hashTuningForRuntime("desktop"));
            await f.queue(engine, [pathAt(0)], 2);
            const review = await engine.reviewFullScan(() => true);
            engine.io.stat = async () => {
                if (drift === "unreadable") throw new Error("read denied");
                return drift === "missing" ? null : { size: 2, mtime: 2 };
            };
            await assert.rejects(engine.confirmFullScan(review), /review|read denied/i);
            assert.equal(f.server.requests.length, 0);
            const cold = await f.cold();
            assert(cold.base.bulkChangeApproval);
            assert.equal(cold.journal.unsyncedCount(), 1);
            assert.equal(cold.base.getHash(pathAt(0)), hashFor(1));
        } finally { configureHashTuning(previous); await f.close(); }
    }
}

async function desktopReviewedRecoveryKeepsLateEdit() {
    const previous = getHashTuning();
    const f = await fixture(1), { engine } = await f.create("lost-review-answer");
    try {
        configureHashTuning(hashTuningForRuntime("desktop"));
        const path = pathAt(0);
        const [id] = await f.queue(engine, [path], 2);
        let latest = 0;
        f.control.beforeRootAnswer = async () => {
            latest = await f.event(engine, path, 3);
            throw new Error("accepted response lost");
        };
        await assert.rejects(engine.confirmFullScan(await engine.reviewFullScan(() => true)), /review again/i);
        assert(latest > id);
        const pending = await f.cold();
        assert.deepEqual(pending.pending?.intent.journalCuts, [{ path, throughId: id }]);
        assert(pending.base.bulkChangeApproval);
        assert(engine.hasPendingRootWork() && engine.isBulkChangeReviewRequired());
        await assert.rejects(engine.reviewFullScan(() => true), /finish local recovery/);
        f.control.beforeRootAnswer = undefined;
        f.control.beforeQueryAnswer = async () => { throw new Error("offline during recovery"); };
        await assert.rejects(engine.forceSync(), /offline during recovery/);
        assert.equal(engine.getState(), "error");
        assert(engine.hasPendingRootWork() && engine.isBulkChangeReviewRequired());
        const unavailable = await f.cold();
        assert.deepEqual(unavailable.pending, pending.pending);
        assert.equal(unavailable.base.treeBaseRoot, pending.base.treeBaseRoot);
        assert.deepEqual(unavailable.journal.unsynced(), pending.journal.unsynced());
        assert.equal(unavailable.journal.unsynced()[0]?.id, latest);
        f.control.beforeQueryAnswer = undefined;
        await engine.forceSync();
        assert(!engine.hasPendingRootWork(), "manual recovery must run before the review gate");
        assert.equal(engine.getState(), "idle");
        assert(!engine.hasConfirmedMatch());
        assert.match(engine.unfinishedStatus(), /review/);
        const cold = await f.cold();
        assert.equal(cold.pending, null);
        assert.equal(cold.base.getHash(path), hashFor(2));
        assert.deepEqual(cold.journal.unsynced().map(row => row.id), [latest]);
        assert(cold.base.bulkChangeApproval && engine.isBulkChangeReviewRequired());
        assert.equal(f.server.requests.length, 1);
    } finally {
        f.control.beforeQueryAnswer = f.control.beforeRootAnswer = undefined;
        configureHashTuning(previous);
        await f.close();
    }
}

async function reviewedRescanKeepsRecentUpsertsAheadOfTheBacklog() {
    const f = await fixture(1), { engine } = await f.create("recent-rescan");
    const live = Array.from({ length: 70 }, (_, i) => `live-${i}.md`);
    const active = live.at(-1)!;
    try {
        engine.setUploadPriority("sequential");
        await f.queue(engine, Array.from({ length: 1200 }, (_, i) => pathAt(i)), 2);
        const first = await engine.reviewFullScan(() => true);
        f.control.beforeRootAnswer = async () => {
            f.control.beforeRootAnswer = undefined;
            f.control.activePath = active;
            for (const path of live) await f.event(engine, path, 3);
            for (const version of [4, 5, 6]) await f.event(engine, active, version);
        };
        await assert.rejects(engine.confirmFullScan(first), /review again/i);
        assert(f.base.bulkChangeApproval);
        assert(f.server.cuts.length && !f.server.cuts.flat().some(cut => live.includes(cut.path)));
        const before = f.server.cuts.length;
        const review = await engine.reviewFullScan(() => true);
        const reviewed = engine.pendingChanges.capture();
        await engine.confirmFullScan(review);
        const cuts = f.server.cuts.slice(before);
        assert(cuts[0].some(cut => cut.path === active), "active note waited for the static backlog");
        assert.equal(cuts[0].length, ROOT_REVIEW_LIMITS.urgentPaths);
        assert(cuts[1].some(cut => !live.includes(cut.path)), "recent edits starved the backlog");
        const urgent = cuts.slice(0, 3).flat().filter(cut => live.includes(cut.path));
        assert.equal(new Set(urgent.map(cut => cut.path)).size, live.length);
        for (const cut of urgent) {
            assert(cut.throughId > reviewed.get(cut.path).journalId, "acknowledged the old callback generation");
            assert.equal(f.server.entries.get(cut.path)?.hash, hashFor(cut.path === active ? 6 : 3));
        }
        const cold = await f.cold();
        assert.equal(cold.journal.unsyncedCount(), 0);
        assert.equal(cold.base.bulkChangeApproval, null);
        assert.equal(cold.base.treeBaseRoot, f.server.root);
    } finally { await f.close(); }
}

async function onlyReviewedSuccessorsInheritUrgency() {
    const f = await fixture(1), { engine } = await f.create("recent-generations");
    try {
        const path = "live.md", recent = engine.recentLocalUpserts;
        const old: DirtyFileChange = { path, action: "modified", mtime: 2, size: 1, hash: hashFor(2), journalId: 7 };
        const next: DirtyFileChange = { ...old, action: "created", journalId: 8 };
        f.source.set(path, 2);
        await engine.reviewFullScan(() => true);
        const snapshot = engine.fullScanReview.snapshot;
        const capture = (change: DirtyFileChange) => {
            const dirty = new DirtyPathSet();
            dirty.add(change, change.journalId);
            return dirty.capture();
        };
        const refresh = (hint: DirtyFileChange, successor: DirtyFileChange, reviewed = hint, busy = false) => {
            recent.complete(path, recent.begin(path), hint);
            recent.refreshReviewedHints({ dirty: capture(reviewed), snapshot }, capture(successor), { has: () => busy });
            return recent.matches(hint);
        };
        assert(refresh({ ...old, journalId: undefined }, next), "session-only hint inherited a generation");
        assert(refresh(old, next, { ...old, journalId: 6 }), "reviewed generation differed from callback");
        assert(refresh(old, next, old, true), "in-flight edit was overtaken");
        assert(refresh({ ...old, mtime: 1 }, next), "different timestamp inherited priority");
        assert(refresh({ ...old, size: 2 }, next), "different size inherited priority");
        for (const change of [
            { journalId: undefined }, { journalId: 6 }, { journalId: 7 }, { journalId: Number.MAX_SAFE_INTEGER },
            { hash: undefined }, { hash: hashFor(3) }, { action: "deleted" }, { action: "modified" },
        ] as const) {
            assert(refresh(old, { ...next, ...change }), "invalid successor replaced the callback hint");
        }
        assert(!refresh(old, next) && recent.matches(next), "confirmed matching hash did not inherit priority");
    } finally { await f.close(); }
}

async function run() {
    await sameCountDifferentPathsMustBeReviewed();
    await settingsAndApiScopeFence();
    await changedActionMetadataOrDirtyGenerationRequiresReview();
    await failedScanLeavesRestartFence();
    await changedScopeBeforeRootDispatch();
    await newQueuedPathCannotInheritApproval();
    await desktopScanJoinsTheAdmittedGroupOnError();
    await sameMetadataCannotRestoreAnOlderDirtyHash();
    await desktopReviewedGenerationIsReadByPush();
    await reviewedDesktopSelectionStillStopsOnDrift();
    for (const mode of ["desktop", "mobile", "with-delete"] as const) await reviewedPlanStatBound(mode);
    await desktopReviewedRecoveryKeepsLateEdit();
    await reviewedRescanKeepsRecentUpsertsAheadOfTheBacklog();
    await onlyReviewedSuccessorsInheritUrgency();
    console.log("bulk-change-review.test: 14 suites passed");
}
function unfinished() { console.error("bulk review suite did not finish"); process.exitCode = 1; }
process.once("beforeExit", unfinished);
void run().finally(() => process.off("beforeExit", unfinished)).catch(error => { console.error(error); process.exitCode = 1; });
