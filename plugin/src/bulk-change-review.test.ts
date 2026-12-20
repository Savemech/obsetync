import { strict as assert } from "node:assert";
import { fixture, pathAt } from "./engine-root-test-fixture";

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

async function run() {
    await sameCountDifferentPathsMustBeReviewed();
    await settingsAndApiScopeFence();
    await changedActionMetadataOrDirtyGenerationRequiresReview();
    await failedScanLeavesRestartFence();
    await changedScopeBeforeRootDispatch();
    await newQueuedPathCannotInheritApproval();
    console.log("bulk-change-review.test: 6 engine integration suites passed");
}
function unfinished() { console.error("bulk review suite did not finish"); process.exitCode = 1; }
process.once("beforeExit", unfinished);
void run().finally(() => process.off("beforeExit", unfinished)).catch(error => { console.error(error); process.exitCode = 1; });
