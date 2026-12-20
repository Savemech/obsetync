import { strict as assert } from "node:assert";
import { test } from "node:test";
import { drainReviewedNativeRoot, nonComparableNativeRootQualification } from "./lib/native-root-review-scenario.mjs";

const pending = () => new Error("Some reviewed changes remain pending; review again");
const stale = { origin: "push", message: "Pending changes differ from the reviewed scan candidates" };

test("live retry performs a fresh review after the changed-path stop", async () => {
    let generation = 0, calls = 0, release = 0;
    const engine = {
        async reviewFullScan(check) { assert(check()); return { generation: ++generation }; },
        async confirmFullScan(review) { assert.equal(review.generation, ++calls); if (calls === 1) throw pending(); },
        getLastError: () => stale, isBulkChangeReviewRequired: () => true,
    };
    const result = await drainReviewedNativeRoot(engine, { scopeIsCurrent: () => true, now: () => 1,
        onStale: async () => { release++; } });
    assert.deepEqual(result, { version: 2, reviewCalls: 2, confirmations: 2, staleStops: 1, reviewMs: 0, confirmationMs: 0 });
    assert.equal(release, 1);
});

test("unexpected failure and changed scope are never retried as review stops", async () => {
    for (const [failure, lastError, scope] of [
        [new Error("network failed"), stale, true],
        [pending(), { origin: "push", message: "disk failed" }, true],
        [pending(), stale, false],
    ]) {
        let retries = 0;
        const engine = { reviewFullScan: async () => ({}), confirmFullScan: async () => { throw failure; },
            getLastError: () => lastError, isBulkChangeReviewRequired: () => true };
        await assert.rejects(drainReviewedNativeRoot(engine, { scopeIsCurrent: () => scope,
            onStale: async () => { retries++; } }), error => error === failure);
        assert.equal(retries, 0);
    }
});

test("retry count is bounded and quiet success uses one review", async () => {
    let calls = 0;
    const engine = { reviewFullScan: async () => ({}), confirmFullScan: async () => { calls++; throw pending(); },
        getLastError: () => stale, isBulkChangeReviewRequired: () => true };
    await assert.rejects(drainReviewedNativeRoot(engine, { scopeIsCurrent: () => true,
        maxAttempts: 2, onStale: async () => {} }), /remain pending/);
    assert.equal(calls, 2);
    engine.confirmFullScan = async () => {};
    const quiet = await drainReviewedNativeRoot(engine, { scopeIsCurrent: () => true });
    assert.equal(quiet.reviewCalls, 1); assert.equal(quiet.confirmations, 1); assert.equal(quiet.staleStops, 0);
});

test("v1 qualification cannot report pass for v2 measurements", () => {
    const status = nonComparableNativeRootQualification({ localSamplingEligible: true,
        localQualificationEligible: true, releaseEligible: true, reasons: [],
        resultGate: { evaluated: true, passed: true, observed: { value: 1 } } });
    assert.equal(status.localSamplingEligible, false); assert.equal(status.localQualificationEligible, false);
    assert.equal(status.resultGate.evaluated, false); assert.equal(status.resultGate.passed, false);
    assert.match(status.reasons[0], /v1 thresholds/);
});
