/** Run the production review API. A changed live set may be reviewed again,
 * but unrelated failures, a false scope and unbounded retries are never success. */
export async function drainReviewedNativeRoot(engine, { scopeIsCurrent, onStale, now = () => performance.now(),
    maxAttempts = 3 } = {}) {
    if (typeof scopeIsCurrent !== "function" || !Number.isSafeInteger(maxAttempts) || maxAttempts < 1 || maxAttempts > 3) {
        throw new TypeError("invalid reviewed native root scenario");
    }
    const result = { version: 2, reviewCalls: 0, confirmations: 0, staleStops: 0,
        reviewMs: 0, confirmationMs: 0 };
    for (let attempt = 0; attempt < maxAttempts; attempt++) {
        const reviewStarted = now();
        const review = await engine.reviewFullScan(scopeIsCurrent);
        result.reviewMs += now() - reviewStarted; result.reviewCalls++;
        const confirmationStarted = now(); result.confirmations++;
        try {
            await engine.confirmFullScan(review);
            result.confirmationMs += now() - confirmationStarted;
            return result;
        } catch (error) {
            result.confirmationMs += now() - confirmationStarted;
            const lastError = engine.getLastError();
            const expected = error instanceof Error && error.message === "Some reviewed changes remain pending; review again" &&
                lastError?.origin === "push" && lastError.message === "Pending changes differ from the reviewed scan candidates";
            if (!expected || !engine.isBulkChangeReviewRequired() || typeof onStale !== "function" ||
                attempt + 1 >= maxAttempts || scopeIsCurrent() !== true) throw error;
            result.staleStops++;
            await onStale();
        }
    }
    throw new Error("review attempts exhausted");
}

/** v2 adds review, rehash and possibly a second confirmation; v1 latency
 * thresholds are not a qualification of this different experiment. */
export function nonComparableNativeRootQualification(previous) {
    return { ...previous, localSamplingEligible: false, localQualificationEligible: false, releaseEligible: false,
        resultGate: { ...previous.resultGate, evaluated: false, passed: false,
            reasons: ["v2 includes explicit review and rescans; v1 thresholds cannot qualify this workload"] },
        reasons: [...previous.reasons, "v2 includes explicit review and rescans; v1 thresholds cannot qualify this workload"] };
}

/** Count actual sequential input rows consumed by the first materialization.
 * Adapter stat calls are not equivalent: reviewed WAL metadata can avoid them. */
export function trackMaterializationRows(rows) {
    let consumed = 0;
    const tracked = new Proxy(rows, {
        get(target, key, receiver) {
            if (typeof key === "string" && /^(0|[1-9]\d*)$/.test(key)) {
                if (Number(key) !== consumed) throw new Error("materialization row order changed");
                consumed++;
            }
            return Reflect.get(target, key, receiver);
        },
    });
    return { rows: tracked, consumed: () => consumed };
}

/** The first protected desktop upsert plan can use reviewed WAL metadata;
 * later selection must still physically stat every source. */
export function quietMaterializationStatsValid({ count, first, total, protectedReview, runtime }) {
    if (![count, first, total].every(Number.isSafeInteger) || count < 1 || first < 0 || total < first) return false;
    const planningMayReuseMetadata = protectedReview === true && runtime === "desktop";
    return (planningMayReuseMetadata ? first <= count : first === count) && total - first === count;
}
