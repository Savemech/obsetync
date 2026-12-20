import { median, nearestRankPercentile } from "./native-root-metrics.mjs";

/** v2 proves stale-set refusal and fresh review; it makes no v1 preemption claim. */
export function summarizeNativeRootAuditV2(results) {
    if (!Array.isArray(results) || results.length < 1) throw new RangeError("invalid v2 audit results");
    const injectionEvidence = new Set();
    for (const result of results) {
        const { audit, review, diagnostics, callback } = result ?? {};
        // Historical v2 recorded physical stats; newer runs count consumed
        // rows. Accept each complete pair without relabelling old evidence.
        const rows = diagnostics?.auditInjectionAfterMaterializationRows === 256 &&
            audit?.injectedAfterMaterializationRows === 256 &&
            diagnostics?.auditInjectionAfterMaterializationStats === undefined && audit?.injectedAfterMaterializationStats === undefined;
        const stats = diagnostics?.auditInjectionAfterMaterializationStats === 256 &&
            audit?.injectedAfterMaterializationStats === 256 &&
            diagnostics?.auditInjectionAfterMaterializationRows === undefined && audit?.injectedAfterMaterializationRows === undefined;
        const entries = audit?.entriesByRoot, live = audit?.liveCutsByRoot, ordinals = audit?.reviewOrdinalsByRoot,
            confirmations = audit?.confirmationOrdinalsByRoot,
            opportunities = callback?.callbackToExactAcceptedRootOpportunity?.rootAdmissionOpportunities;
        if (result.scenario !== "audit-edits" || result.measurementVersion !== 2 || audit?.version !== 2 ||
            !Number.isSafeInteger(result.count) || result.count <= 256 || !Number.isFinite(result.durationMs) || result.durationMs <= 0 ||
            review?.version !== 2 || !Number.isSafeInteger(review.reviewCalls) || review.reviewCalls < 2 || review.reviewCalls > 3 ||
            review.confirmations !== review.reviewCalls || review.staleStops !== review.reviewCalls - 1 ||
            !Number.isFinite(review.reviewMs) || review.reviewMs < 0 ||
            !Number.isFinite(review.confirmationMs) || review.confirmationMs < 0 ||
            diagnostics?.reviewInvalidations !== review.staleStops || diagnostics.auditReviewCalls !== review.reviewCalls ||
            diagnostics.auditConfirmationCalls !== review.confirmations ||
            diagnostics.auditInjectionCalls !== 1 || diagnostics.auditInitialReviewCalls !== 1 ||
            !(rows || stats) ||
            diagnostics.auditRootPublicationsAtInjection !== 0 || diagnostics.auditRootAdmissionsAtInjection !== 0 ||
            diagnostics.auditRootAdmissionsAtCallbacksComplete !== 0 || diagnostics.unexpectedFailures !== 0 ||
            callback?.probes !== 73 || callback.exactPublished !== 70 || callback.supersededByAcceptedSuccessor !== 3 ||
            callback.callbackToExactAccepted?.samples !== 70 || !Number.isFinite(callback.callbackToExactAccepted.p95Ms) ||
            callback.callbackToExactAccepted.p95Ms < 0 ||
            callback.callbackToExactAcceptedRootOpportunity?.samples !== 70 || opportunities?.samples !== 70 ||
            !Number.isSafeInteger(opportunities.p95) || opportunities.p95 < 1 ||
            audit.callbackToFirstRootAdmission?.samples !== 73 || !Number.isFinite(audit.callbackToFirstRootAdmission.p95Ms) ||
            audit.callbackToFirstRootAdmission.p95Ms < 0 ||
            audit.injectionPhase !== "initial-review-materialization" ||
            !Number.isFinite(audit.initialReviewAttemptMs) || audit.initialReviewAttemptMs < 0 ||
            !Number.isFinite(audit.injectionToInitialReviewReturnMs) || audit.injectionToInitialReviewReturnMs < 0 ||
            audit.injectionToInitialReviewReturnMs > audit.initialReviewAttemptMs ||
            !Array.isArray(entries) || !Array.isArray(live) || !Array.isArray(ordinals) || !Array.isArray(confirmations) ||
            !entries.length || entries.length !== live.length || entries.length !== ordinals.length || entries.length !== confirmations.length ||
            entries.some(value => !Number.isSafeInteger(value) || value < 1 || value > 256) ||
            live.some((value, index) => !Number.isSafeInteger(value) || value < 0 || value > entries[index] ||
                (value > 0 && (ordinals[index] < 2 || confirmations[index] < 2))) ||
            ordinals.some(value => !Number.isSafeInteger(value) || value < 1 || value > review.reviewCalls) ||
            confirmations.some(value => !Number.isSafeInteger(value) || value < 1 || value > review.confirmations) ||
            live.reduce((sum, value) => sum + value, 0) !== 70 ||
            entries.reduce((sum, value) => sum + value, 0) !== result.count + 70) {
            throw new Error("native root v2 stale-review proof is incomplete");
        }
        injectionEvidence.add(rows ? "materialization rows" : "physical stat calls (historical v2)");
    }
    const distribution = values => ({ p50: median(values), p95: nearestRankPercentile(values, 0.95) });
    return [{ scenario: "audit-edits", version: 2, diagnosticOnly: true, runs: results.length,
        injectionEvidence: [...injectionEvidence], drainMs: distribution(results.map(result => result.durationMs)),
        reviewMs: distribution(results.map(result => result.review.reviewMs)),
        confirmationMs: distribution(results.map(result => result.review.confirmationMs)),
        injectionToReviewReturnMs: distribution(results.map(result => result.audit.injectionToInitialReviewReturnMs)),
        callbackToFirstRootP95Ms: distribution(results.map(result => result.audit.callbackToFirstRootAdmission.p95Ms)),
        callbackToExactAcceptedP95Ms: distribution(results.map(result => result.callback.callbackToExactAccepted.p95Ms)),
        rootAdmissionOpportunitiesP95: distribution(results.map(result =>
            result.callback.callbackToExactAcceptedRootOpportunity.rootAdmissionOpportunities.p95)),
        staleStops: results.map(result => result.review.staleStops) }];
}

export function nativeRootAuditV2Status() {
    return { diagnosticOnly: true, localSamplingEligible: false, localQualificationEligible: false,
        releaseEligible: false, reasons: ["v2 measures stale-review refusal and re-review, not the v1 preemption diagnostic"],
        releaseLimitations: ["Node host-shell timing does not qualify Obsidian or mobile lifecycle behavior"] };
}
