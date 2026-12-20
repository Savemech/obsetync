import { strict as assert } from "node:assert";
import { test } from "node:test";
import { nativeRootAuditV2Status, summarizeNativeRootAuditV2 } from "./lib/native-root-audit-v2.mjs";

const valid = () => ({ scenario: "audit-edits", measurementVersion: 2, count: 512, durationMs: 200,
    review: { version: 2, reviewCalls: 2, confirmations: 2, staleStops: 1, reviewMs: 3, confirmationMs: 100 },
    diagnostics: { reviewInvalidations: 1, auditReviewCalls: 2, auditConfirmationCalls: 2, auditInjectionCalls: 1, auditInitialReviewCalls: 1,
        auditInjectionAfterMaterializationRows: 256, auditRootPublicationsAtInjection: 0,
        auditRootAdmissionsAtInjection: 0, auditRootAdmissionsAtCallbacksComplete: 0, unexpectedFailures: 0 },
    callback: { probes: 73, exactPublished: 70, supersededByAcceptedSuccessor: 3,
        callbackToExactAccepted: { samples: 70, p95Ms: 20 },
        callbackToExactAcceptedRootOpportunity: { samples: 70, rootAdmissionOpportunities: { samples: 70, p95: 2 } } },
    audit: { version: 2, injectionPhase: "initial-review-materialization", injectedAfterMaterializationRows: 256,
        initialReviewAttemptMs: 10, injectionToInitialReviewReturnMs: 5,
        callbackToFirstRootAdmission: { samples: 73, p95Ms: 7 },
        entriesByRoot: [256, 256, 70], liveCutsByRoot: [0, 0, 70], reviewOrdinalsByRoot: [2, 2, 2],
        confirmationOrdinalsByRoot: [2, 2, 2] } });

test("v2 audit summarizes explicit re-review without v1 qualification", () => {
    const [summary] = summarizeNativeRootAuditV2([valid()]);
    assert.equal(summary.version, 2); assert.equal(summary.diagnosticOnly, true);
    assert.deepEqual(summary.staleStops, [1]); assert.equal(summary.reviewMs.p50, 3);
    const status = nativeRootAuditV2Status();
    assert.equal(status.localQualificationEligible, false); assert.equal(status.releaseEligible, false);
    assert.deepEqual(summary.injectionEvidence, ["materialization rows"]);
});

test("historical v2 stat evidence remains readable without being relabelled as rows", () => {
    const row = valid();
    delete row.diagnostics.auditInjectionAfterMaterializationRows;
    delete row.audit.injectedAfterMaterializationRows;
    row.diagnostics.auditInjectionAfterMaterializationStats = 256;
    row.audit.injectedAfterMaterializationStats = 256;
    assert.deepEqual(summarizeNativeRootAuditV2([row])[0].injectionEvidence, ["physical stat calls (historical v2)"]);
    row.audit.injectedAfterMaterializationRows = 256;
    assert.throws(() => summarizeNativeRootAuditV2([row]), /proof is incomplete/);
});

test("v2 rejects a live path published before the second review", () => {
    const row = valid(); row.audit.reviewOrdinalsByRoot[2] = 1;
    assert.throws(() => summarizeNativeRootAuditV2([row]), /proof is incomplete/);
    const notConfirmed = valid(); notConfirmed.audit.confirmationOrdinalsByRoot[2] = 1;
    assert.throws(() => summarizeNativeRootAuditV2([notConfirmed]), /proof is incomplete/);
});

test("v2 rejects missing stale stops, changed injection and lost entries", () => {
    for (const change of [
        row => { row.review.staleStops = 0; },
        row => { row.diagnostics.auditInjectionAfterMaterializationRows = 255; },
        row => { row.audit.injectedAfterMaterializationRows = 257; },
        row => { row.diagnostics.auditRootAdmissionsAtCallbacksComplete = 1; },
        row => { row.audit.entriesByRoot[0]--; },
        row => { row.measurementVersion = 1; },
    ]) {
        const row = valid(); change(row);
        assert.throws(() => summarizeNativeRootAuditV2([row]), /proof is incomplete/);
    }
});
