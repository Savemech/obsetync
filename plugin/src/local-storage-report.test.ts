import assert from "node:assert/strict";
import { formatLocalStorageReport, type LocalStorageReportInput } from "./local-storage-report";

const now = 1_800_000_000_000;
const cache = {
    ready: true, closed: false, records: 5, estimatedRetainedBytes: 1234,
    limits: { records: 128, retainedBytes: 8 * 1024 * 1024 },
};
const root = { loaded: true, pending: true, recovering: false, recoveryRequired: false };
const input: LocalStorageReportInput = {
    journalEntries: 3, oldestPendingAt: now - 7_200_000, queuedPaths: 2, trackedFiles: 38_000,
    root, prepared: cache, confirmations: { ...cache, records: 0, estimatedRetainedBytes: 0 },
};

const report = formatLocalStorageReport(input, now);
assert.match(report, /partial view/);
assert.match(report, /Disk use and free space are unknown/);
assert.match(report, /Pending journal records · 3 · first pending entry age 2 h/);
assert.match(report, /Queued paths · 2/);
assert.match(report, /sync base · 38000/);
assert.match(report, /Snapshot publication · pending/);
assert.match(report, /estimated metadata in memory/);
assert.match(report, /Prepared transfers · 5 of 128 records · 1,234 of 8,388,608 B/);
assert.match(report, /Server object hints · 0 of 128 records · 0 of 8,388,608 B/);
assert.match(report, /cannot confirm a backup/);
assert.match(report, /Conflict copies can contain unique edits/);

const missing = formatLocalStorageReport({}, now);
assert.equal(missing.match(/unavailable/g)?.length, 6);
assert.doesNotMatch(missing, /none pending|0 records|0 B|entry age/);
assert.match(formatLocalStorageReport({ journalEntries: 1, oldestPendingAt: now + 1 }, now), /age unavailable/);
assert.doesNotMatch(formatLocalStorageReport({ ...input, journalEntries: 0 }, now), /entry age/);
assert.match(formatLocalStorageReport({ root: { ...root, loaded: false, pending: false } }), /publication · unavailable/);
assert.match(formatLocalStorageReport({ root: { ...root, recoveryRequired: true } }), /publication · recovery needed/);
assert.match(formatLocalStorageReport({ legacyState: "interrupted" }), /version change needs recovery/);

for (const invalid of [{ ready: false }, { closed: true }, { records: -1 }, { records: 129 },
    { estimatedRetainedBytes: NaN }, { estimatedRetainedBytes: cache.limits.retainedBytes + 1 }]) {
    assert.match(formatLocalStorageReport({ prepared: { ...cache, ...invalid } }), /Prepared transfers · unavailable/);
}

const secret = "/private/fixture-note.md?token=SYNTHETIC";
let touched = false;
const hostile = {
    journalEntries: secret, legacyState: secret, queuedPaths: -1, trackedFiles: Number.MAX_SAFE_INTEGER,
    get root() { touched = true; throw Error(secret); },
    prepared: { ...cache, get records() { touched = true; throw Error(secret); } },
    confirmations: new Proxy({}, { getOwnPropertyDescriptor() { throw Error(secret); } }),
    path: secret, toString() { touched = true; throw Error(secret); },
};
assert.equal(formatLocalStorageReport(hostile as unknown as LocalStorageReportInput, now), missing);
assert.equal(touched, false);
console.log("local-storage-report.test: live counters, incomplete reports and privacy passed");
