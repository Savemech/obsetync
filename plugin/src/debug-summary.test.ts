import assert from "node:assert/strict";
import { formatDebugSummary, type DebugSummaryInput } from "./debug-summary";

const marker = "PRIVATE-DEVICE-/vault/secret.md-token=synthetic-secret@example.test";
const input: any = { version: marker, platform: marker, engineState: marker, enrolled: marker, autoSync: marker,
    pendingChanges: marker, deferredChanges: marker, treeFileCount: marker, baseFileCount: marker,
    treeVersion: marker, hasError: marker, requiresReview: marker, pushBlocked: marker, rootsMatch: marker,
    serverUrl: marker, vaultId: marker, deviceName: marker, bearerToken: marker, log: marker, path: marker };
assert(!formatDebugSummary(input).includes(marker));
assert(!formatDebugSummary(input).includes("secret"));
const valid: DebugSummaryInput = { version: "1.13.1", platform: "mobile", engineState: "scanning",
    enrolled: true, autoSync: false, pendingChanges: 4, deferredChanges: 1, treeFileCount: 20,
    baseFileCount: 21, treeVersion: 2, hasError: true, requiresReview: false, pushBlocked: false, rootsMatch: true };
const summary = formatDebugSummary(valid);
assert.match(summary, /Plugin version: 1\.13\.1/);
assert.match(summary, /Platform: mobile/);
assert.match(summary, /Pending changes: 4/);
assert.match(summary, /Tree format: v2/);
assert.match(summary, /Error recorded: yes/);
assert(!formatDebugSummary({ ...valid, version: "1.2.3-PRIVATE" }).includes("PRIVATE"));
assert.match(formatDebugSummary({ ...valid, pendingChanges: -1 }), /Pending changes: unavailable/);
assert.match(formatDebugSummary({ ...valid, deferredChanges: Number.MAX_SAFE_INTEGER }), /Deferred changes: unavailable/);
let invoked = false;
const hostile = Object.defineProperty({}, "engineState", { get() { invoked = true; throw Error(marker); } });
assert.doesNotThrow(() => formatDebugSummary(hostile));
assert.equal(invoked, false, "summary invoked a caller getter");
const hostileProxy = new Proxy({}, { getOwnPropertyDescriptor() { throw Error(marker); } });
assert.doesNotThrow(() => formatDebugSummary(hostileProxy));
console.log("debug-summary.test: allowlist, hostile values and accessors passed");
