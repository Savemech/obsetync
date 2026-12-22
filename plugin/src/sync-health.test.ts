import { strict as assert } from "node:assert";
import { fixture, hashFor, pathAt } from "./engine-root-test-fixture";
import { SyncHealth, syncOverview } from "./sync-health";
import { SyncStatusPresenter } from "./sync-status";
import { RootTreeRepairError } from "./root-tree-repair";
import { CandidateMutationOutputAdmissionDeniedError } from "./candidate-mutation-output-admission";

async function incoming() {
    const f = await fixture(1);
    const path = pathAt(0);
    const cache = new Map<string, unknown>();
    Object.assign(f.app, {
        loadLocalStorage: (key: string) => cache.get(key),
        saveLocalStorage: (key: string, value: unknown) => cache.set(key, structuredClone(value)),
    });
    try {
        const { engine } = await f.create("incoming");
        let text = "";
        engine.onStatusUpdate = (s: string) => { text = s; };
        const before = f.base.treeBaseRoot;
        const beforeTimestamp = f.base.lastSyncTimestamp;
        f.server.entries.set(path, { hash: hashFor(3), mtime: 3, size: 1 });
        const bytes = await engine.api.getRoot(), toRoot = engine.wasm.wasm_root_hash_from_bytes(bytes);
        let reads = 0;
        Object.assign(engine.api, {
            supportsPagedDiff: async () => true, getRootAt: async () => bytes,
            getDiffPage: async (_vault: string, fromRoot: string) => ({
                fromRoot, toRoot, nextCursor: null, wireBytes: 128,
                deltas: [{ action: "modified", path, hash: hashFor(3), size: 1, mtime_ms: 3 }],
            }),
            getContent: async () => { reads++; throw new Error("offline"); },
        });
        engine.io.exists = async (p: string) => f.source.has(p);
        engine.io.processText = async (p: string, update: (value: string) => string) =>
            f.source.set(p, update(String.fromCharCode(f.source.get(p)!)).charCodeAt(0));
        engine.wasm.wasm_hash = (data: Uint8Array) => hashFor(data[0]);
        await engine.pullRemote();
        assert.equal(reads, 2);
        assert.equal(f.source.get(path), 1);
        assert.match(text, /1 not received/);
        const cold = await f.cold();
        assert.equal(cold.base.treeBaseRoot, before);
        assert.equal(cold.base.lastSyncTimestamp, beforeTimestamp);
        assert.equal(engine.getLastSyncTimestamp(), 0, "legacy progress must not become a confirmed match");
        const incoming = engine.getIncomingStatus();
        assert.equal(incoming.unfetched, 1);
        assert.match(syncOverview(engine).queue, /1 not received/);
        assert.match(syncOverview(engine).detail, /free space.*connection/);
        assert.equal(syncOverview(engine).confirmed, false);
        assert.equal(new SyncStatusPresenter().render("sync ✓", [], {
            busy: false, pendingChanges: 0, deferredChanges: 0, error: false,
            rootPending: false, rootRecovering: false, rootRecoveryRequired: false, incoming,
        }), text);
        incoming.unfetched = 0;
        assert.equal(engine.getIncomingStatus().unfetched, 1);
        const restart = await f.create("restart");
        assert.equal(restart.engine.getIncomingStatus().unfetched, 1);
        assert.equal(restart.engine.getLastSyncTimestamp(), 0);
        await restart.engine.stopAndDrain();
        assert(!JSON.stringify([...cache]).includes(path), "health metadata persisted a private path");
        engine.api.getContent = async () => new Uint8Array([3]);
        await engine.pullRemote();
        assert.equal(engine.getIncomingStatus().unfetched, 0);
        assert.equal(f.base.treeBaseRoot, toRoot);
        assert.equal(f.source.get(path), 3);
        assert.equal(text, "sync ✓");
        const confirmed = engine.getLastSyncTimestamp();
        assert(confirmed > beforeTimestamp);
        assert.equal(syncOverview(engine).confirmed, true);
        engine.lastRepairSummary = { incomplete: true, result: null };
        assert.equal(syncOverview(engine).title, "Content repair incomplete");
        engine.syncing = true;
        assert.equal(syncOverview(engine).mode, "working", "an old repair result masked its retry");
        engine.getLocalCheck = () => ({ generation: 1, total: 10, remaining: 5, changed: 0, failed: 0, failedPaths: [] });
        assert.equal(syncOverview(engine).mode, "working", "a pending local check hid a repair retry");
        delete engine.getLocalCheck;
        engine.syncing = false;
        engine.lastRepairSummary = null;
        engine.state = "pushing";
        engine.getPendingChangeCount = () => 218;
        assert.match(syncOverview(engine).queue, /At least 218 queued locally/);
        assert(!syncOverview(engine).confirmed);
        delete engine.getPendingChangeCount;
        engine.state = "idle";
        let restores = 0;
        engine.api.rollbackVault = async (vault: string, root: string, from: string) => {
            assert.deepEqual([vault, root, from], ["vault", before, toRoot]);
            assert.equal(engine.syncing, true);
            restores++;
            throw new Error("unconfirmed");
        };
        await assert.rejects(engine.rollbackTo(before, hashFor(9)), /reload history/);
        assert.equal(restores, 0);
        await assert.rejects(engine.rollbackTo(before, toRoot), /unconfirmed/);
        assert.equal(restores, 1);
        assert.equal(engine.syncing, false);
        assert.equal(syncOverview(engine).confirmed, false);
        await assert.rejects(engine.rollbackTo(before, toRoot), /reload history/);
        assert.equal(restores, 1);
        engine.observePublication(hashFor(7));
        assert.equal(syncOverview(engine).confirmed, false, "a merged publication requires a fresh pull");
        const again = await f.create("again");
        assert.equal(again.engine.getLastSyncTimestamp(), confirmed);
        assert.notEqual(again.engine.pendingIdleStatus(), "sync ✓", "old marker trusted as live agreement");
        await again.engine.stopAndDrain();
        const other = await f.create("changed-scope", { ignorePatterns: ["work/"] });
        assert.equal(other.engine.getLastSyncTimestamp(), 0);
        await other.engine.stopAndDrain();
        // A held local path may have no dirty hint (an open editor, for example).
        const settle = (local: number, excluded: number, unverified = 0) => engine.settlePullResult({
            newRootHash: toRoot, newRootBytes: bytes, applied: 0, treeParity: true, deltasHadMtime: true,
            deferredCount: local + unverified, localDeferredCount: local, unverifiedCount: unverified, remoteOmissionCount: excluded, downloaded: 0,
        });
        await settle(1, 0);
        assert.match(engine.pendingIdleStatus(), /1 held/);
        await settle(0, 0, 2);
        assert.match(engine.pendingIdleStatus(), /2 awaiting file verification/);
        assert.equal(engine.getIncomingStatus().unfetched, 0);
        await settle(0, 3);
        assert.match(engine.pendingIdleStatus(), /3 excluded/);
        assert.equal(engine.getLastSyncTimestamp(), confirmed);
    } finally { await f.close(); }
}

async function recoveryGuidance() {
    const f = await fixture(0);
    try {
        const { engine } = await f.create("recovery-guidance");
        engine.recordSyncFailure("root-recovery", new RootTreeRepairError("LIMIT", "private/file.md"));
        const input = syncOverview(engine);
        assert.match(input.title, /index exceeds/);
        assert.match(input.detail, /plugin update/);
        assert(!JSON.stringify(input).includes("private/file.md"));
        assert(!input.confirmed);
        engine.recordSyncFailure("pull", new RootTreeRepairError("LIMIT", "private/file.md"));
        const oversized = syncOverview(engine);
        assert.match(oversized.title, /Incoming changes exceed/);
        assert(!oversized.confirmed && !JSON.stringify(oversized).includes("private/file.md"));
        engine.recordSyncFailure("push", new CandidateMutationOutputAdmissionDeniedError(
            13333405, 96 * 1024 * 1024, 96 * 1024 * 1024 - 11463466));
        const memory = syncOverview(engine);
        assert.match(memory.title, /memory limit/);
        assert.match(memory.detail, /Retry/);
        assert(!memory.confirmed);
        engine.recordSyncFailure("pull", new Error("network"));
        assert.equal(engine.getLastError().limit, undefined);
        assert.doesNotMatch(syncOverview(engine).title, /memory limit/);
    } finally { await f.close(); }
}

async function reminders() {
    let saved: any;
    const app = {
        loadLocalStorage: () => saved,
        saveLocalStorage: (_: string, value: any) => { saved = structuredClone(value); },
    };
    const restore = async () => {
        const h = new SyncHealth(app as any);
        await h.restore(Promise.resolve("same scope"), false, []);
        return h;
    };
    const ok = { deferredCount: 0, localDeferredCount: 0, remoteOmissionCount: 0 } as any;
    const health = await restore();
    health.pulled({ ...ok, deferredCount: 2, unverifiedCount: 1 }, false);
    assert.deepEqual((await restore()).snapshot(), { unfetched: 1, unverified: 1, held: 0, excluded: 0, needsCheck: true });
    for (const id of [1, 2, 3, 3]) {
        health.pulled(ok, true);
        assert.equal(health.checkProgress(id), false);
    }
    health.pulled(ok, true);
    assert.equal(health.checkProgress(3), true);
    assert.equal(health.checkProgress(3), false, "repeated after every poll");
    const again = await restore();
    assert.match(again.warning!, /incomplete/);
    again.confirmed();
    assert(again.warning, "restart cleared a reminder without verification");
    again.pulled(ok, true);
    again.confirmed();
    assert.equal(again.warning, null);
    for (const count of [3, 2, 2]) {
        again.pulled({ ...ok, deferredCount: count }, false);
        assert.equal(again.checkProgress(null), false);
    }
    assert.equal(again.checkProgress(null), true);
    again.recoveryFailed();
    assert.match((await restore()).warning!, /recovery/);
    saved.confirmedAt = Date.now() - 38 * 86400_000;
    assert.equal((await restore()).lastConfirmedAt, saved.confirmedAt);
    saved.confirmedAt = Date.now() + 86400_000;
    assert.equal((await restore()).lastConfirmedAt, 0);
    saved.held = -1;
    assert.equal((await restore()).snapshot().unfetched, 0);
    app.saveLocalStorage = () => { throw new Error("storage full"); };
    const unavailable = await restore();
    unavailable.pulled(ok, true);
    unavailable.confirmed();
    assert(unavailable.lastConfirmedAt > 0);
}

void incoming().then(recoveryGuidance).then(reminders).then(() => console.log("sync-health.test: passed")).catch(error => {
    console.error(error);
    process.exitCode = 1;
});
