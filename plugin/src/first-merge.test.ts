import { strict as assert } from "node:assert";
import { blake3 } from "@noble/hashes/blake3";
import { TFile } from "obsidian";
import { assertFinished, fixture, hashFor, pathAt, rows } from "./engine-root-test-fixture";
import { ObsetyncSyncBase } from "./sync-base";
import { ObsetyncJournal, JOURNAL_STORE_PATH } from "./journal";
import { ObsetyncSyncEngine } from "./sync";
import { RootIntentStore } from "./root-intent";
import { reserveTransientScope } from "./transient-memory";

// Synthetic filesystem and server. This exercises the real engine and durable
// journal; it does not claim that the fixture models the server merge algorithm.
const B = 66, C = 67, D = 68, path = "first.md";
type Fault = "resumed-conflict" | "stale-base" | "none" | "copy-error" | "copy-collision" | "before-process" | "after-process" | "edit" | "stale-local" | "stale-root" |
    "equal" | "duplicate" | "stale-review" | "other-dirty" | "rename-link" | "dirty-event" | "bad-hash" | "large-body" | "large-delta" | "editor" | "echo" |
    "ack-before" | "ack-wal" | "ack-head" | "copy-journal" | "legacy";

async function scenario(fault: Fault): Promise<void> {
    const f = await fixture(0);
    try {
        f.base.setTreeBaseRoot(null);
        if (fault === "resumed-conflict" || fault === "stale-base") {
            f.base.setEntry(path, hashFor(1), 1, 1);
            f.base.setVerifiedBaseRequired(true);
        }
        await f.base.save();
        let { engine } = await f.create(`first-${fault}`, { autoSync: false });
        engine.wasm.wasm_hash = (bytes: Uint8Array) => Buffer.from(blake3(bytes)).toString("hex");
        const remote = fault === "equal" ? B : C;
        const originalId = await f.event(engine, path, B);
        f.server.entries.set(path, { hash: hashFor(remote), mtime: remote, size: fault === "large-delta" ? 16385 : 1 });
        let root = await engine.api.getRoot();
        let rootHash = engine.wasm.wasm_root_hash_from_bytes(root);
        f.server.root = rootHash;
        let processCalled = false;
        Object.assign(engine.api, {
            supportsPagedDiff: async () => true,
            getRootAt: async (_vault: string, hash: string) => {
                assert.equal(hash, rootHash);
                return root;
            },
            getDiffPage: async (_vault: string, fromRoot: string) => ({
                fromRoot, toRoot: rootHash, nextCursor: null, wireBytes: 128,
                deltas: [{ action: "added", path, hash: hashFor(remote), size: fault === "large-delta" ? 16385 : 1, mtime_ms: remote }],
            }),
            getContent: async (hash: string) => { assert.equal(hash, hashFor(remote)); return Uint8Array.of(remote); },
            getObjectsOwned: async (_kind: unknown, hashes: string[]) => {
                assert.deepEqual(hashes, [hashFor(remote)]);
                const memory = await reserveTransientScope({ ownerBytes: 64, workBytes: 512 * 1024 });
                const bytes = fault === "bad-hash" ? Uint8Array.of(D) : fault === "large-body" ? new Uint8Array(16385) : Uint8Array.of(remote);
                return { objects: new Map([[hashFor(remote), bytes]]), memory, release: () => memory.close() };
            },
        });
        Object.assign(engine.io, {
            exists: async (p: string) => f.source.has(p),
            readFileIdentityVerified: (p: string) => engine.io.readFile(p),
            copyFileExclusive: async (from: string, to: string, guard?: () => Promise<void>) => {
                await guard?.();
                if (fault === "copy-error") throw new Error("synthetic copy failure");
                if (fault === "copy-collision") f.source.set(to, D);
                if (f.source.has(to)) throw new Error("already exists");
                const value = f.source.get(from);
                assert.notEqual(value, undefined);
                f.source.set(to, value!);
            },
            createFileExclusive: async (p: string, data: Uint8Array, _perf?: unknown, guard?: () => Promise<void>) => {
                await guard?.();
                if (f.source.has(p)) throw new Error("already exists");
                f.source.set(p, data[0]);
            },
            processText: async (p: string, update: (text: string) => string) => {
                processCalled = true;
                if (fault === "before-process") throw new Error("synthetic crash before process");
                if (fault === "edit") f.source.set(p, D);
                if (fault === "dirty-event") await f.event(engine, p, D);
                const value = f.source.get(p);
                assert.notEqual(value, undefined);
                const next = update(String.fromCharCode(value!));
                assert.equal(next.length, 1);
                f.source.set(p, next.charCodeAt(0));
                if (fault === "echo") {
                    const listener = engine.eventRefs.find((ref: any) => ref.event === "modify");
                    assert(listener);
                    await listener.callback(Object.assign(new TFile(), { path: p, stat: { size: 1, mtime: remote } }));
                }
                if (fault === "after-process") throw new Error("synthetic crash after process");
            },
        });
        (globalThis as any).__obsetyncTestNotice = () => {};
        await engine.forceSync();
        await engine.forceSync();
        if (fault === "large-delta") {
            assert.equal(engine.hasFirstSyncConflict(), false);
            assert.equal((await f.cold()).journal.unsyncedCount(), 1);
            assert.equal(f.server.requests.length, 0);
            return;
        }
        assert.equal(engine.hasFirstSyncConflict(), true);
        assert.equal(f.source.get(path), B);
        assert.equal((await f.cold()).journal.unsyncedCount(), 1);
        assert.equal(f.server.requests.length, 0);
        if (fault === "legacy") {
            const review = await engine.reviewFirstSyncConflict();
            const runtime = engine.rootRuntime;
            engine.rootRuntime = null;
            try {
                assert.equal(engine.hasFirstSyncConflict(), false);
                await assert.rejects(engine.reviewFirstSyncConflict());
                await assert.rejects(engine.confirmFirstSyncConflict(review));
                assert.equal(f.source.get(path), B);
                assert.equal((await f.cold()).journal.unsyncedCount(), 1);
                assert.equal(f.server.requests.length, 0);
            } finally { engine.rootRuntime = runtime; }
            return;
        }
        if (fault === "bad-hash" || fault === "large-body") {
            await assert.rejects(engine.reviewFirstSyncConflict(), /verified/i);
            assert.equal((await f.cold()).journal.unsyncedCount(), 1);
            assert.equal(f.source.get(path), B);
            return;
        }
        let review = await engine.reviewFirstSyncConflict();
        assert(review);
        assert.equal(review.path, path);
        assert.equal(review.localText, "B");
        assert.equal(review.remoteText, String.fromCharCode(remote));
        if (fault === "equal") {
            assert.equal(review.copyPath, null);
            await engine.confirmFirstSyncConflict(review);
            assert.equal(processCalled, false);
            assert.deepEqual([...f.source.keys()], [path]);
            await engine.forceSync();
            assert.equal((await f.cold()).journal.unsyncedCount(), 0);
            assert.equal(f.base.treeBaseRoot, f.server.root);
            return;
        }
        assert.equal(typeof review.copyPath, "string");
        assert.notEqual(review.copyPath, path);
        assert.equal(f.source.has(review.copyPath), false, "review must be read-only");
        assert.equal((await f.cold()).journal.unsyncedCount(), 1, "review must not acknowledge B");
        if (fault === "stale-review") {
            const old = review;
            review = await engine.reviewFirstSyncConflict();
            await assert.rejects(engine.confirmFirstSyncConflict(old));
            assert.equal(f.source.get(path), B);
            assert.equal((await f.cold()).journal.unsyncedCount(), 1);
        }
        if (fault === "other-dirty") await f.event(engine, "other-local.md", D);
        if (fault === "rename-link") engine.deferredChanges.registerLegacyRename(path, "linked.md", 1).confirm(2);
        if (fault === "editor") Object.assign(f.app.workspace, {
            on: () => ({}),
            getLeavesOfType: () => [{ view: { file: { path, stat: { size: 1 } }, editor: { lineCount: () => 1, getLine: () => "unsaved" } } }],
        });
        if (["ack-before", "ack-wal", "ack-head", "copy-journal"].includes(fault)) {
            let armed = false, injected = false;
            f.control.boundary = event => {
                const frame = rows({ ...event, phase: "before" }, JOURNAL_STORE_PATH);
                if (event.method === "write" && event.phase === "before" && frame.some(row =>
                    fault === "copy-journal" ? row.op === "append" && row.entry.path === review.copyPath : row.op === "ack")) {
                    armed = true;
                    if (fault === "ack-before" || fault === "copy-journal") { injected = true; throw new Error("injected journal failure"); }
                }
                if (armed && !injected && ((fault === "ack-wal" && event.method === "write" && event.phase === "after" && frame.some(row => row.op === "ack")) ||
                    (fault === "ack-head" && event.method === "rename" && event.phase === "after" && event.to === `${JOURNAL_STORE_PATH}/head.json`))) {
                    injected = true; throw new Error("injected ambiguous journal failure");
                }
            };
            await assert.rejects(engine.confirmFirstSyncConflict(review));
            assert(injected, `${fault}: injection was not reached`);
            assert.equal(f.source.get(path), fault === "copy-journal" ? B : C);
            assert.equal(f.source.get(review.copyPath), B);
            const cold = await f.cold();
            assert(cold.journal.unsynced().some(row => row.path === path) ||
                cold.journal.unsynced().some(row => row.path === review.copyPath), "a durable owner must remain");
            if (fault === "ack-before" || fault === "ack-wal")
                assert(cold.journal.unsynced().some(row => row.id === originalId), "unpublished ACK must not retire original");
            if (fault === "ack-head")
                assert(!cold.journal.unsynced().some(row => row.id === originalId), "published ACK must retire original on cold read");
            await assert.rejects(engine.confirmFirstSyncConflict(review), "a consumed review cannot be reused");
            assert.equal(engine.hasFirstSyncConflict(), false, "review must be fenced until journal reload");
            // A still-unavailable journal must not turn a failed recovery into success.
            f.control.boundary = event => {
                if (event.path.startsWith(JOURNAL_STORE_PATH) && event.method === "read") throw new Error("journal unavailable");
            };
            try { await engine.forceSync(); } catch { /* recovery may reject */ }
            assert.equal(engine.hasConfirmedMatch(), false);
            assert.equal(f.server.requests.length, 0);
            f.control.boundary = undefined;
            await engine.forceSync();
            if (engine.hasFirstSyncConflict()) {
                const retry = await engine.reviewFirstSyncConflict();
                assert.equal(retry.localText, fault === "copy-journal" ? "B" : "C");
                await engine.confirmFirstSyncConflict(retry);
                await engine.forceSync();
            }
            assert.equal(f.source.get(path), C);
            assert.equal(f.source.get(review.copyPath), B);
            assert.equal(f.server.entries.get(path)?.hash, hashFor(C));
            assert([...f.server.entries.values()].some(entry => entry.hash === hashFor(B)), "B must be published");
            assert.equal((await f.cold()).journal.unsyncedCount(), 0);
            assert.equal(f.base.treeBaseRoot, f.server.root);
            return;
        }
        if (fault === "stale-base") {
            f.base.setEntry(path, hashFor(1), 1, 1);
            await assert.rejects(engine.confirmFirstSyncConflict(review), /changed/);
            assert.equal(f.source.get(path), B);
            assert.equal(f.source.has(review.copyPath), false);
            assert.equal((await f.cold()).journal.unsyncedCount(), 1);
            return;
        }
        if (fault === "stale-local") f.source.set(path, D);
        if (fault === "stale-root") {
            f.server.entries.set("other.md", { hash: hashFor(D), mtime: D, size: 1 });
            root = await engine.api.getRoot();
            rootHash = engine.wasm.wasm_root_hash_from_bytes(root);
            f.server.root = rootHash;
        }
        if (["none", "resumed-conflict", "duplicate", "stale-review", "other-dirty", "echo"].includes(fault)) {
            await engine.confirmFirstSyncConflict(review);
            if (fault === "duplicate") await assert.rejects(engine.confirmFirstSyncConflict(review));
            if (fault === "other-dirty") assert((await f.cold()).journal.unsynced().some(row => row.path === "other-local.md"));
            await engine.forceSync();
            assert.equal(f.source.get(path), C);
            assert.equal(f.source.get(review.copyPath), B);
            assert.equal(f.server.entries.get(path)?.hash, hashFor(C));
            assert.equal(f.server.entries.get(review.copyPath)?.hash, hashFor(B));
            if (fault === "other-dirty") assert.equal(f.server.entries.get("other-local.md")?.hash, hashFor(D));
            const cold = await f.cold();
            assert.equal(cold.journal.unsyncedCount(), 0);
            assert.equal(cold.base.treeBaseRoot, f.server.root);
            assert(f.server.requests.length > 0);
            assert.equal(f.server.requests[0].parent_root, rootHash, "publish must use the verified server parent");
        } else {
            try { await engine.confirmFirstSyncConflict(review); } catch { /* refusal or interrupted operation */ }
            const cold = await f.cold();
            const current = f.source.get(path), copy = f.source.get(review.copyPath);
            assert(cold.journal.unsyncedCount() > 0, `${fault}: pending work must survive restart`);
            if (fault === "dirty-event") {
                assert(cold.journal.unsynced().some(row => row.path === path && row.id > originalId), "new edit must remain journal-owned");
            } else assert(cold.journal.unsynced().some(row => row.id === originalId), `${fault}: original journal entry must remain`);
            if (fault !== "stale-local") assert(current === B || copy === B, `${fault}: B must survive`);
            assert.equal(f.server.entries.get(path)?.hash, hashFor(C), `${fault}: C must survive`);
            assert.equal(f.server.requests.length, 0, `${fault}: no unconfirmed publication`);
            if (fault === "copy-collision") assert.equal(copy, D, "occupied copy must not be overwritten");
            if (fault === "stale-local" || fault === "edit" || fault === "dirty-event") assert.equal(current, D, "newer local edit must survive");
            if (fault === "stale-root" || fault === "stale-local" || fault === "copy-error" || fault === "copy-collision" || fault === "rename-link" || fault === "editor") {
                assert.equal(processCalled, false, `${fault}: stale or failed copy must not replace original`);
            }
            if (fault === "before-process") { assert.equal(current, B); assert.equal(copy, B); }
            if (fault === "after-process") { assert.equal(current, C); assert.equal(copy, B); }
            if (fault === "after-process") {
                // New stores, new engine and independent snapshot of the durable
                // adapter: no in-memory pending queue is transferred.
                const disk = f.storage.clone();
                const app = { vault: { ...f.app.vault, adapter: disk }, workspace: f.app.workspace } as any;
                const base = new ObsetyncSyncBase(app), journal = new ObsetyncJournal(app);
                await base.load(); await journal.load();
                const previous = engine;
                await previous.stopAndDrain();
                const seed = await f.create("restart-tree", { active: false, autoSync: false });
                const api = { ...previous.api, async commitRootOutcome(_vault: string, request: any) {
                    const intent = new RootIntentStore(disk.clone(), "1".padStart(64, "0"),
                        (bytes: Uint8Array) => Buffer.from(blake3(bytes)).toString("hex"));
                    await intent.load();
                    assert.deepEqual(intent.pending()?.intent.request, request, "restart publication needs a durable intent");
                    await intent.closeAndDrain();
                    assert.equal(request.sequence, f.server.floor + 1);
                    f.server.requests.push(structuredClone(request));
                    const bytes = new Uint8Array(Buffer.from(request.root, "base64"));
                    f.server.entries = new Map(JSON.parse(new TextDecoder().decode(bytes)).entries);
                    f.server.root = previous.wasm.wasm_root_hash_from_bytes(bytes);
                    f.server.floor = request.sequence;
                    f.server.receipt = { protocol_version: 1, server_incarnation: "2".padStart(64, "0"), status: "accepted",
                        sequence: request.sequence, mutation_id: request.mutation_id, request_hash: request.request_hash,
                        result: { accepted: true, root_hash: f.server.root } };
                    return structuredClone(f.server.receipt);
                } };
                engine = new ObsetyncSyncEngine(app, api, previous.io, base, journal, previous.wasm, seed.tree as any,
                    "vault", 30000, "oldest", () => {}, base.treeBaseRoot, false, "restart", false, false, [],
                    previous.checkpoint, false, null, undefined, undefined, previous.rootIdentity) as any;
                try {
                    await engine.prepareLocal();
                    Object.assign(engine, { startupReplayInProgress: false, startupCompleted: true, state: "idle" });
                    await engine.forceSync();
                    assert.equal(engine.hasFirstSyncConflict(), true, "cold engine rediscovers the original guarded path");
                    const retry = await engine.reviewFirstSyncConflict();
                    assert.equal(retry.localText, "C"); assert.equal(retry.remoteText, "C");
                    assert.equal(retry.copyPath, null, "already copied B must not be copied again");
                    await engine.confirmFirstSyncConflict(retry);
                    await engine.forceSync();
                    assert.equal(f.source.get(path), C);
                    assert.equal(f.source.get(review.copyPath), B);
                    assert.equal(f.server.entries.get(path)?.hash, hashFor(C));
                    assert.equal(f.server.entries.get(review.copyPath)?.hash, hashFor(B));
                    const reopened = new ObsetyncJournal(app); await reopened.load();
                    assert.equal(reopened.unsyncedCount(), 0);
                    assert.equal(base.treeBaseRoot, f.server.root);
                } finally { await engine.stopAndDrain(); }
            }
        }
    } finally { await f.close(); }
}

const replayCases = ["none", "changed", "missing", "race", "linked", "extra", "stale-time", "volatile",
    "epoch", "stop", "scope", "no-count", "base", "remote", "offline", "late-event", "late-editor", "late-link", "late-wal"] as const;

async function resumedEdit(fault: typeof replayCases[number]): Promise<void> {
    const f = await fixture(1);
    try {
        const path = pathAt(0);
        f.base.setTreeBaseRoot(null);
        f.base.setVerifiedBaseRequired(true);
        await f.base.save();
        const { engine } = await f.create("resumed-edit");
        engine.wasm.wasm_hash = (bytes: Uint8Array) => Buffer.from(blake3(bytes)).toString("hex");
        if (fault !== "no-count") engine.wasm.wasm_root_count_from_bytes = () => 1;
        const id = await f.event(engine, path, B);
        let remote = fault === "changed" ? C : 1;
        f.server.entries.set(path, { hash: hashFor(remote), mtime: remote, size: 1 });
        let bytes = await engine.api.getRoot();
        const target = f.server.root = engine.wasm.wasm_root_hash_from_bytes(bytes);
        Object.assign(engine.api, {
            supportsPagedDiff: async () => true,
            getRootAt: async () => bytes,
            getDiffPage: async (_vault: string, fromRoot: string) => ({
                fromRoot, toRoot: f.server.root, nextCursor: null, wireBytes: 128,
                deltas: [{ action: "added", path, hash: hashFor(remote), size: 1, mtime_ms: fault === "stale-time" ? 9 : remote }],
            }),
        });
        if (fault === "missing") f.source.delete(path);
        if (fault === "linked") engine.deferredChanges.registerLegacyRename(path, "linked.md", 1).confirm(2);
        if (fault === "extra") f.base.setEntry("local.md", hashFor(D), D, 1);
        if (fault === "volatile") engine.pendingChanges.add({ path, action: "modified", mtime: B, size: 1 });
        let headChecks = 0;
        let editorChange: ((editor: null, info: {file: {path: string}}) => void) | undefined;
        if (fault === "late-editor") Object.assign(f.app.workspace, {
            on: (_: string, fn: typeof editorChange) => { editorChange = fn; return {}; },
            getLeavesOfType: () => [],
        });
        const getRoot = engine.api.getRoot;
        engine.api.getRoot = async () => {
            headChecks++;
            if (fault === "offline") throw new Error("offline checking the current head");
            if (fault === "late-event") await f.event(engine, path, B);
            if (fault === "late-wal") await f.journal.append({ action: "modified", path, synced: false, ts: D });
            if (fault === "late-editor") editorChange!(null, { file: { path } });
            if (fault === "late-link") engine.deferredChanges.registerLegacyRename(path, "linked.md", 1).confirm(2);
            return getRoot();
        };
        const duringRead = ["race", "epoch", "stop", "scope", "base", "remote"].includes(fault);
        let injected = false;
        if (duringRead) f.control.beforeRead = async () => {
            f.control.beforeRead = undefined;
            injected = true;
            if (fault === "race") await f.event(engine, path, B);
            if (fault === "remote") {
                f.server.entries.set(path, { hash: hashFor(D), mtime: D, size: 1 });
                f.server.root = engine.wasm.wasm_root_hash_from_bytes(await getRoot());
            }
            if (fault === "epoch") Object.defineProperty(f.journal, "validatedEpoch", { configurable: true, value: "different" });
            if (fault === "scope") f.control.assertApiScope = () => { throw new Error("scope changed"); };
            if (fault === "stop") void engine.stopAndDrain();
            if (fault === "base") f.base.setEntry(path, hashFor(1), 1, 1);
        };
        await engine.pullRemote(false);
        if (fault === "scope") f.control.assertApiScope = undefined;
        if (fault === "epoch") Reflect.deleteProperty(f.journal, "validatedEpoch");
        if (fault === "stop") await engine.stopAndDrain();
        assert.equal(injected, duringRead, fault);
        const cold = await f.cold();
        assert.equal(cold.journal.unsyncedCount(), 1);
        assert.equal(f.server.requests.length, 0);
        assert.equal(f.source.get(path), fault === "missing" ? undefined : B);
        if (["race", "late-event", "late-wal"].includes(fault)) assert.notEqual(cold.journal.unsynced()[0].id, id);
        if (fault === "remote" || fault === "offline" || fault.startsWith("late-")) assert.equal(headChecks, 1, fault);
        if (fault !== "none") {
            assert.equal(cold.base.treeBaseRoot, null, fault);
            assert.equal(cold.base.verifiedBaseRequired, true, fault);
            if (fault === "remote") {
                remote = D;
                bytes = await getRoot();
                await engine.forceSync();
                assert(engine.hasFirstSyncConflict());
                assert.equal(f.server.requests.length, 0);
                assert.equal(f.source.get(path), B);
            }
            return;
        }
        assert.equal(cold.base.treeBaseRoot, target);
        assert.equal(cold.base.verifiedBaseRequired, false);
        assert.equal(cold.base.getHash(path), hashFor(1));
        assert.equal(engine.health.snapshot().held, 0);
        assert.equal(engine.hasConfirmedMatch(), false);
        await engine.pushPending();
        assert.equal(f.server.requests.length, 1);
        assert.equal(f.server.requests[0].parent_root, target);
        assert.equal(f.server.entries.get(path)?.hash, hashFor(B));
        await assertFinished(f, engine);
    } finally { await f.close(); }
}

async function resumedBacklog(): Promise<void> {
    const count = 257;
    const f = await fixture(count);
    try {
        f.base.setTreeBaseRoot(null);
        f.base.setVerifiedBaseRequired(true);
        await f.base.save();
        const { engine } = await f.create("resumed-backlog");
        const bytes = await engine.api.getRoot();
        const paths = Array.from(f.server.entries.keys());
        for (let i = 0; i < count; i += 32) await f.queue(engine, paths.slice(i, i + 32), B);
        engine.wasm.wasm_root_count_from_bytes = () => count;
        engine.wasm.wasm_hash = (bytes: Uint8Array) => Buffer.from(blake3(bytes)).toString("hex");
        Object.assign(engine.api, {
            supportsPagedDiff: async () => true,
            getRootAt: async () => bytes,
            getDiffPage: async (_vault: string, fromRoot: string) => ({
                fromRoot, toRoot: f.server.root, nextCursor: null, wireBytes: count * 128,
                deltas: paths.map(path => ({ action: "added", path, hash: hashFor(1), size: 1, mtime_ms: 1 })),
            }),
        });
        await engine.pullRemote(false);
        const cold = await f.cold();
        assert.equal(cold.base.treeBaseRoot, f.server.root);
        assert.equal(cold.journal.unsyncedCount(), count);
        assert.equal(f.server.requests.length, 0);
        assert.equal(engine.hasFirstSyncConflict(), false);
        assert.equal(engine.hasConfirmedMatch(), false);
    } finally { await f.close(); }
}

async function run(): Promise<void> {
    await resumedBacklog();
    for (const fault of replayCases) await resumedEdit(fault);
    for (const fault of ["resumed-conflict", "stale-base", "ack-before", "ack-wal", "ack-head", "copy-journal", "legacy", "none", "copy-error", "copy-collision", "before-process", "after-process", "edit", "stale-local", "stale-root", "equal", "duplicate", "stale-review", "other-dirty", "rename-link", "dirty-event", "bad-hash", "large-body", "large-delta", "editor", "echo"] as const) {
        await scenario(fault);
    }
}
const unfinished = () => assert.fail("first-merge test stalled");
process.once("beforeExit", unfinished);
void run().finally(() => process.off("beforeExit", unfinished))
    .then(() => console.log("first-merge.test: passed"))
    .catch(error => { console.error(error); process.exitCode = 1; });
