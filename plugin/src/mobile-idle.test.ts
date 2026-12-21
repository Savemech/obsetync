import { strict as assert } from "node:assert";
import { fixture, hashFor, pathAt } from "./engine-root-test-fixture";
import { ResourceVisibilityGate } from "./resource-governor";

async function poll(runtime: "mobile" | "desktop", version: 1 | 2): Promise<void> {
    const f = await fixture(1);
    const visibilityGate = new ResourceVisibilityGate(runtime, true);
    let writes = 0, roots = 0, pages = 0, checkpoints = 0, history = 0;
    Object.assign(f.app, { loadLocalStorage() {}, saveLocalStorage() { history++; } });
    const { engine } = await f.create("idle", { visibilityGate });
    try {
        f.control.boundary = event => { if (event.method === "write" && event.phase === "before") writes++; };
        f.control.checkpoint = () => { checkpoints++; };
        f.control.cache = () => { writes++; };
        // This fixture checks the controller for both versions. Native codecs
        // and root hashing are covered separately by the WASM suite.
        engine.tree.tree_version = () => version;
        engine.wasm.wasm_root_version_from_bytes = () => version;
        const root = f.server.root;
        const empty = { fromRoot: root, toRoot: root, nextCursor: null, deltas: [], wireBytes: 74 };
        let respond: () => Promise<unknown> = async () => empty;
        Object.assign(engine.api, {
            supportsPagedDiff: async () => true,
            getRootAt: async () => { roots++; return engine.api.getRoot(); },
            getDiffPage: async () => { pages++; return respond(); },
        });
        await engine.pullRemote();
        assert.equal(engine.hasConfirmedMatch(), true);
        assert.equal(engine.getLastHeadCheck(), 0, "a first agreement needs independent root verification");
        assert.deepEqual([pages, roots, checkpoints], [1, 1, 1]);
        assert(writes > 0 && history > 0);
        const first = [engine.getLastSyncTimestamp(), f.base.lastSyncTimestamp];
        const saved = [writes, history];
        if (runtime === "desktop") {
            await engine.pullRemote();
            assert.deepEqual([pages, roots, checkpoints], [2, 2, 2]);
            assert(writes > saved[0] && history > saved[1]);
            return;
        }
        const announced: boolean[] = [];
        engine.onStatusUpdate = (text: string) => {
            if (text === "sync ✓") announced.push(engine.mobilePullOwed === null);
        };
        engine.requestMobilePull();
        await engine.lifecycleResume;
        assert.deepEqual(announced, [true], "a clean poll must settle its request before announcing success");
        engine.onStatusUpdate = () => {};
        assert.deepEqual([pages, roots, checkpoints], [2, 1, 1]);
        assert.deepEqual([writes, history], saved);
        assert.deepEqual([engine.getLastSyncTimestamp(), f.base.lastSyncTimestamp], first);
        assert(engine.getLastHeadCheck() >= first[0]);
        assert(engine.hasConfirmedMatch());
        await engine.forceSync();
        assert.equal(roots, 2, "manual sync needs the full root");
        assert.equal(f.server.checks, 1, "manual sync still reconciles content");
        assert.equal(engine.getLastHeadCheck(), 0);

        // A failed cache write forces a normal pull on the next tick.
        f.control.cache = () => { throw new Error("synthetic cache failure"); };
        await engine.pullRemote(false);
        f.control.cache = undefined;
        await engine.pullRemote();
        assert.equal(roots, 4);
        assert.equal(engine.getLastHeadCheck(), 0);

        // Pagination and authentication failures cannot produce a fast success.
        const cursor = Uint8Array.of(1);
        let continued = false;
        respond = async () => {
            if (continued) return empty;
            continued = true;
            return { ...empty, nextCursor: cursor };
        };
        const before = pages;
        await engine.pullRemote();
        assert.equal(pages, before + 2, "first page fetched twice");
        assert.equal(engine.getLastHeadCheck(), 0);
        assert.equal(engine.getState(), "idle");
        respond = async () => { throw new Error("synthetic authentication failure"); };
        await engine.pullRemote();
        assert(!engine.hasConfirmedMatch());
        assert.equal(engine.getState(), "error");
        respond = async () => empty;
        await engine.pullRemote();
        assert.equal(engine.getLastHeadCheck(), 0, "error recovery needs a full pull");
        assert(engine.hasConfirmedMatch());

        // Test a change to the committed generation with an identical hash.
        respond = async () => { engine.tree.bump_committed_revision_for_test(); return empty; };
        await engine.pullRemote();
        assert(!engine.hasConfirmedMatch());
        respond = async () => empty;
        await engine.pullRemote();
        assert(engine.hasConfirmedMatch());

        // A write racing the probe may leave the root unchanged. The edit
        // still needs durable publication and cannot be marked in sync.
        const old = engine.getLastSyncTimestamp();
        respond = async () => { await f.queue(engine, [pathAt(0)], 2); return empty; };
        await engine.pullRemote();
        assert.equal(engine.getLastHeadCheck(), 0);
        assert.equal(engine.getLastSyncTimestamp(), old);
        assert(!engine.hasConfirmedMatch());
        assert.equal((await f.cold()).journal.unsyncedCount(), 1);
        respond = async () => empty;
        const prior = roots;
        await engine.pullRemote();
        assert.equal(roots, prior + 1);
        assert.equal(engine.getLastHeadCheck(), 0);
        assert.equal(f.journal.unsyncedCount(), 1);
    } finally { visibilityGate.dispose(); await f.close(); }
}

async function change(): Promise<void> {
    const f = await fixture(1);
    const visibilityGate = new ResourceVisibilityGate("mobile", true);
    const { engine } = await f.create("update", { visibilityGate });
    try {
        const path = pathAt(0);
        let changed = false, pages = 0, checkpoint = false;
        Object.assign(engine.api, {
            supportsPagedDiff: async () => true,
            getRootAt: async () => engine.api.getRoot(),
            getDiffPage: async (_vault: string, fromRoot: string) => {
                pages++;
                return { fromRoot, toRoot: engine.wasm.wasm_root_hash_from_bytes(await engine.api.getRoot()),
                    nextCursor: null, wireBytes: 128,
                    deltas: changed ? [{ action: "modified", path, hash: hashFor(3), size: 1, mtime_ms: 3 }] : [] };
            },
            getContent: async () => Uint8Array.of(3),
        });
        engine.io.exists = async (p: string) => f.source.has(p);
        engine.io.processText = async (p: string, update: (value: string) => string) => {
            assert(checkpoint, "file mutation preceded crash checkpoint");
            f.source.set(p, update(String.fromCharCode(f.source.get(p)!)).charCodeAt(0));
        };
        engine.wasm.wasm_hash = (data: Uint8Array) => hashFor(data[0]);
        await engine.pullRemote();
        assert(engine.hasConfirmedMatch());
        f.control.checkpoint = phase => { if (phase === "pull") checkpoint = true; };
        f.server.entries.set(path, { hash: hashFor(3), mtime: 3, size: 1 });
        changed = true;
        const read = engine.api.getContent;
        engine.api.getContent = async () => { throw new Error("temporarily unavailable"); };
        engine.requestMobilePull();
        await engine.lifecycleResume;
        assert.equal(pages, 2);
        assert(engine.mobilePullOwed && engine.mobileWorkSuspended, "an incomplete transfer must retain the notification");
        assert(!engine.hasConfirmedMatch());
        engine.api.getContent = read;
        engine.requestMobilePull();
        await engine.lifecycleResume;
        assert.equal(engine.mobilePullOwed, null);
        assert.equal(pages, 3);
        assert.equal(f.source.get(path), 3);
        assert.equal((await f.cold()).base.getHash(path), hashFor(3));
        assert(engine.hasConfirmedMatch());
        assert.equal(engine.getLastHeadCheck(), 0);
    } finally { visibilityGate.dispose(); await f.close(); }
}

void poll("mobile", 1).then(() => poll("mobile", 2)).then(() => poll("desktop", 1))
    .then(change).catch(error => { console.error(error); process.exitCode = 1; });
