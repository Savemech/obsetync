// Opt-in Node host shell. Real Rust server, production WASM, HTTP client,
// desktop IO, sync engine and on-disk stores. No editor or concurrent writer.
import { strict as assert } from "node:assert";
import { isAbsolute } from "node:path";
import { bundleClient, cleanupClientDirectories, connectDevice, loadWasm, temporaryDirectory } from "./lib/native-client.mjs";
import { startNativeRootServer } from "./lib/native-root-server.mjs";

const args = process.argv.slice(2);
let check = false, binaryPath, wasmDir;
while (args.length) {
    const option = args.shift();
    if (option === "--check" && !check) check = true;
    else if (option === "--binary" && !binaryPath && isAbsolute(args[0] ?? "")) binaryPath = args.shift();
    else if (option === "--wasm-dir" && !wasmDir && isAbsolute(args[0] ?? "")) wasmDir = args.shift();
    else assert.fail("usage: node scripts/test-native-first-merge.mjs [--check] [--binary /path] [--wasm-dir /path]");
}

const vaultId = "first-merge", path = "first.md", B = "B — local\n", C = "C — remote\n";
const bytes = text => new TextEncoder().encode(text);
let stage = "bundle";
async function run(client, variant) {
    stage = "load WASM";
    const wasm = await loadWasm(wasmDir, variant);
    stage = "start isolated loopback";
    let server = await startNativeRootServer({ binaryPath });
    globalThis.__nativeRootRequestUrl = server.requestUrl;
    const apis = [];
    const device = (name, saved) => connectDevice(client, server, apis, vaultId, "desktop", name, saved);
    async function publish(initial, parent) {
        stage = initial ? "publish C" : "queue B";
        const name = initial ? "publisher" : "merger";
        const { api, identity } = await device(name);
        const f = await client.createNativeRootFixtureHost(await temporaryDirectory());
        // Some adapters retain sub-millisecond precision. Exercise that path
        // deterministically, even on a filesystem with integral timestamps.
        if (initial) {
            const stat = f.adapter.stat;
            f.adapter.stat = async target => {
                const value = await stat(target);
                return value && target === path ? { ...value, mtime: value.mtime + 0.5 } : value;
            };
        }
        const nativeCopy = f.adapter.copy;
        f.adapter.copy = async (from, to) => {
            await nativeCopy(from, to);
            if (from === path) await f.callback("create", await f.hydrate(to));
        };
        // Emulate Obsidian's text update in this private, single-writer fixture.
        f.adapter.process = async (target, update) => {
            assert.equal(target, path);
            const text = update(await f.adapter.read(target));
            await f.adapter.write("process.tmp", text);
            await f.adapter.rename("process.tmp", target);
            await f.callback("modify", await f.hydrate(target));
            return text;
        };
        const base = new client.ObsetyncSyncBase(f.app), journal = new client.ObsetyncJournal(f.app);
        const tree = new wasm.WasmTree(vaultId, identity.deviceId);
        const commit = api.commitRootOutcome.bind(api);
        const accepted = [];
        api.commitRootOutcome = async (...args) => {
            assert.equal(args[1].parent_root, parent);
            assert.equal(base.treeBaseRoot ?? "", parent);
            const candidate = tree.candidate_root_hash_hex();
            const response = await commit(...args);
            assert.equal(response.status, "accepted");
            assert.equal(response.result.root_hash, candidate);
            accepted.push(candidate);
            return response;
        };
        let engine, copy, head;
        try {
            await base.load(); await journal.load(); tree.set_tree_version(1);
            engine = new client.ObsetyncSyncEngine(f.app, api, new client.ObsetyncDesktopIO(f.app), base,
                journal, wasm, tree, vaultId, 3600000, "sequential", () => {}, null, false, name,
                false, false, [], undefined, false, null, undefined, undefined, identity);
            await engine.prepareLocal();
            await f.callback("create", await f.write(path, bytes(initial ? C : B)));
            assert.equal(journal.unsyncedCount(), 1);
            await engine.start();
            if (!initial) {
                stage = "review";
                assert(engine.hasFirstSyncConflict() && !engine.hasConfirmedMatch());
                const review = await engine.reviewFirstSyncConflict();
                assert.equal(review.path, path); assert.equal(review.localText, B); assert.equal(review.remoteText, C);
                copy = review.copyPath;
                assert(copy && copy !== path && !await f.adapter.exists(copy));
                assert.equal(accepted.length, 0); assert.equal(base.treeBaseRoot, null);
                assert.equal(journal.unsyncedCount(), 1);
                stage = "keep both";
                await engine.confirmFirstSyncConflict(review);
                assert.equal(await f.adapter.read(path), C); assert.equal(await f.adapter.read(copy), B);
                assert.deepEqual(journal.unsynced().map(entry => entry.path), [copy]);
                stage = "force sync";
                await engine.forceSync();
                assert(!engine.hasFirstSyncConflict());
            }
            stage = "verify published files";
            for (let i = 0; i < 500 && (engine.getLocalCheck()?.remaining || engine.isBusy()); i++)
                await new Promise(resolve => setTimeout(resolve, 10));
            assert.equal(engine.getLocalCheck(), null, "publication did not finish local verification");
            if (initial && engine.getIncomingStatus().needsCheck) {
                // A previously empty server has no pull witness for its first root.
                assert(!engine.hasConfirmedMatch());
                await engine.forceSync();
            }
            assert(engine.hasConfirmedMatch(), "expected a verified match after publication");
            assert.equal(engine.getLastError(), null);
            assert.equal(engine.getPendingChangeCount(), 0); assert.equal(journal.unsyncedCount(), 0);
            assert(!engine.hasPendingRootWork());
            head = wasm.wasm_root_hash_from_bytes(await api.getRoot(vaultId));
            assert(head && head !== parent);
            assert.deepEqual(accepted, [head]);
            assert.equal(base.treeBaseRoot, head); assert.equal(tree.root_hash_hex(), head);
        } finally {
            await engine?.stopAndDrain();
            await Promise.all([base.closeAndDrain(), journal.closeAndDrain()]);
            tree.free();
        }
        stage = "reopen durable state";
        const cold = new client.ObsetyncSyncBase(f.app), pending = new client.ObsetyncJournal(f.app);
        const intents = new client.RootIntentStore(f.adapter, await identity.scopeHash, wasm.wasm_hash);
        const rebuilt = new wasm.WasmTree(vaultId, identity.deviceId);
        try {
            await cold.load(); await pending.load(); await intents.load();
            assert.equal(pending.unsyncedCount(), 0); assert.equal(intents.pending(), null);
            assert.equal(intents.lastSequence, 1); assert.equal(cold.treeBaseRoot, head);
            assert.equal(cold.entryCount(), initial ? 1 : 2);
            if (initial) {
                const stat = await f.adapter.stat(path);
                assert.equal(stat.mtime % 1, 0.5);
                assert.equal(cold.getEntry(path).mtime, stat.mtime);
                assert.equal(cold.getTreeMtime(path), Math.floor(stat.mtime));
            }
            for (const target of cold.allPaths()) {
                const source = new Uint8Array(await f.adapter.readBinary(target));
                assert.equal(wasm.wasm_hash(source), cold.getHash(target));
            }
            await client.rebuildRootTreeFromBase(cold, rebuilt, 1);
            assert.equal(rebuilt.root_hash_hex(), head);
            return { head, copy };
        } finally {
            await Promise.all([cold.closeAndDrain(), pending.closeAndDrain(), intents.closeAndDrain()]);
            rebuilt.free();
        }
    }
    async function verify(api, parent, head, copy) {
        assert.equal(wasm.wasm_root_hash_from_bytes(await api.getRoot(vaultId)), head);
        assert.equal(wasm.wasm_root_hash_from_bytes(await api.getRootAt(vaultId, parent.head)), parent.head);
        const history = await api.getHistory(vaultId);
        assert.equal(history.length, 2);
        assert(history.some(row => row.current && row.root === head && row.parent === parent.head && row.total_files === 2));
        assert(history.some(row => !row.current && row.root === parent.head && row.parent === null && row.total_files === 1));
        const page = await api.getDiffPage(vaultId, "0".repeat(64), head, null);
        assert.equal(page.toRoot, head); assert.equal(page.nextCursor, null); assert.equal(page.deltas.length, 2);
        for (const [target, text] of [[path, C], [copy, B]]) {
            const row = page.deltas.find(delta => delta.path === target);
            assert.equal(row.action, "added"); assert.equal(row.hash, wasm.wasm_hash(bytes(text)));
            assert.deepEqual(await api.getContent(row.hash), bytes(text));
        }
        return history;
    }
    try {
        const parent = await publish(true, "");
        const { head, copy } = await publish(false, parent.head);
        stage = "independent download";
        const reader = await device("reader");
        const history = await verify(reader.api, parent, head, copy);
        stage = "offline copy and inspect";
        for (const api of apis.splice(0)) api.closeDataLane();
        server = await server.restoreCopy();
        globalThis.__nativeRootRequestUrl = server.requestUrl;
        assert.equal(server.inspectedRoots, 2);
        stage = "reconnect with original reader credentials and server pin";
        const restored = await device("reader", reader.saved);
        assert.notEqual(restored.incarnation, reader.incarnation);
        assert.equal(server.snapshot().adminRequests, 0);
        stage = "read restored history and contents";
        assert.deepEqual(await verify(restored.api, parent, head, copy), history);
    } finally {
        for (const api of apis) api.closeDataLane();
        delete globalThis.__nativeRootRequestUrl;
        await server.close();
    }
}

let client;
try {
    client = await bundleClient("desktop");
    if (check) console.log("native-first-merge bundle passed, no server started");
    else {
        client.configureNativeRootFixtureTuning();
        for (const variant of ["sync_core", "sync_core_simd"]) {
            // Keep transient URLs, enrollment data and generated copy names out of test logs.
            const { log, warn, error } = console;
            console.log = console.warn = console.error = () => {};
            try { await run(client, variant); }
            finally { Object.assign(console, { log, warn, error }); }
            console.log(`native-first-merge ${variant}: verified parent, both downloads, reopened head, empty journal and intent, inspected cold restore with original reader and history`);
        }
    }
} catch (error) {
    const line = /test-native-first-merge\.mjs:(\d+)/.exec(error.stack)?.[1];
    const detail = /^native root server fixture: [A-Z_0-9]+$/.test(error.message) ? error.message : error.name;
    console.error(`native-first-merge failed during ${stage} (${detail}, line ${line ?? "unknown"})`);
    process.exitCode = 1;
} finally {
    client?.disposeWorkScheduler();
    await cleanupClientDirectories();
}
