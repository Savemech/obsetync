// Synthetic disk host + real Rust loopback server and production WASM.
// node plugin/scripts/test-mobile-large-recovery.mjs --binary /absolute/server --wasm-dir /absolute/wasm-dir
// This models adapter callbacks; it does not claim native iOS or process-kill coverage.
import assert from "node:assert/strict";
import { parseArgs } from "node:util";
import { isAbsolute } from "node:path";
import { bundleClient, cleanupClientDirectories, connectDevice, loadWasm, temporaryDirectory } from "./lib/native-client.mjs";
import { startNativeRootServer } from "./lib/native-root-server.mjs";

const { values: { binary: binaryPath, "wasm-dir": wasmDir } } = parseArgs({
    options: { binary: { type: "string" }, "wasm-dir": { type: "string" } },
});
assert(isAbsolute(binaryPath ?? "") && isAbsolute(wasmDir ?? ""));
const target = "media.bin", transferDir = ".obsidian/plugins/obsetync/transfers";
const removalDir = ".obsidian/plugins/obsetync/pending-removal-v1";
const owners = [], apis = [], results = [], quiet = { log: console.log, warn: console.warn, error: console.error };
let client, server, wasm, phase = "setup";
const equal = async (adapter, path, expected) => Buffer.from(await adapter.readBinary(path)).equals(expected);
async function closeOwner(o) {
    if (!o || o.closed) return;
    await o.engine.stopAndDrain();
    await Promise.all([o.base.closeAndDrain(), o.journal.closeAndDrain()]);
    o.tree.free(); o.gate.dispose(); o.closed = true;
}
try {
    client = await bundleClient("mobile");
    wasm = await loadWasm(wasmDir, "sync_core_simd");
    const profile = client.resourceProfilesFor({ runtime: "mobile", os: "ios", architecture: "arm64",
        hardwareConcurrency: 4, simdAvailable: true }).profiles.find(p => p.name === "recovery");
    const tuning = client.configureHashTuning(profile.tuning);
    client.configureTransientMemory(tuning, new client.SyncMemoryArbiter({
        capacityBytes: 80 * 1048576, interactiveReserveBytes: 8 * 1048576,
    }));
    server = await startNativeRootServer({ binaryPath });
    globalThis.__nativeRootRequestUrl = server.requestUrl;
    console.log = console.warn = console.error = () => {};
    const original = new Uint8Array(8 * 1048576);
    let x = 0x12345678;
    for (let i = 0; i < original.length; i++) { x ^= x << 13; x ^= x >>> 17; x ^= x << 5; original[i] = x & 255; }
    const updated = original.slice();
    for (let i = 0; i < updated.length; i += 524288) updated[i] ^= 0x7f;
    const local = new TextEncoder().encode("Local edit during interrupted transfer\n");
    async function seed(vault, publisher, bytes, parent) {
        const manifest = wasm.wasm_chunk_file(bytes);
        assert(manifest.chunks.length >= 3);
        for (const c of manifest.chunks) await publisher.api.putContentChunk(c.hash, bytes.subarray(c.offset, c.offset + c.size));
        await publisher.api.putManifest(manifest.file_hash, manifest);
        const tree = new wasm.WasmTree(vault, publisher.identity.deviceId);
        try {
            tree.rebuild_from_entries_in_version(1, JSON.stringify([{ path: target, hash: manifest.file_hash,
                mtime_ms: parent ? 1700000001000 : 1700000000000, size: bytes.length }]));
            for (const hash of wasm.wasm_tree_committed_chunk_hashes(tree))
                await publisher.api.putObjects([{ kind: 2, hash, data: wasm.wasm_tree_get_chunk(tree, hash) }]);
            const head = tree.root_hash_hex();
            await publisher.api.putRoot(vault, tree.root_bytes(), parent);
            return { head, manifest };
        } finally { tree.free(); }
    }
    for (const mode of ["resume", "edit", "restore", "restore-fails"]) {
        phase = mode + ": seed";
        const vault = "synthetic-large-" + mode;
        const device = (name, saved) => connectDevice(client, server, apis, vault, "mobile", name, saved);
        const publisher = await device("publisher");
        const initial = await seed(vault, publisher, mode === "resume" ? updated : original, "");
        let incoming = initial, receiver = await device("receiver"), owner;
        const host = await client.createNativeRootFixtureHost(await temporaryDirectory());
        const copy = host.adapter.copy, rename = host.adapter.rename;
        let enableFault = false, chunksWritten = 0, faults = 0, rejectedRestore = 0, trashCount = 0, callbackError;
        host.adapter.rename = async (from, to) => { await rename(from, to); if (from === target) host.files.delete(target); };
        host.adapter.trashLocal = async path => {
            assert(path.startsWith(removalDir + "/"));
            await host.adapter.mkdir(".trash");
            await rename(path, `.trash/fixture-${++trashCount}`);
        };
        host.adapter.copy = async (from, to) => {
            if (enableFault && mode.startsWith("restore") && to === target && from.endsWith(".part")) {
                faults++; throw Object.assign(new Error("synthetic ENOSPC"), { code: "ENOSPC" });
            }
            if (enableFault && mode === "restore-fails" && to === target && from.startsWith(removalDir + "/")) {
                rejectedRestore++; throw Object.assign(new Error("synthetic restore failure"), { code: "ENOSPC" });
            }
            await copy(from, to);
            if (!to.startsWith(".obsidian/") && !to.startsWith(".trash/"))
                void host.callback("create", await host.hydrate(to)).catch(error => { callbackError = error; });
        };
        async function open() {
            const base = new client.ObsetyncSyncBase(host.app), journal = new client.ObsetyncJournal(host.app);
            const tree = new wasm.WasmTree(vault, receiver.identity.deviceId);
            await base.load(); await journal.load(); tree.set_tree_version(1);
            const gate = new client.ResourceVisibilityGate("mobile", true), io = new client.ObsetyncMobileIO(host.app);
            assert.equal(io.getAbsolutePath(target), null);
            assert.equal(typeof host.adapter.getResourcePath, "undefined");
            const append = io.appendFileOwned.bind(io);
            io.appendFileOwned = async (...args) => {
                if (enableFault && (mode === "resume" || mode === "edit") && ++chunksWritten >= 2) {
                    faults++;
                    if (mode === "edit" && faults === 1) await host.callback("modify", await host.write(target, local));
                    throw new Error("synthetic interruption");
                }
                return append(...args);
            };
            const engine = new client.ObsetyncSyncEngine(host.app, receiver.api, io, base, journal, wasm, tree,
                vault, 3600000, "sequential", () => {}, null, false, "receiver", false, false, [], undefined,
                false, null, gate, undefined, receiver.identity);
            owner = { engine, base, journal, tree, gate, io }; owners.push(owner);
            await engine.prepareLocal();
        }
        async function start() {
            try { await owner.engine.start(); }
            catch (error) {
                if (mode !== "restore-fails" || !owner.engine.hasInterruptedRemoval()) throw error;
            }
            for (let i = 0; i < 3000 && (owner.engine.isBusy() || owner.engine.getLocalCheck()?.remaining) &&
                owner.engine.getState() !== "error"; i++) await new Promise(resolve => setTimeout(resolve, 10));
            if (owner.engine.getState() === "error") {
                assert(enableFault && faults > 0);
                const { operations, callbacks } = owner.engine.getLifecycleSnapshot();
                assert.equal(operations.active + callbacks.active, 0);
            } else assert(!owner.engine.isBusy());
            if (callbackError) throw callbackError;
        }
        async function stagedEvidence() {
            const files = await host.adapter.exists(removalDir) ? (await host.adapter.list(removalDir)).files : [];
            const staged = files.filter(p => p.endsWith(".pending"));
            return { records: files.length, oldAtPath: await host.adapter.exists(target) && await equal(host.adapter, target, original),
                oldStaged: staged.length === 1 && await equal(host.adapter, staged[0], original),
                blocked: owner.engine.hasInterruptedRemoval(), match: owner.engine.hasConfirmedMatch() };
        }
        await open();
        if (mode !== "resume") {
            await start();
            await client.waitForLocalVerification(owner.engine, mode, 30000);
            assert(owner.engine.hasConfirmedMatch() && await equal(host.adapter, target, original));
            await closeOwner(owner); receiver.api.closeDataLane(); receiver = await device("receiver", receiver.saved);
            incoming = await seed(vault, publisher, updated, initial.head);
            await open();
        }
        phase = mode + ": interrupted";
        enableFault = true; chunksWritten = 0;
        await start();
        assert(faults > 0 && !owner.engine.hasConfirmedMatch());
        let prefixBytes = 0;
        if (mode === "resume" || mode === "edit") {
            const files = (await host.adapter.list(transferDir)).files;
            const cp = files.find(p => p.endsWith(".checkpoint.json")), part = files.find(p => p.endsWith(".part"));
            assert(cp && part);
            const checkpoint = JSON.parse(await host.adapter.read(cp));
            assert(checkpoint.nextChunk >= 1 && checkpoint.nextChunk < incoming.manifest.chunks.length);
            prefixBytes = checkpoint.bytesWritten;
            assert(await equal(host.adapter, part, updated.subarray(0, prefixBytes)));
            if (mode === "edit") assert(await equal(host.adapter, target, local));
            else {
                assert.equal(await host.adapter.exists(target), false);
                assert.equal(owner.engine.getIncomingStatus().unfetched, 1);
            }
        } else {
            const before = await stagedEvidence();
            if (mode === "restore") assert(before.oldAtPath && before.records === 0 && !before.blocked);
            else assert(rejectedRestore && before.oldStaged && before.records === 2 && before.blocked);
        }
        await closeOwner(owner); receiver.api.closeDataLane(); receiver = await device("receiver", receiver.saved);
        const requested = [], get = receiver.api.getObjectsOwned.bind(receiver.api);
        receiver.api.getObjectsOwned = async (kind, hashes, ...rest) => {
            if (kind === 1) requested.push(...hashes);
            return get(kind, hashes, ...rest);
        };
        if (mode === "resume" || mode === "edit") enableFault = false;
        phase = mode + ": cold open";
        await open(); await start();
        const root = wasm.wasm_root_hash_from_bytes(await receiver.api.getRoot(vault));
        const page = await receiver.api.getDiffPage(vault, "0".repeat(64), root, null);
        assert(page.deltas.some(row => row.path === target && row.hash === incoming.manifest.file_hash));
        if (mode === "resume") {
            await client.waitForLocalVerification(owner.engine, mode, 30000);
            assert(owner.engine.hasConfirmedMatch() && await equal(host.adapter, target, updated));
            assert.equal(owner.base.treeBaseRoot, incoming.head);
            assert.equal(owner.journal.unsyncedCount(), 0);
            const missing = incoming.manifest.chunks.filter(c => c.offset >= prefixBytes);
            assert.deepEqual(requested.sort(), missing.map(c => c.hash).sort());
            const remain = (await host.adapter.list(transferDir)).files;
            assert(!remain.some(p => p.endsWith(".part") || p.endsWith(".checkpoint.json")));
        } else if (mode === "edit") {
            const files = (await host.adapter.list("")).files;
            let preserved = false;
            for (const file of files) if ((await host.adapter.stat(file))?.size === local.length && await equal(host.adapter, file, local)) preserved = true;
            assert(preserved && await equal(host.adapter, target, updated));
            assert(page.deltas.some(row => row.hash === wasm.wasm_hash(local)));
            assert.equal(owner.journal.unsyncedCount(), 0);
            assert(owner.engine.hasConfirmedMatch());
        } else {
            const after = await stagedEvidence();
            if (mode === "restore") assert(after.oldAtPath && after.records === 0 && !after.blocked && !after.match);
            else assert(rejectedRestore && after.oldStaged && after.records === 2 && after.blocked && !after.match);
        }
        const budget = client.transientMemorySnapshot();
        assert.equal(budget.usedBytes + budget.queuedRequests, 0);
        assert(budget.peakUsedBytes > 0 && budget.peakUsedBytes <= budget.capacityBytes);
        results.push({ mode, bytes: updated.length, chunks: incoming.manifest.chunks.length, prefixBytes,
            faults, rejectedRestore, chunkRequestsAfterOpen: requested.length, trashCount,
            match: owner.engine.hasConfirmedMatch(), blocked: owner.engine.hasInterruptedRemoval(),
            incoming: owner.engine.getIncomingStatus(), transientUsed: budget.usedBytes,
            cumulativeTransientPeak: budget.peakUsedBytes });
        await closeOwner(owner);
    }
    process.stdout.write(JSON.stringify(results) + "\n");
} catch (error) {
    const line = /test-mobile-large-recovery\.mjs:(\d+)/.exec(error.stack)?.[1];
    process.stderr.write(JSON.stringify({ phase, assertion: error.code === "ERR_ASSERTION", line }) + "\n");
    process.exitCode = 1;
} finally {
    Object.assign(console, quiet);
    for (const task of [...owners.map(o => () => closeOwner(o)), ...apis.map(a => () => a.closeDataLane()),
        () => server?.close(), () => client?.disposeWorkScheduler(), cleanupClientDirectories]) {
        try { await task(); } catch { process.stderr.write("cleanup failed\n"); process.exitCode = 1; }
    }
    delete globalThis.__nativeRootRequestUrl;
}
