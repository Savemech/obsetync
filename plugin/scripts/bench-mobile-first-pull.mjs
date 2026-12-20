// Synthetic iOS recovery profile in Node. File contents, WASM, HTTP, Rust and disk stores are real.
// node plugin/scripts/bench-mobile-first-pull.mjs --binary /path/to/sync-server [--count 33807] [--events dispatch|wait] [--paths short|long]
import assert from "node:assert/strict";
import { open } from "node:fs/promises";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { bundleClient, cleanupClientDirectories, connectDevice, loadWasm, temporaryDirectory } from "./lib/native-client.mjs";
import { longNotePath, shortNotePath, noteBytes as data } from "./lib/synthetic-vault.mjs";
import { startNativeRootServer } from "./lib/native-root-server.mjs";

const args = process.argv.slice(2), opts = new Map();
for (let i = 0; i < args.length; i += 2) {
    const key = args[i].slice(2);
    assert(args[i].startsWith("--") && args[i + 1] &&
        ["count", "binary", "wasm-dir", "timeout-ms", "events", "paths"].includes(key) && !opts.has(key), "invalid option");
    opts.set(key, args[i + 1]);
}
assert(opts.get("binary"), "--binary is required");
const count = Number(opts.get("count") ?? 64);
const events = opts.get("events") ?? "dispatch";
assert(["wait", "dispatch"].includes(events));
const timeoutMs = Number(opts.get("timeout-ms") ?? 3600000);
assert(Number.isSafeInteger(count) && count >= 1 && count <= 38000);
assert(Number.isSafeInteger(timeoutMs) && timeoutMs >= 1000 && timeoutMs <= 7200000);
const vault = "synthetic-first-pull";
const paths = opts.get("paths") ?? "short";
assert(["short", "long"].includes(paths));
const path = paths === "long" ? longNotePath : shortNotePath;

async function seed(wasm, writer) {
    const source = new wasm.WasmTree(vault, writer.identity.deviceId);
    try {
        const entries = [], records = [];
        for (let i = 0; i < count; i++) {
            const bytes = data(i), hash = wasm.wasm_hash(bytes);
            entries.push({ path: path(i), hash, mtime_ms: 1700000000000 + (paths === "long" ? i : 0), size: bytes.length });
            records.push({ kind: 0, hash, data: bytes });
            if (records.length === 128) await writer.api.putObjects(records.splice(0));
        }
        source.rebuild_from_entries_in_version(1, JSON.stringify(entries));
        if (records.length) await writer.api.putObjects(records);
        let chunks = [], chunkBytes = 0;
        for (const hash of wasm.wasm_tree_committed_chunk_hashes(source)) {
            const bytes = wasm.wasm_tree_get_chunk(source, hash);
            if (chunks.length && (chunks.length === 128 || chunkBytes + bytes.byteLength > 1024 * 1024)) {
                await writer.api.putObjects(chunks);
                chunks = [];
                chunkBytes = 0;
            }
            chunks.push({ kind: 2, hash, data: bytes });
            chunkBytes += bytes.byteLength;
        }
        if (chunks.length) await writer.api.putObjects(chunks);
        const head = source.root_hash_hex();
        await writer.api.putRoot(vault, source.root_bytes(), "");
        return head;
    } finally {
        source.free();
    }
}

function totals(host) {
    const snapshot = host.native.snapshot();
    return Object.fromEntries(["clientState", "vaultSource"].map(key => {
        const { readBytes, writeBytes, operations } = snapshot[key];
        return [key, { readBytes, writeBytes, ...Object.fromEntries(
            ["stat", "read", "write", "readBinary", "writeBinary", "appendBinary", "rename", "remove"]
                .map(op => [op, operations[op].calls])) }];
    }));
}

const apis = [];
let client, server, engine, base, journal, tree, gate, interval;
let phase = "setup";
const originalConsole = { log: console.log, warn: console.warn, error: console.error };
try {
    client = await bundleClient("mobile");
    const wasm = await loadWasm(opts.get("wasm-dir"), "sync_core_simd");
    const profile = client.resourceProfilesFor({
        runtime: "mobile", os: "ios", architecture: "arm64", hardwareConcurrency: 4, simdAvailable: true,
    }).profiles.find(p => p.name === "recovery");
    const tuning = client.configureHashTuning(profile.tuning);
    const arbiter = new client.SyncMemoryArbiter({ capacityBytes: 80 * 1024 * 1024, interactiveReserveBytes: 8 * 1024 * 1024 });
    client.configureTransientMemory(tuning, arbiter);
    server = await startNativeRootServer({ binaryPath: resolve(opts.get("binary")) });
    globalThis.__nativeRootRequestUrl = server.requestUrl;
    console.log = console.warn = console.error = () => {};
    phase = "seed";
    const device = (name, saved) => connectDevice(client, server, apis, vault, "mobile", name, saved);
    const head = await seed(wasm, await device("SeedDevice"));
    let receiver = await device("MobileDevice");
    const host = await client.createNativeRootFixtureHost(await temporaryDirectory());
    const { adapter } = host;
    const stores = { base: { wal: 0, pages: 0, heads: 0 }, journal: { wal: 0, pages: 0, heads: 0 } };
    const write = adapter.write;
    adapter.write = async (target, text, options) => {
        await write(target, text, options);
        const counters = target.startsWith(client.SYNC_BASE_STORE_PATH + "/") ? stores.base :
            target.startsWith(client.JOURNAL_STORE_PATH + "/") ? stores.journal : null;
        if (!counters) return;
        if (target.includes("/wal-")) counters.wal++;
        else if (target.includes("/page-")) counters.pages++;
        else if (target.includes("/head.json")) counters.heads++;
    };
    let pullStart, firstFileMs, callbackError, creates = 0, echoes = 0;
    host.app.vault.createBinary = async (relative, buffer) => {
        const id = Number(/note-(\d{6})(?:-x+)?\.md$/.exec(relative)?.[1]);
        assert(Number.isSafeInteger(id) && id >= 0 && id < count && path(id) === relative);
        const file = await open(adapter.getFullPath(relative), "wx", 0o600);
        try { await file.writeFile(new Uint8Array(buffer)); }
        finally { await file.close(); }
        creates++;
        firstFileMs ??= performance.now() - pullStart;
        if (creates === 1 || creates % 1024 === 0) {
            process.stderr.write(JSON.stringify({
                phase: "file-written", creates, elapsedMs: Math.round(performance.now() - pullStart),
            }) + "\n");
        }
        const item = await host.hydrate(relative);
        // Exercise both an event dispatched before the write returns and a host
        // which awaits every listener. The engine must join the former itself.
        const callback = host.callback("create", item).then(() => { echoes++; });
        if (events === "wait") await callback;
        else void callback.catch(error => { callbackError ??= error; });
        return item;
    };
    async function prepare() {
        base = new client.ObsetyncSyncBase(host.app);
        journal = new client.ObsetyncJournal(host.app);
        tree = new wasm.WasmTree(vault, receiver.identity.deviceId);
        await base.load();
        await journal.load();
        tree.set_tree_version(1);
        gate = new client.ResourceVisibilityGate("mobile", true);
        engine = new client.ObsetyncSyncEngine(host.app, receiver.api, new client.ObsetyncMobileIO(host.app),
            base, journal, wasm, tree, vault, 3600000, "sequential", () => {}, null, false, "MobileDevice",
            false, false, [], undefined, false, null, gate, undefined, receiver.identity);
        await engine.prepareLocal();
    }
    async function start() {
        await engine.start();
        await client.waitForLocalVerification(engine, phase, timeoutMs);
        if (callbackError) throw callbackError;
        assert.equal(engine.getLastError(), null);
        assert(engine.hasConfirmedMatch());
        assert.equal(tree.root_hash_hex(), head);
        assert.equal(creates, count);
        assert.equal(echoes, count);
    }
    async function verify() {
        assert.equal(base.entryCount(), count);
        assert.equal(base.treeBaseRoot, head);
        assert.equal(journal.unsyncedCount(), 0);
        for (let i = 0; i < count; i++) {
            const expected = data(i);
            assert.equal(base.getHash(path(i)), wasm.wasm_hash(expected));
            assert.deepEqual(new Uint8Array(await adapter.readBinary(path(i))), expected);
        }
    }

    phase = "initial pull";
    await prepare();
    const before = server.snapshot(), nativeBefore = totals(host);
    const storesBefore = structuredClone(stores);
    const mem = { rss: 0, heapUsed: 0 }, gap = [];
    let last = pullStart = performance.now();
    interval = setInterval(() => {
        const now = performance.now(), m = process.memoryUsage();
        gap.push(now - last);
        last = now;
        mem.rss = Math.max(mem.rss, m.rss);
        mem.heapUsed = Math.max(mem.heapUsed, m.heapUsed);
    }, 16);
    await start();
    const firstMs = performance.now() - pullStart;
    clearInterval(interval);
    const after = server.snapshot(), nativeAfterPull = totals(host), storesAfter = structuredClone(stores);
    const pull = client.perfTrace.recent().find(op => op.kind === "pull");
    assert.equal(pull?.outcome, "success");
    assert.equal(pull.filesCompleted, count);
    const managed = arbiter.snapshot(), transient = client.transientMemorySnapshot();
    await verify();

    phase = "reopen";
    await engine.stopAndDrain();
    await Promise.all([base.closeAndDrain(), journal.closeAndDrain()]);
    tree.free();
    gate.dispose();
    engine = base = journal = tree = gate = undefined;
    receiver.api.closeDataLane();
    receiver = await device("MobileDevice", receiver.saved);
    const openStart = performance.now();
    await prepare();
    const reopenMs = performance.now() - openStart;
    assert.equal(base.entryCount(), count);
    assert.equal(base.treeBaseRoot, head);
    assert.equal(journal.unsyncedCount(), 0);
    for (let i = 0; i < count; i++) assert.equal(base.getHash(path(i)), wasm.wasm_hash(data(i)));
    const coldStart = performance.now();
    await start();
    const coldMs = performance.now() - coldStart;
    await verify();

    gap.sort((a, b) => a - b);
    process.stdout.write(JSON.stringify({
        count, events, paths, storesBefore, storesAfter, profile: tuning, wasm: "SIMD", firstFileMs, firstMs, reopenMs, coldMs, creates, echoes,
        pullMs: pull.durationMs, overlappingPhasesMs: pull.phases, bytesTransferred: pull.bytesTransferred,
        nativeBefore, nativeAfterPull, heartbeatDuringPull: { periodMs: 16, samples: gap.length,
            p95Ms: gap[Math.ceil(gap.length * .95) - 1] ?? null, maxMs: gap.at(-1) ?? null },
        sampledPeakMemoryDuringPull: mem, managed, transient, pullRequests: after.requests - before.requests,
        contentsVerifiedTwice: count, headMatched: true, journalEmpty: true,
        limitations: ["Node shell with simulated create events and no mobile bridge delay",
            "New client and stores in the same process, no forced termination",
            "Exclusive file creations counted separately from adapter writes",
            "No concurrent edits or lifecycle suspension"],
    }) + "\n");
} catch (error) {
    const line = /bench-mobile-first-pull\.mjs:(\d+)/.exec(error.stack)?.[1];
    process.stderr.write(JSON.stringify({ phase, error: error.name, code: error.code, line }) + "\n");
    process.exitCode = 1;
} finally {
    clearInterval(interval);
    Object.assign(console, originalConsole);
    const tasks = [() => engine?.stopAndDrain(), () => base?.closeAndDrain(), () => journal?.closeAndDrain(),
        () => tree?.free(), () => gate?.dispose(), ...apis.map(api => () => api.closeDataLane()),
        () => server?.close(), () => client?.disposeWorkScheduler(), cleanupClientDirectories];
    for (const close of tasks) {
        try { await close(); }
        catch (error) {
            console.error(JSON.stringify({ phase: "cleanup", error: error.name }));
            process.exitCode = 1;
        }
    }
    delete globalThis.__nativeRootRequestUrl;
}
