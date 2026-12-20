// Synthetic iOS profiles in Node. File contents, WASM, HTTP, Rust and disk stores are real.
// node plugin/scripts/bench-mobile-first-pull.mjs --binary /path/to/sync-server [--count 33807] [--events dispatch|wait] [--paths short|long]
// [--payload tiny|mixed] [--profile recovery|conservative] [--batch-files 32|64|128]
// [--initial empty|preloaded|preview] [--priority server|newest] [--probe-polls 0..128]
import assert from "node:assert/strict";
import { open } from "node:fs/promises";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { bundleClient, cleanupClientDirectories, connectDevice, loadWasm, temporaryDirectory } from "./lib/native-client.mjs";
import { longNotePath, shortNotePath, noteBytes } from "./lib/synthetic-vault.mjs";
import { startNativeRootServer } from "./lib/native-root-server.mjs";

const args = process.argv.slice(2), opts = new Map();
for (let i = 0; i < args.length; i += 2) {
    const key = args[i].slice(2);
    assert(args[i].startsWith("--") && args[i + 1] &&
        ["count", "binary", "wasm-dir", "timeout-ms", "events", "paths",
            "payload", "profile", "batch-files", "initial", "probe-polls", "priority"].includes(key) && !opts.has(key), "invalid option");
    opts.set(key, args[i + 1]);
}
assert(opts.get("binary"), "--binary is required");
const count = Number(opts.get("count") ?? 64);
const events = opts.get("events") ?? "dispatch";
assert(["wait", "dispatch"].includes(events));
const timeoutMs = Number(opts.get("timeout-ms") ?? 3600000);
assert(Number.isSafeInteger(count) && count >= 1 && count <= 38000);
assert(Number.isSafeInteger(timeoutMs) && timeoutMs >= 1000 && timeoutMs <= 7200000);
const profileName = opts.get("profile") ?? "recovery";
const batchFiles = opts.has("batch-files") ? Number(opts.get("batch-files")) : undefined;
const initial = opts.get("initial") ?? "empty";
const probePolls = Number(opts.get("probe-polls") ?? 0);
const priority = opts.get("priority") ?? "server";
assert(["recovery", "conservative"].includes(profileName));
assert(batchFiles === undefined || [32, 64, 128].includes(batchFiles));
assert(["empty", "preloaded", "preview"].includes(initial));
assert(Number.isInteger(probePolls) && probePolls >= 0 && probePolls <= 128);
assert(["server", "newest"].includes(priority));
const vault = "synthetic-first-pull";
const paths = opts.get("paths") ?? "short";
assert(["short", "long"].includes(paths));
const path = paths === "long" ? longNotePath : shortNotePath;
const payload = opts.get("payload") ?? "tiny";
assert(["tiny", "mixed"].includes(payload));
if (initial === "preview") assert(paths === "long" && payload === "tiny", "preview uses tiny notes with distinct timestamps");
function data(i) {
    if (payload === "tiny") return noteBytes(i);
    // In each 16-file block: one 192 KiB, three 8 KiB, twelve 1 KiB. All below the chunked path.
    const bytes = new Uint8Array((i % 16 === 0 ? 192 : i % 4 === 0 ? 8 : 1) * 1024).fill(97);
    bytes.set(noteBytes(i));
    return bytes;
}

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

// Encrypted HTTP body sizes as seen by the host. Excludes HTTP headers and transport framing.
function traffic(from, to) {
    assert.equal(to.failedRequests, from.failedRequests);
    assert.equal(to.refusedRequests, from.refusedRequests);
    return { requests: to.requests - from.requests, requestBytes: to.requestBytes - from.requestBytes,
        responseBytes: to.responseBytes - from.responseBytes };
}

// Isolated read-only trial for this fixture of unique tiny notes. Nothing is adopted or written.
async function previewNewest(api, wasm, head) {
    const before = server.snapshot(), started = performance.now();
    const zero = "0".repeat(64);
    let cursor = null, latest, seen = 0;
    do {
        const page = await api.getDiffPage(vault, zero, head, cursor);
        assert(page && page.toRoot === head && page.deltas.length);
        for (const delta of page.deltas) {
            assert(++seen <= count && delta.action === "added" && Number.isSafeInteger(delta.mtime_ms));
            if (!latest || delta.mtime_ms > latest.mtime_ms) latest = delta;
        }
        cursor = page.nextCursor;
    } while (cursor);
    assert.equal(seen, count);
    assert.equal(latest.path, path(count - 1));
    assert(latest.size <= 1024);
    const bytes = await api.getContent(latest.hash);
    assert.equal(wasm.wasm_hash(bytes), latest.hash);
    assert.deepEqual(bytes, data(count - 1));
    const root = await api.getRoot(vault);
    assert.equal(wasm.wasm_root_hash_from_bytes(root), head);
    assert.equal(wasm.wasm_root_count_from_bytes(root), count);
    return { elapsedMs: performance.now() - started, ...traffic(before, server.snapshot()) };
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
    }).profiles.find(p => p.name === profileName);
    const tuning = client.configureHashTuning({ ...profile.tuning, maxBatchFiles: batchFiles ?? profile.tuning.maxBatchFiles });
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
    // Populate ordinary files only. No index, journal or registration is copied.
    const expectedCreates = initial === "preloaded" ? 0 : count;
    let preloadMs = 0;
    if (initial === "preloaded") {
        phase = "preload";
        const start = performance.now();
        for (let i = 0; i < count; i++) await host.write(path(i), data(i));
        preloadMs = performance.now() - start;
    }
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
    let pullStart, firstFileMs, firstIndexedMs, lastPathIndexedMs, callbackError, creates = 0, echoes = 0;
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
        firstIndexedMs ??= performance.now() - pullStart;
        if (id === count - 1) lastPathIndexedMs = performance.now() - pullStart;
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
        engine.setDownloadPriority(priority);
        await engine.prepareLocal();
    }
    async function start() {
        await engine.start();
        await client.waitForLocalVerification(engine, phase, timeoutMs);
        if (callbackError) throw callbackError;
        assert.equal(engine.getLastError(), null);
        assert(engine.hasConfirmedMatch());
        assert.equal(tree.root_hash_hex(), head);
        assert.equal(engine.getPendingChangeCount(), 0);
        assert.equal(creates, expectedCreates);
        assert.equal(echoes, expectedCreates);
        assert.equal(host.files.size, count);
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
    const preview = initial === "preview" ? await previewNewest(receiver.api, wasm, head) : undefined;
    if (preview) assert(!base.entryCount() && !host.files.size && !engine.hasConfirmedMatch());
    const before = server.snapshot(), nativeBefore = totals(host);
    const storesBefore = structuredClone(stores);
    const mem = { rss: 0, heapUsed: 0 }, gap = [];
    const cpuStart = process.cpuUsage();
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
    const firstCpu = process.cpuUsage(cpuStart);
    clearInterval(interval);
    const after = server.snapshot(), nativeAfterPull = totals(host), storesAfter = structuredClone(stores);
    const pull = client.perfTrace.recent().find(op => op.kind === "pull");
    assert.equal(pull?.outcome, "success");
    assert.equal(pull.filesCompleted, count);
    if (expectedCreates) assert(firstIndexedMs >= 0 && lastPathIndexedMs <= firstMs);
    else assert.equal(pull.bytesTransferred, 0);
    const managed = arbiter.snapshot(), transient = client.transientMemorySnapshot();
    assert.equal(managed.queuedRequests + managed.activeLeases, 0);
    assert.equal(transient.queuedRequests + transient.activeReservations, 0);
    assert(managed.peakUsedBytes <= managed.capacityBytes - managed.interactiveReserveBytes);
    assert(transient.peakUsedBytes <= transient.capacityBytes);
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
    const coldTrafficStart = server.snapshot(), nativeBeforeCold = totals(host), coldCpuStart = process.cpuUsage();
    const coldStart = performance.now();
    await start();
    const coldMs = performance.now() - coldStart;
    const coldCpu = process.cpuUsage(coldCpuStart), nativeAfterCold = totals(host);
    const coldTraffic = traffic(coldTrafficStart, server.snapshot());
    await verify();

    const polls = [];
    // Call the timer's actual pull path without waiting for the timer. No notify socket in this shell.
    phase = "unchanged polls";
    for (let i = 0; i < probePolls; i++) {
        const previous = totals(host), pages = stores.base.pages, network = server.snapshot(), cpu = process.cpuUsage();
        const started = performance.now();
        await engine.pullRemote();
        // Keep cleanup from a compaction in its own poll, outside the read-only sample.
        await base.drainMaintenance();
        const elapsedMs = performance.now() - started, cpuTime = process.cpuUsage(cpu);
        const current = totals(host);
        assert.equal(engine.getLastError(), null);
        assert(engine.hasConfirmedMatch() && base.treeBaseRoot === head && journal.unsyncedCount() === 0);
        assert(server.snapshot().requests > network.requests);
        const diff = key => Object.fromEntries(Object.keys(current[key]).map(k => [k, current[key][k] - previous[key][k]]));
        const afterPoll = server.snapshot();
        // A single page on a known match. No publication, recovery or health update.
        const probeStart = performance.now(), probeCpu = process.cpuUsage();
        const page = await receiver.api.getDiffPage(vault, head, null, null);
        assert(page && page.fromRoot === head && page.toRoot === head && !page.nextCursor && !page.deltas.length);
        const probe = { elapsedMs: performance.now() - probeStart, cpu: process.cpuUsage(probeCpu),
            ...traffic(afterPoll, server.snapshot()) };
        assert.deepEqual(totals(host), current);
        polls.push({ elapsedMs, cpu: cpuTime, ...traffic(network, afterPoll), pagesWritten: stores.base.pages - pages, probe,
            state: diff("clientState"), files: diff("vaultSource") });
    }

    gap.sort((a, b) => a - b);
    process.stdout.write(JSON.stringify({
        count, events, paths, payload, storesBefore, storesAfter, profile: tuning, wasm: "SIMD",
        firstFileMs, firstMs, reopenMs, coldMs, creates, echoes, initial, priority, preloadMs, preview,
        firstIndexedMs, lastPathIndexedMs, pullTraffic: traffic(before, after), coldTraffic,
        firstCpu, coldCpu, nativeBeforeCold, nativeAfterCold, polls,
        pullMs: pull.durationMs, overlappingPhasesMs: pull.phases, bytesTransferred: pull.bytesTransferred,
        nativeBefore, nativeAfterPull, heartbeatDuringPull: { periodMs: 16, samples: gap.length,
            p95Ms: gap[Math.ceil(gap.length * .95) - 1] ?? null, maxMs: gap.at(-1) ?? null },
        sampledPeakMemoryDuringPull: mem, managed, transient, pullRequests: after.requests - before.requests,
        contentsVerifiedTwice: count, headMatched: true, journalEmpty: true,
        limitations: ["Node shell with simulated create events and no mobile bridge delay",
            "Preload excludes export and transport. Timings start after client preparation. CPU microseconds are not energy.",
            "Unchanged polls run back to back with warm HTTP, without plugin UI or operation checkpoint.",
            "Preview uses the known fixture head. Preview and page-only probes are separate read-only experiments.",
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
