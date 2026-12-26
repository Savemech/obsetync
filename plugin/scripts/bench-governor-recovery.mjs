// One offline metadata scan after a recovery hint. Run each sample in a new
// Node process. Only --stat-delay-ms adds latency to real file operations.
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { parseArgs } from "node:util";
import { adaptiveProfile, bundleClient, cleanupClientDirectories, loadWasm, temporaryDirectory } from "./lib/native-client.mjs";

const { values } = parseArgs({ options: {
    count: { type: "string", default: "3000" },
    "stat-delay-ms": { type: "string", default: "0" },
    "wasm-dir": { type: "string" },
} });
const count = Number(values.count), statDelayMs = Number(values["stat-delay-ms"]);
assert(Number.isSafeInteger(count) && count >= 1 && count < 10_000, "Stay below automatic bulk review");
assert(Number.isSafeInteger(statDelayMs) && statDelayMs >= 0 && statDelayMs <= 100);

const fileBytes = 4096, mtimeDrift = 5000;
let client, engine, base, journal, reloaded, tree, adaptive;
const log = console.log;
try {
    console.log = console.error;
    client = await bundleClient("desktop");
    const wasm = await loadWasm(values["wasm-dir"], "sync_core_simd");
    const host = await client.createNativeRootFixtureHost(await temporaryDirectory());
    base = new client.ObsetyncSyncBase(host.app);
    journal = new client.ObsetyncJournal(host.app);
    await base.load();
    await journal.load();
    const hashes = new Map();
    for (let i = 0; i < count; i++) {
        const bytes = Buffer.alloc(fileBytes, 32);
        bytes.write("# Synthetic scan " + i);
        const { path, stat } = await host.write("note-" + i + ".md", bytes);
        const hash = wasm.wasm_hash(bytes);
        hashes.set(path, hash);
        base.setEntry(path, hash, stat.mtime - mtimeDrift, fileBytes);
        if ((i + 1) % 500 === 0) await base.checkpoint();
    }
    base.setLastSyncTimestamp(Date.now() - 1000);
    await base.save();

    const memory = new client.SyncMemoryArbiter({ capacityBytes: 192 * 1024 ** 2, interactiveReserveBytes: 8 * 1024 ** 2 });
    adaptive = adaptiveProfile(client, {
        runtime: "desktop", architecture: "x64", os: "linux", hardwareConcurrency: 8, simdAvailable: true,
    }, memory, { schema: 1, penalty: 2, updatedAt: Date.now(), reason: "synthetic recovery" });
    const io = new client.ObsetyncDesktopIO(host.app), stat = io.stat.bind(io);
    let statCalls = 0, active = 0, peakActive = 0;
    io.stat = async path => {
        statCalls++;
        peakActive = Math.max(peakActive, ++active);
        try {
            if (statDelayMs) await delay(statDelayMs);
            return await stat(path);
        } finally { active--; }
    };
    tree = new wasm.WasmTree("bench", "local");
    engine = new client.ObsetyncSyncEngine(host.app, { closeDataLane() {} }, io, base, journal, wasm, tree, "bench");
    // The journal is empty. Skip startup and network activity to time only the scan.
    engine.startupReplayInProgress = false;
    const start = performance.now();
    await engine.partialMtimeScan();
    const elapsedMs = performance.now() - start;
    const processPeakRssBytes = process.resourceUsage().maxRSS * 1024;
    const budget = client.transientMemorySnapshot();
    assert.equal(budget.usedBytes, 0);
    assert.equal(active, 0);
    assert.equal(statCalls, count);
    assert.equal(journal.unsyncedCount(), 0);
    const scan = client.perfTrace.recent().at(-1);
    assert.equal(scan.outcome, "success");
    assert.equal(scan.filesCompleted, count);

    reloaded = new client.ObsetyncSyncBase(host.app);
    await reloaded.load();
    assert.equal(reloaded.entryCount(), count);
    for (const [path, { stat }] of host.files) {
        const entry = reloaded.getEntry(path);
        assert.equal(entry.hash, hashes.get(path));
        assert.equal(entry.size, fileBytes);
        assert.equal(entry.mtime, stat.mtime);
        assert.equal(reloaded.getTreeMtime(path), stat.mtime - mtimeDrift);
    }
    log(JSON.stringify({ count, fileBytes, statDelayMs, elapsedMs, processPeakRssBytes,
        peakReservedBytes: budget.peakUsedBytes, statCalls, peakActive, verified: reloaded.entryCount(),
        governor: adaptive.summary() }));
} finally {
    console.log = log;
    adaptive?.stop();
    for (const close of [() => engine?.stopAndDrain(), () => base?.closeAndDrain(), () => journal?.closeAndDrain(),
        () => reloaded?.closeAndDrain(), () => tree?.free(), () => client?.disposeWorkScheduler(), cleanupClientDirectories]) {
        try { await close(); }
        catch (error) { console.error(error); process.exitCode = 1; }
    }
}
