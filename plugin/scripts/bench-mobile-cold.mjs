// Run from any directory; pass --wasm-dir for non-default builds. The engine,
// mobile wrapper, WAL and WASM hasher are real. The adapter/server/JSON tree
// are synthetic, every file has identical bytes, and cached fake roots avoid
// repeated JSON hashing. Node heartbeat/RSS are not iOS frame/memory metrics.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { readFile } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { performance } from "node:perf_hooks";

const args = process.argv.slice(2),
    options = new Map();
const allowed = new Set(["count", "wasm", "wasm-dir", "host-delay-ms", "size"]);
for (let i = 0; i < args.length; i += 2) {
    const key = args[i]?.startsWith("--") ? args[i].slice(2) : "";
    if (!allowed.has(key) || !args[i + 1] || options.has(key)) {
        throw Error("use --count N --wasm scalar|simd --wasm-dir DIR [--size BYTES] [--host-delay-ms N]");
    }
    options.set(key, args[i + 1]);
}
const count = Number(options.get("count") ?? 48),
    variant = options.get("wasm") ?? "scalar";
const hostDelay = Number(options.get("host-delay-ms") ?? 0);
const fileSize = Number(options.get("size") ?? 4096);
assert(Number.isInteger(fileSize) && fileSize >= 1 && fileSize <= 65536);
assert(Number.isInteger(count) && count >= 8 && count <= 33807);
assert(["scalar", "simd"].includes(variant));
assert(Number.isInteger(hostDelay) && hostDelay >= 0 && hostDelay <= 10);
const root = resolve(dirname(fileURLToPath(import.meta.url)), "../..");
const require = createRequire(resolve(root, "plugin/package.json"));
const { build } = require("esbuild");
const { outputFiles } = await build({
    stdin: {
        resolveDir: resolve(root, "plugin/src"),
        contents: `
   export { fixture } from "./engine-root-test-fixture";
   export { ObsetyncMobileIO } from "./platform";
   export { resourceProfilesFor, ResourceVisibilityGate } from "./resource-governor";
   export { configureHashTuning } from "./hash-runtime";
   export { configureTransientMemory, transientMemorySnapshot } from "./transient-memory";
   export { SyncMemoryArbiter } from "./sync-memory-arbiter";
 `,
    },
    bundle: true,
    platform: "node",
    format: "esm",
    write: false,
    plugins: [
        {
            name: "synthetic-obsidian",
            setup(b) {
                b.onResolve({ filter: /^obsidian$/ }, () => ({ path: "obsidian", namespace: "mock" }));
                b.onLoad({ filter: /.*/, namespace: "mock" }, () => ({
                    contents: `
   export class TAbstractFile {} export class TFile extends TAbstractFile {}
   export class Notice { constructor(){ return {setMessage(){},hide(){}}; } }
   export function requestUrl(){throw Error("network disabled");} export const Platform={};
  `,
                }));
            },
        },
    ],
});
const api = await import("data:text/javascript;base64," + Buffer.from(outputFiles[0].text).toString("base64"));
const prefix = variant === "scalar" ? "sync_core" : "sync_core_simd";
const wasmDir = resolve(options.get("wasm-dir") ?? resolve(root, "plugin/wasm"));
const glue = await readFile(`${wasmDir}/${prefix}.js`, "utf8");
const wasm = await import("data:text/javascript;base64," + Buffer.from(glue).toString("base64"));
const bytes = await readFile(`${wasmDir}/${prefix}_bg.wasm`);
wasm.initSync({ module: new WebAssembly.Module(bytes) });
const profile = api
    .resourceProfilesFor({
        runtime: "mobile",
        os: "ios",
        architecture: "arm64",
        hardwareConcurrency: 4,
        simdAvailable: variant === "simd",
    })
    .profiles.find((p) => p.name === "recovery");
const tuning = api.configureHashTuning(profile.tuning);
const arbiter = new api.SyncMemoryArbiter({
    capacityBytes: 80 * 1024 * 1024,
    interactiveReserveBytes: 8 * 1024 * 1024,
});
api.configureTransientMemory(tuning, arbiter);
const pause = (ms) => new Promise((r) => setTimeout(r, ms));
async function bounded(promise, ms, label) {
    let timer;
    try {
        return await Promise.race([
            promise,
            new Promise((_, reject) => {
                timer = setTimeout(() => reject(Error(`${label} timed out`)), ms);
            }),
        ]);
    } finally {
        clearTimeout(timer);
    }
}
const memory = () => {
    const { rss, heapUsed, external } = process.memoryUsage();
    return { rss, heapUsed, external };
};
const percentile = (v, p) => {
    if (!v.length) return null;
    const a = [...v].sort((a, b) => a - b);
    return a[Math.ceil(a.length * p) - 1];
};
const setup = performance.now(),
    initialMemory = memory();
const f = await api.fixture(count),
    gate = new api.ResourceVisibilityGate("mobile", true);
const fileBytes = new Uint8Array(fileSize).fill(65),
    fileHash = wasm.wasm_hash(fileBytes);
let interval, releaseHeld, enterHeld;
const held = new Promise((r) => (releaseHeld = r)),
    entered = new Promise((r) => (enterHeld = r));
const stats = {
    stat: 0,
    exists: 0,
    read: 0,
    vaultWrites: 0,
    hashConstruct: 0,
    hashFinalize: 0,
    hashDirect: 0,
    hashBatch: 0,
    rootLookups: 0,
    rootRebuilds: 0,
};
let hidden = false,
    heldOnce = false,
    previous = performance.now(),
    peak = memory(),
    intervals = [],
    hiddenIntervals = [];
try {
    if (fileSize !== 1) {
        let indexed = 0;
        for (const path of f.source.keys()) {
            f.base.setEntry(path, fileHash, 1, fileSize);
            f.server.entries.set(path, { hash: fileHash, mtime: 1, size: fileSize });
            if (++indexed % 256 === 0) await f.base.checkpoint();
        }
        const seedTree = await f.create("resize-seed", { active: false, autoSync: false });
        f.base.setTreeBaseRoot(seedTree.tree.root_hash_hex());
        await f.base.save();
        f.server.root = f.base.treeBaseRoot;
    }
    // The test adapter records every past write including superseded pages.
    f.storage.events.length = 0;
    await f.base.load();
    await f.journal.load();
    const { engine, tree, treeState } = await f.create(`ios-${variant}`, {
        visibilityGate: gate,
        active: false,
        autoSync: false,
    });
    const beforeRootHashReads = treeState.rootHashReads;
    // The fixture tree is a JSON model. Cache its root until its revision changes;
    // repeated status reads do not serialize/hash 33k synthetic entries.
    const originalRoot = tree.root_hash_hex.bind(tree);
    let rootRevision = tree.committed_revision(),
        cachedRoot = originalRoot();
    stats.rootRebuilds++;
    tree.root_hash_hex = () => {
        stats.rootLookups++;
        const revision = tree.committed_revision();
        if (revision !== rootRevision) {
            cachedRoot = originalRoot();
            rootRevision = revision;
            stats.rootRebuilds++;
        }
        return cachedRoot;
    };
    class RealHasher {
        constructor() {
            stats.hashConstruct++;
            this.inner = new wasm.Hasher();
        }
        update(bytes) {
            this.inner.update(bytes);
        }
        finalize() {
            stats.hashFinalize++;
            return this.inner.finalize();
        }
        free() {
            this.inner.free();
        }
    }
    engine.wasm.Hasher = RealHasher;
    engine.wasm.wasm_hash = (data) => {
        stats.hashDirect++;
        return wasm.wasm_hash(data);
    };
    engine.wasm.wasm_hash_batch = (data, offsets, sizes) => {
        stats.hashBatch++;
        return wasm.wasm_hash_batch(data, offsets, sizes);
    };
    const holdAt = Math.min(801, Math.max(3, Math.floor(count / 4)));
    const adapter = {
        async stat(path) {
            stats.stat++;
            if (hostDelay) await pause(hostDelay);
            return f.source.has(path) ? { type: "file", size: fileSize, mtime: 1 } : null;
        },
        async exists(path) {
            stats.exists++;
            return f.source.has(path);
        },
        async readBinary(path) {
            stats.read++;
            if (stats.read === holdAt && !heldOnce) {
                heldOnce = true;
                enterHeld();
                await held;
            }
            if (hostDelay) await pause(hostDelay);
            const value = f.source.get(path);
            if (value === undefined) throw Error("missing");
            return fileSize === 1 ? Uint8Array.of(value).buffer : fileBytes.slice().buffer;
        },
        writeBinary: rejectWrite,
        mkdir: rejectWrite,
        copy: rejectWrite,
        rename: rejectWrite,
        remove: rejectWrite,
        trashLocal: rejectWrite,
    };
    function rejectWrite() {
        stats.vaultWrites++;
        throw Error("unexpected vault write in read-only benchmark");
    }
    engine.io = new api.ObsetyncMobileIO({
        vault: {
            adapter,
            createBinary: rejectWrite,
            getFiles: () => [...f.source.keys()].map((path) => ({ path, stat: { size: fileSize, mtime: 1 } })),
        },
    });
    previous = performance.now();
    interval = setInterval(() => {
        const now = performance.now(),
            delta = now - previous;
        (hidden ? hiddenIntervals : intervals).push(delta);
        previous = now;
        const m = memory();
        peak = {
            rss: Math.max(peak.rss, m.rss),
            heapUsed: Math.max(peak.heapUsed, m.heapUsed),
            external: Math.max(peak.external, m.external),
        };
    }, 100);
    const start = performance.now();
    await bounded(engine.start(), 60000, "startup");
    const startupMs = performance.now() - start;
    console.log(
        "WASM_START",
        JSON.stringify({
            variant,
            count,
            fileSize,
            tuning,
            seedMs: start - setup,
            startupMs,
            initialMemory,
            afterStartup: memory(),
        }),
    );
    await bounded(entered, 30000, "first verification reads");
    const pre = { ...stats, remaining: engine.getLocalCheck()?.remaining, confirmed: engine.hasConfirmedMatch() };
    assert.equal(pre.confirmed, false, "unfinished verification reported a match");
    gate.setVisible(false, "pagehide");
    hidden = true;
    releaseHeld();
    await bounded(gate.waitForQuiescence(), 30000, "hidden quiescence");
    const atHidden = {
        ...stats,
        remaining: engine.getLocalCheck()?.remaining,
        confirmed: engine.hasConfirmedMatch(),
        active: gate.snapshot().activeWork,
    };
    await pause(2000);
    const afterHidden = {
        ...stats,
        remaining: engine.getLocalCheck()?.remaining,
        confirmed: engine.hasConfirmedMatch(),
        active: gate.snapshot().activeWork,
    };
    assert.equal(gate.snapshot().paused, true);
    assert.equal(atHidden.active, 0);
    assert.equal(afterHidden.read, atHidden.read);
    assert.equal(afterHidden.stat, atHidden.stat);
    assert.equal(afterHidden.hashFinalize, atHidden.hashFinalize);
    assert.equal(afterHidden.remaining, atHidden.remaining);
    assert.equal(afterHidden.confirmed, false);
    hidden = false;
    previous = performance.now();
    assert(gate.setVisible(true));
    await bounded(engine.lifecycleResume ?? Promise.resolve(), 60000, "foreground resume");
    console.log("WASM_HIDDEN", JSON.stringify({ variant, pre, atHidden, afterHidden }));
    let next = performance.now() + 30000;
    const deadline = performance.now() + Math.max(30000, count * 200 + 30000);
    while (engine.getLocalCheck()?.remaining) {
        if (performance.now() > deadline) throw Error("local verification timed out");
        assert.equal(engine.getLocalCheck()?.failed, 0, "file verification failed");
        assert.equal(engine.hasConfirmedMatch(), false, "unfinished verification reported a match");
        await pause(250);
        if (performance.now() >= next) {
            console.log(
                "WASM_PROGRESS",
                JSON.stringify({
                    variant,
                    elapsedMs: performance.now() - start,
                    ...stats,
                    remaining: engine.getLocalCheck()?.remaining,
                    memory: memory(),
                }),
            );
            next = performance.now() + 30000;
        }
    }
    for (let i = 0; i < 100 && engine.isBusy(); i++) await pause(20);
    const elapsedMs = performance.now() - start,
        cold = await f.cold(),
        snapshot = engine.getLocalCheck();
    const result = {
        variant,
        count,
        fileSize,
        tuning,
        startupMs,
        elapsedMs,
        stats,
        fixtureRootHashCalls: treeState.rootHashReads - beforeRootHashReads,
        hidden: { pre, atHidden, afterHidden },
        heartbeat: {
            periodMs: 100,
            samples: intervals.length,
            p95IntervalMs: percentile(intervals, 0.95),
            maxIntervalMs: Math.max(...intervals),
            hiddenP95Ms: percentile(hiddenIntervals, 0.95),
        },
        initialMemory,
        peakMemory: peak,
        transient: api.transientMemorySnapshot(),
        managed: arbiter.snapshot(),
        remaining: snapshot?.remaining ?? 0,
        failed: snapshot?.failed ?? 0,
        confirmed: engine.hasConfirmedMatch(),
        journal: cold.journal.unsyncedCount(),
        baseMatches: cold.base.treeBaseRoot === f.server.root,
        publications: f.server.requests.length,
        objectUploads: f.server.uploadedKinds.length,
    };
    assert.equal(result.failed, 0);
    assert(result.confirmed);
    assert.equal(result.journal, 0);
    assert(result.baseMatches);
    assert.equal(result.publications, 0);
    assert.equal(stats.vaultWrites, 0, "verification attempted a vault write");
    assert.equal(result.objectUploads, 0, "verification uploaded objects");
    assert.equal(f.server.legacy, 0, "verification used legacy root publication");
    assert.equal(f.source.size, count, "synthetic vault entries changed");
    assert(
        [...f.source.values()].every((value) => value === 1),
        "synthetic vault bytes changed",
    );
    assert.equal(result.transient.capacityBytes, 32 * 1024 * 1024);
    assert(result.transient.peakUsedBytes <= result.transient.capacityBytes);
    assert.equal(result.transient.activeReservations, 0);
    assert.equal(result.transient.queuedRequests, 0);
    assert.equal(result.managed.capacityBytes, 80 * 1024 * 1024);
    assert(result.managed.peakUsedBytes <= result.managed.capacityBytes - result.managed.interactiveReserveBytes);
    assert.equal(result.managed.activeLeases, 0);
    assert.equal(result.managed.queuedRequests, 0);
    assert(stats.read >= count && stats.read <= count + 1, `unexpected file reads ${stats.read}`);
    assert.equal(stats.hashFinalize, count, "actual WASM hasher should finish once per checked file");
    console.log("WASM_RESULT", JSON.stringify(result));
} finally {
    if (interval) clearInterval(interval);
    releaseHeld();
    gate.dispose();
    await f.close();
}
