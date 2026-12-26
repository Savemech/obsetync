// Synthetic iOS profiles in Node. File contents, WASM, HTTP, Rust and disk stores are real.
// node plugin/scripts/bench-mobile-first-pull.mjs --binary /path/to/sync-server [--count 33807] [--events dispatch|wait] [--paths short|long]
// [--payload tiny|mixed] [--profile recovery|conservative|balanced|adaptive] [--batch-files 32|64|128|256]
// [--initial empty|preloaded|preview|inline|approved] [--delay none|http|adapter|vault|burst|contention] [--priority server|newest] [--probe-polls 0..128]
import assert from "node:assert/strict";
import { open } from "node:fs/promises";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { adaptiveProfile, bundleClient, cleanupClientDirectories, connectDevice, loadWasm, temporaryDirectory } from "./lib/native-client.mjs";
import { longNotePath, shortNotePath, noteBytes, publishNotes } from "./lib/synthetic-vault.mjs";
import { startNativeRootServer } from "./lib/native-root-server.mjs";

const args = process.argv.slice(2), opts = new Map();
for (let i = 0; i < args.length; i += 2) {
    const key = args[i].slice(2);
    assert(args[i].startsWith("--") && args[i + 1] &&
        ["count", "binary", "wasm-dir", "timeout-ms", "events", "paths",
            "payload", "profile", "batch-files", "initial", "probe-polls", "priority", "delay"].includes(key) && !opts.has(key), "invalid option");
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
assert(["recovery", "conservative", "balanced", "adaptive"].includes(profileName));
assert(profileName !== "adaptive" || batchFiles === undefined, "Adaptive runs use the governor's batch size");
assert(batchFiles === undefined || [32, 64, 128, 256].includes(batchFiles));
assert(["empty", "preloaded", "preview", "inline", "approved"].includes(initial));
const delay = opts.get("delay") ?? "none";
assert(["none", "http", "adapter", "vault", "burst", "contention"].includes(delay));
assert(Number.isInteger(probePolls) && probePolls >= 0 && probePolls <= 128);
assert(["server", "newest"].includes(priority));
const vault = "synthetic-first-pull";
const paths = opts.get("paths") ?? "short";
assert(["short", "long"].includes(paths));
const path = paths === "long" ? longNotePath : shortNotePath;
const payload = opts.get("payload") ?? "tiny";
assert(["tiny", "mixed"].includes(payload));
const shiftingLoad = delay === "burst" || delay === "contention";
if (shiftingLoad) assert(payload === "tiny" && initial === "empty" && count >= 512 &&
    (batchFiles === undefined || [64, 128].includes(batchFiles)) && profileName === "conservative",
    "Use tiny, empty, conservative pulls or fixed-width synthetic controls");
if (["preview", "inline"].includes(initial)) assert(paths === "long" && payload === "tiny", "preview uses tiny notes with distinct timestamps");
if (initial === "approved") assert(paths === "long", "approved preview requires distinct timestamps");
// Every 16th mixed file exceeds 64 KiB, including the first one.
const previewIndex = payload === "mixed" && (count - 1) % 16 === 0 ? count - 2 : count - 1;
function data(i) {
    if (payload === "tiny") return noteBytes(i);
    // In each 16-file block: one 192 KiB, three 8 KiB, twelve 1 KiB. All below the chunked path.
    const bytes = new Uint8Array((i % 16 === 0 ? 192 : i % 4 === 0 ? 8 : 1) * 1024).fill(97);
    bytes.set(noteBytes(i));
    return bytes;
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

// Read-only preview on this fixture of tiny notes. Inline mode requires a complete
// ordered metadata pass before any writes. Skip a partial pass and reject a changed snapshot.
function previewScan(api, wasm, head) {
    let cursor = null, latest, seen = 0;
    return async (page, requestedCursor) => {
        assert.deepEqual(requestedCursor, cursor);
        assert(page && page.fromRoot === "0".repeat(64) && page.toRoot === head && page.deltas.length);
        for (const delta of page.deltas) {
            assert(++seen <= count && delta.action === "added" && Number.isSafeInteger(delta.mtime_ms));
            if (!latest || delta.mtime_ms > latest.mtime_ms) latest = delta;
        }
        cursor = page.nextCursor;
        if (cursor) return false;
        assert.equal(seen, count);
        assert.equal(latest.path, path(count - 1));
        assert(latest.size <= 1024);
        const bytes = await api.getContent(latest.hash);
        assert.equal(wasm.wasm_hash(bytes), latest.hash);
        assert.deepEqual(bytes, data(count - 1));
        const root = await api.getRoot(vault);
        assert.equal(wasm.wasm_root_hash_from_bytes(root), head);
        assert.equal(wasm.wasm_root_count_from_bytes(root), count);
        return true;
    };
}

const apis = [];
let client, server, engine, base, journal, tree, gate, interval, adaptive;
let phase = "setup";
const originalConsole = { log: console.log, warn: console.warn, error: console.error };
try {
    client = await bundleClient("mobile");
    const wasm = await loadWasm(opts.get("wasm-dir"), "sync_core_simd");
    const environment = {
        runtime: "mobile", os: "ios", architecture: "arm64", hardwareConcurrency: 4, simdAvailable: true,
    };
    const arbiter = new client.SyncMemoryArbiter({ capacityBytes: 80 * 1024 * 1024, interactiveReserveBytes: 8 * 1024 * 1024 });
    if (profileName === "adaptive") adaptive = adaptiveProfile(client, environment, arbiter);
    else {
        const profile = client.resourceProfilesFor(environment).profiles.find(p => p.name === profileName);
        const selected = client.configureHashTuning({ ...profile.tuning, maxBatchFiles: batchFiles ?? profile.tuning.maxBatchFiles });
        client.configureTransientMemory(selected, arbiter);
    }
    const tuning = client.getHashTuning();
    server = await startNativeRootServer({ binaryPath: resolve(opts.get("binary")) });
    globalThis.__nativeRootRequestUrl = server.requestUrl;
    console.log = console.warn = console.error = () => {};
    phase = "seed";
    const device = (name, saved) => connectDevice(client, server, apis, vault, "mobile", name, saved);
    const writer = await device("SeedDevice");
    const head = await publishNotes(wasm, writer.api, writer.identity, count, path, data);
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
    let preview, previewIndexedMs, partialPass = false;
    let pullStart, firstFileMs, firstIndexedMs, lastPathIndexedMs, callbackError, creates = 0, echoes = 0;
    let peakCallbacks = 0, callbacks = 0;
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
        if (initial === "approved" && id === previewIndex) previewIndexedMs = performance.now() - pullStart;
        // Exercise both an event dispatched before the write returns and a host
        // which awaits every listener. The engine must join the former itself.
        const callback = host.callback("create", item).then(() => { echoes++; });
        peakCallbacks = Math.max(peakCallbacks, ++callbacks - echoes);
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
        // Model an iOS host with no measured UI or memory pressure. Explicit
        // fixed batch sizes keep the original experiment reproducible.
        if (batchFiles === undefined) engine.setIosFirstPullGuard(adaptive?.ready ?? (() => true), adaptive?.canPairVerification);
        if (initial === "approved" && !base.treeBaseRoot) {
            host.app.vault.getRoot = () => ({ children: host.files.values() });
            engine.offerFirstNote(head, () => true, note => {
                if (!note) { if (preview) preview.closed = true; return; }
                preview = { elapsedMs: performance.now() - pullStart, closed: false,
                    valid: note.root === head && note.path === path(previewIndex) &&
                        note.text === new TextDecoder().decode(data(previewIndex)) && !engine.hasConfirmedMatch() };
            });
        }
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
        assert.equal(callbacks, echoes);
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
    // Artificial delays only during first receive and clean resume. Calls may still overlap.
    let delayedCalls = 0;
    function slow(object, method, ms) {
        const original = object[method].bind(object);
        object[method] = async (...args) => {
            if (phase === "initial pull" || phase === "clean resume") {
                delayedCalls++;
                await new Promise(resolve => setTimeout(resolve, ms));
            }
            return original(...args);
        };
    }
    if (delay === "http") slow(globalThis, "__nativeRootRequestUrl", 120);
    let activeCreates = 0, peakCreates = 0;
    const batches = [];
    if (shiftingLoad) {
        // Change pressure by create ordinal. The real receiver still decides how to batch.
        let active, admitted = 0;
        const loadAt = n => n < count / 4 ? "normal" : n < count * 3 / 4 ? "overloaded" : "restored";
        const get = receiver.api.getObjectsOwned.bind(receiver.api);
        receiver.api.getObjectsOwned = async (kind, hashes, ...args) => {
            if (kind !== 0 /* BulkObjectKind.Content */ || phase !== "initial pull") return get(kind, hashes, ...args);
            assert(!active || active.checkpointMs !== undefined);
            if (active) active.decision = engine.describeIosFirstPull?.();
            const load = loadAt(creates);
            active = { load, files: hashes.length, filesBefore: creates, startMs: performance.now() - pullStart,
                burstDelayMs: hashes.length > 64 ? 62 : 6,
                overloadedCreates: 0, contendedCreates: 0, peakCreates: 0, requestDelayMs: 30 };
            const batch = active;
            batches.push(batch);
            await new Promise(resolve => setTimeout(resolve, batch.requestDelayMs));
            const result = await get(kind, hashes, ...args);
            batch.downloadMs = performance.now() - pullStart - batch.startMs;
            return result;
        };
        const create = host.app.vault.createBinary;
        host.app.vault.createBinary = async (...args) => {
            if (phase !== "initial pull") return create(...args);
            const overloaded = loadAt(admitted++) === "overloaded";
            const concurrent = ++activeCreates;
            peakCreates = Math.max(peakCreates, concurrent);
            active.peakCreates = Math.max(active.peakCreates, concurrent);
            if (overloaded) active.overloadedCreates++;
            const contended = delay === "contention" && overloaded && concurrent > 4;
            if (contended) active.contendedCreates++;
            const ms = delay === "contention" ? (contended ? 60 : 6) :
                overloaded ? active.burstDelayMs : 0;
            try {
                if (ms) {
                    delayedCalls++;
                    await new Promise(resolve => setTimeout(resolve, ms));
                }
                return await create(...args);
            } finally {
                activeCreates--;
            }
        };
        const checkpoint = base.checkpoint.bind(base);
        base.checkpoint = async (...args) => {
            const started = performance.now();
            const result = await checkpoint(...args);
            if (active && active.checkpointMs === undefined && creates > active.filesBefore) {
                active.checkpointMs = performance.now() - started;
                active.elapsedMs = performance.now() - pullStart - active.startMs;
                active.filesWritten = creates - active.filesBefore;
                active.echoesAfter = echoes;
                active.filesPerSecond = active.filesWritten * 1000 / active.elapsedMs;
            }
            return result;
        };
    }
    if (delay === "adapter" || delay === "vault") {
        for (const op of ["exists", "stat", "read", "write", "readBinary", "writeBinary", "mkdir", "rename", "remove"])
            slow(adapter, op, 3);
        slow(host.app.vault, "createBinary", 3);
        // Model serialization of Vault operations only. The lower-level adapter,
        // dispatched change listeners and journal can still make progress.
        const create = host.app.vault.createBinary;
        let tail = Promise.resolve();
        host.app.vault.createBinary = (...args) => {
            const run = async () => {
                peakCreates = Math.max(peakCreates, ++activeCreates);
                try { return await create(...args); }
                finally { activeCreates--; }
            };
            if (delay === "adapter") return run();
            const call = tail.then(run);
            tail = call.then(() => {}, () => {});
            return call;
        };
    }
    let activeNoteReads = 0, peakNoteReads = 0;
    if (adaptive) {
        const read = adapter.readBinary.bind(adapter);
        adapter.readBinary = async (target, ...args) => {
            if (phase !== "initial pull" || !target.endsWith(".md")) return read(target, ...args);
            peakNoteReads = Math.max(peakNoteReads, ++activeNoteReads);
            try { return await read(target, ...args); }
            finally { activeNoteReads--; }
        };
    }
    if (initial === "preview" || initial === "inline" || initial === "approved") {
        const api = receiver.api, observe = previewScan(api, wasm, head);
        const read = api.getDiffPage.bind(api), network = server.snapshot(), started = performance.now();
        let first = true;
        api.getDiffPage = async (...args) => {
            const page = await read(...args);
            // Capacity checks can finish after a prefix. Never call its newest note globally newest.
            if (initial !== "preview" && (creates || (!first && !args[3]))) {
                partialPass = true;
                api.getDiffPage = read;
                return page;
            }
            first = false;
            if (initial === "approved") {
                // Leave selection and transport to the actual plugin. Observe only
                // whether capacity preflight reached the end of the snapshot.
                if (!page.nextCursor) api.getDiffPage = read;
                return page;
            }
            const extra = initial === "inline" ? server.snapshot() : network;
            if (await observe(page, args[3])) {
                assert(!base.entryCount() && !host.files.size && !engine.hasConfirmedMatch());
                preview = { elapsedMs: performance.now() - (initial === "inline" ? pullStart : started),
                    ...traffic(extra, server.snapshot()) };
                api.getDiffPage = read;
            }
            return page;
        };
        if (initial === "preview") {
            let cursor = null;
            do { cursor = (await api.getDiffPage(vault, "0".repeat(64), head, cursor)).nextCursor; } while (cursor);
        }
    }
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
    const firstCpu = process.cpuUsage(cpuStart), delayedFirst = delayedCalls;
    const firstGovernor = adaptive?.summary();
    if (firstGovernor) firstGovernor.peakNoteReads = peakNoteReads;
    phase = "verify first pull";
    if (initial === "approved") {
        if (partialPass || previewIndex < 0) assert.equal(preview, undefined, "ineligible preview");
        else assert(preview?.valid && preview.closed && preview.elapsedMs < previewIndexedMs,
            "Expected a verified server copy before the newest eligible file was created, then dismissal");
    }
    if (initial === "preview" || initial === "inline") {
        if (partialPass) assert(initial === "inline" && !preview);
        else assert(preview?.elapsedMs > 0);
        if (initial === "inline" && preview) assert(preview.elapsedMs < firstIndexedMs && preview.requests === 2);
    }
    if (delay !== "none") assert(delayedCalls > 0);
    if (shiftingLoad) {
        batches.at(-1).decision = engine.describeIosFirstPull?.();
        assert(peakCreates <= tuning.applyConcurrency && batches.every(b => b.files <= 128));
        if (batchFiles === undefined) assert(peakCallbacks <= 64 && batches[0].files === 64);
        assert.deepEqual([...new Set(batches.map(batch => batch.load))], ["normal", "overloaded", "restored"]);
        assert(batches.every(batch => batch.checkpointMs !== undefined && batch.filesWritten > 0));
        assert.equal(batches.reduce((sum, batch) => sum + batch.filesWritten, 0), count);
        assert.equal(batches.reduce((sum, batch) => sum + batch.overloadedCreates, 0), Math.ceil(count * 3 / 4) - Math.ceil(count / 4));
    }
    assert.equal(activeCreates, 0);
    if (expectedCreates && delay === "vault") assert.equal(peakCreates, 1);
    if (expectedCreates && delay === "adapter") assert(peakCreates >= 1 && peakCreates <= tuning.applyConcurrency);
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
        if (initial === "approved") {
            assert.equal(afterPoll.requests - network.requests, 1, "idle poll must only check the current snapshot");
            assert.equal(current.clientState.writeBytes, previous.clientState.writeBytes, "idle poll rewrote client state");
            assert.deepEqual(current.vaultSource, previous.vaultSource, "idle poll touched vault files");
        }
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

    // A real visibility transition on the same live engine also reconciles server objects.
    async function cleanResume(delay, lanes = 1) {
        phase = "clean resume";
        gate.setVisible(false, "pagehide");
        await gate.waitForQuiescence();
        assert(gate.snapshot().paused);
        const previous = totals(host), network = server.snapshot(), cpu = process.cpuUsage(), started = performance.now();
        let checkedContents = 0, peakChecks = 0;
        const check = receiver.api.checkContent.bind(receiver.api);
        receiver.api.checkContent = async (hashes, ...args) => {
            checkedContents += hashes.length;
            if (lanes === 1) {
                peakChecks = 1;
                return check(hashes, ...args);
            }
            // Only split this fixture's <=1000-item reconciliation group. Keep the
            // real codec, presence queries, checks on missing hashes and repair path.
            const limits = await receiver.api.getBulkLimits();
            assert(limits?.maxObjects === 256 && limits.maxBytes >= 9 + 256 * 32);
            assert(hashes.length <= lanes * 256 && lanes <= tuning.networkConcurrency);
            const work = [];
            for (let i = 0; i < hashes.length; i += 256) work.push(check(hashes.slice(i, i + 256), ...args));
            peakChecks = Math.max(peakChecks, work.length);
            return (await Promise.allSettled(work)).flatMap(item => {
                if (item.status === "rejected") throw item.reason;
                return item.value;
            });
        };
        assert(gate.setVisible(true) && engine.lifecycleResume);
        assert.equal(gate.setVisible(true), false);
        await engine.lifecycleResume;
        receiver.api.checkContent = check;
        await base.drainMaintenance();
        const elapsedMs = performance.now() - started, cpuTime = process.cpuUsage(cpu);
        const result = engine.getLastRepairSummary()?.result;
        assert(result && !result.skipped && result.bytes === 0 && result.deferred === 0);
        assert.equal(checkedContents, count);
        assert(!engine.isBusy() && !engine.getLastError() && engine.hasConfirmedMatch());
        assert(base.treeBaseRoot === head && journal.unsyncedCount() === 0 && !engine.getPendingChangeCount());
        const current = totals(host);
        assert.deepEqual(current.vaultSource, previous.vaultSource);
        return { delay, lanes, peakChecks, elapsedMs, cpu: cpuTime, ...traffic(network, server.snapshot()),
            writeBytes: current.clientState.writeBytes - previous.clientState.writeBytes,
            writes: ["write", "writeBinary", "appendBinary"].reduce((n, k) =>
                n + current.clientState[k] - previous.clientState[k], 0),
            indexChunks: wasm.wasm_tree_chunk_hashes(tree).length, checkedContents, uploadedBytes: result.bytes };
    }

    const resumes = [];
    if (probePolls === 128 && delay === "none") {
        const lanes = tuning.networkConcurrency >= 4 ? [1, 4] : [1];
        // Counterbalance the two schedules across the four large comparison arms.
        if (initial === "inline" || tuning.maxBatchFiles === 128) lanes.reverse();
        for (const mode of ["none", "http"]) {
            if (mode === "http") slow(globalThis, "__nativeRootRequestUrl", 120);
            for (const width of lanes) resumes.push(await cleanResume(mode, width));
            lanes.reverse();
        }
        for (const trial of resumes) {
            assert.equal(trial.requests, resumes[0].requests);
            assert.equal(trial.requestBytes, resumes[0].requestBytes);
            assert.equal(trial.responseBytes, resumes[0].responseBytes);
            assert.equal(trial.peakChecks, Math.min(trial.lanes, Math.ceil(count / 256)));
        }
        assert.equal(delayedCalls, resumes[0].requests * lanes.length);
    } else if (probePolls) resumes.push(await cleanResume(delay));

    gap.sort((a, b) => a - b);
    process.stdout.write(JSON.stringify({
        count, events, paths, payload, delay, ...(shiftingLoad && { batches }), delayedFirst, delayedCalls, peakCreates, storesBefore, storesAfter, profile: tuning, firstGovernor, wasm: "SIMD",
        firstFileMs, firstMs, reopenMs, coldMs, creates, echoes, peakCallbacks, initial, priority, preloadMs, preview, partialPass,
        firstIndexedMs, lastPathIndexedMs, previewIndexedMs, pullTraffic: traffic(before, after), coldTraffic,
        firstCpu, coldCpu, nativeBeforeCold, nativeAfterCold, polls, resumes,
        pullMs: pull.durationMs, overlappingPhasesMs: pull.phases, bytesTransferred: pull.bytesTransferred,
        nativeBefore, nativeAfterPull, heartbeatDuringPull: { periodMs: 16, samples: gap.length,
            p95Ms: gap[Math.ceil(gap.length * .95) - 1] ?? null, maxMs: gap.at(-1) ?? null },
        sampledPeakMemoryDuringPull: mem, managed, transient, pullRequests: after.requests - before.requests,
        contentsVerifiedTwice: count, headMatched: true, journalEmpty: true,
        limitations: ["Node shell with simulated create events. Synthetic delays are not an iOS bridge.",
            ...(shiftingLoad ? ["The middle half of creates has artificial pressure. Batch timing starts at the content request.",
                "Fixed widths bypass adaptive admission. Measurements and confirmed file counts are independent of timing thresholds."] : []),
            "Preload excludes export and transport. Timings start after client preparation. CPU microseconds are not energy.",
            "Unchanged polls run back to back with warm HTTP, without plugin UI or operation checkpoint.",
            "Known fixture head. Inline preview overlaps the initial pull; only its two extra requests are listed in preview.",
            "New client and stores in the same process, no forced termination",
            "Exclusive file creations counted separately from adapter writes",
            "No concurrent edits, process suspension or real background timers"],
    }) + "\n");
} catch (error) {
    const line = /bench-mobile-first-pull\.mjs:(\d+)/.exec(error.stack)?.[1];
    process.stderr.write(JSON.stringify({ phase, error: error.name, code: error.code, line }) + "\n");
    process.exitCode = 1;
} finally {
    clearInterval(interval);
    adaptive?.stop();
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
