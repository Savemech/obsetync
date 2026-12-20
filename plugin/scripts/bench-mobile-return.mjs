// Isolated synthetic mobile engine / real loopback Rust server experiment.
// Node shell is not Obsidian/iOS; no WebSocket; HTTP body counts exclude headers.
// node plugin/scripts/bench-mobile-return.mjs --binary PATH --wasm-dir PATH [--typing]
import assert from 'node:assert/strict';
import { open } from 'node:fs/promises';
import { performance } from 'node:perf_hooks';
import { resolve } from 'node:path';
import { bundleClient, cleanupClientDirectories, connectDevice, loadWasm, temporaryDirectory } from './lib/native-client.mjs';
import { startNativeRootServer } from './lib/native-root-server.mjs';

const args = process.argv.slice(2), opts = new Map();
const typing = args.at(-1) === '--typing';
if (typing) args.pop();
for (let i = 0; i < args.length; i += 2) {
    assert(['--binary', '--wasm-dir'].includes(args[i]) && args[i + 1] && !opts.has(args[i]));
    opts.set(args[i], resolve(args[i + 1]));
}
assert(opts.has('--binary') && opts.has('--wasm-dir'));
const pause = ms => new Promise(resolve => setTimeout(resolve, ms));
async function until(test, label, timeout = 30_000) {
    const start = performance.now();
    while (!await test()) { if (performance.now() - start > timeout) throw Error(`${label}: timeout`); await pause(20); }
}
const encoder = new TextEncoder(), path = 'Synthetic.md', initial = encoder.encode('Synthetic initial\n');
const text = i => `Synthetic generation ${i}\n` + 'abc123\n'.repeat(16);
const saves = typing ? 22 : 6, pauseMs = typing ? 520 : 100;
const final = encoder.encode(text(saves));
const round = x => Math.round(x * 100) / 100;
function counters(host, server, transport) {
    const n = host.native.snapshot(), net = server.snapshot();
    const io = n.clientState, op = io.operations;
    const writes = op.write.calls + op.writeBinary.calls + op.appendBinary.calls;
    return { clientCalls: io.calls, writes, renames: op.rename.calls, removes: op.remove.calls,
        fileReads: n.vaultSource.operations.readBinary.calls, clientReadBytes: io.readBytes, clientWriteBytes: io.writeBytes,
        httpRequests: net.syncRequests, httpRequestBytes: net.requestBytes, httpResponseBytes: net.responseBytes,
        transportAttempts: transport.attempts, injectedOfflineFailures: transport.failures };
}
const delta = (a, b) => Object.fromEntries(Object.keys(a).map(k => [k, b[k] - a[k]]));
let server, client, current, apis = [], stage = 'setup', mode = 'online', transport = { attempts: 0, failures: 0 };
const log = { ...console };
try {
    client = await bundleClient('mobile');
    const wasm = await loadWasm(opts.get('--wasm-dir'), 'sync_core_simd');
    const profile = client.resourceProfilesFor({ runtime: 'mobile', os: 'ios', architecture: 'arm64', hardwareConcurrency: 4, simdAvailable: true }).profiles.find(p => p.name === 'recovery');
    const tuning = client.configureHashTuning(profile.tuning);
    client.configureTransientMemory(tuning, new client.SyncMemoryArbiter({ capacityBytes: 80 * 1024 * 1024, interactiveReserveBytes: 8 * 1024 * 1024 }));
    globalThis.__nativeRootRequestUrl = input => {
        const task = (async () => {
            transport.attempts++;
            if (mode === 'offline') { transport.failures++; throw Error('synthetic offline'); }
            if (mode === 'slow') await pause(120);
            return server.requestUrl(input);
        })();
        for (const key of ['text', 'json', 'arrayBuffer']) Object.defineProperty(task, key, { get: () => task.then(row => row[key]) });
        return task;
    };
    console.log = console.warn = console.error = console.info = console.debug = () => {};
    const results = [];
    const modes = typing ? ['normal', 'grouped', 'normal_slow', 'grouped_slow'] : ['control', 'slow', 'offline_return', 'offline_slow'];
    for (let repetition = 1; repetition <= 3; repetition++) for (let i = 0; i < modes.length; i++) {
        const kind = modes[(i + repetition - 1) % modes.length];
        const offline = kind.startsWith('offline'), link = kind.endsWith('slow') ? 'slow' : 'online';
        stage = `${kind} ${repetition}`; mode = 'online';
        // A fresh object store even for identical edits: no previous trial can prime server deduplication.
        const vault = 'synthetic-return';
        server = await startNativeRootServer({ binaryPath: opts.get('--binary') });
        const seedDevice = await connectDevice(client, server, apis, vault, 'mobile', 'Seed');
        const mobile = await connectDevice(client, server, apis, vault, 'mobile', 'Mobile');
        const source = new wasm.WasmTree(vault, seedDevice.identity.deviceId);
        try {
            const hash = wasm.wasm_hash(initial);
            source.rebuild_from_entries_in_version(1, JSON.stringify([{ path, hash, mtime_ms: 1700000000000, size: initial.length }]));
            await seedDevice.api.putObjects([{ kind: 0, hash, data: initial }, ...wasm.wasm_tree_committed_chunk_hashes(source).map(hash => ({ kind: 2, hash, data: wasm.wasm_tree_get_chunk(source, hash) }))]);
            await seedDevice.api.putRoot(vault, source.root_bytes(), '');
        } finally { source.free(); }
        const host = await client.createNativeRootFixtureHost(await temporaryDirectory());
        let eventError;
        host.app.vault.createBinary = async (relative, bytes) => {
            const file = await open(host.adapter.getFullPath(relative), 'wx', 0o600);
            try { await file.writeFile(new Uint8Array(bytes)); } finally { await file.close(); }
            const item = await host.hydrate(relative);
            void host.callback('create', item).catch(error => { eventError = error; });
            return item;
        };
        const base = new client.ObsetyncSyncBase(host.app), journal = new client.ObsetyncJournal(host.app);
        const tree = new wasm.WasmTree(vault, mobile.identity.deviceId), gate = new client.ResourceVisibilityGate('mobile', true);
        current = { base, journal, tree, gate, engine: undefined };
        await base.load(); await journal.load(); tree.set_tree_version(1);
        const engine = current.engine = new client.ObsetyncSyncEngine(host.app, mobile.api, new client.ObsetyncMobileIO(host.app),
            base, journal, wasm, tree, vault, 3_600_000, 'sequential', () => {}, null, false, 'Mobile', false, false, [], undefined, true, null, gate, undefined, mobile.identity);
        await engine.prepareLocal(); await engine.start(); await client.waitForLocalVerification(engine, 'startup', 30_000);
        assert(!eventError); assert.equal(engine.getLastError(), null); assert.equal(journal.unsyncedCount(), 0);
        assert.deepEqual(new Uint8Array(await host.adapter.readBinary(path)), initial);
        const initialRoot = base.treeBaseRoot;
        // Isolated experiment. Keep the 750ms quiet window and every local journal write.
        const queue = engine.autoPushCoalescer;
        assert(queue.quietMs === 750 && queue.maxLatencyMs === 2000);
        if (kind.startsWith('grouped')) queue.maxLatencyMs = 5000;
        let superseded = 0;
        // Count only this diagnostic from sync.ts. Never persist debug text.
        console.debug = message => {
            if (message === '[obsetync] newer local edit queued before publication') superseded++;
        };
        const ackTimes = [], ackSnapshots = [], commit = mobile.api.commitRootOutcome.bind(mobile.api);
        mobile.api.commitRootOutcome = async (...args) => {
            const result = await commit(...args);
            if (result.status === 'accepted') {
                ackTimes.push(performance.now());
                ackSnapshots.push(counters(host, server, transport));
            }
            return result;
        };
        const before = counters(host, server, transport), start = performance.now();
        mode = offline ? 'offline' : link;
        let lastEdit;
        for (let i = 1; i <= saves; i++) {
            const file = await host.write(path, encoder.encode(text(i)));
            await host.callback('modify', file);
            lastEdit = performance.now();
            if (i < saves) await pause(pauseMs);
        }
        if (offline) {
            await until(() => transport.failures > before.injectedOfflineFailures && engine.getState() === 'error' && engine.getLifecycleSnapshot().operations.active === 0, 'offline error');
            assert.equal(engine.getState(), 'error');
            assert(journal.unsyncedCount() > 0);
            assert.deepEqual(new Uint8Array(await host.adapter.readBinary(path)), final);
            assert.equal(ackTimes.length, 0);
        }
        const expectedFailure = offline ? engine.getLastError() : null;
        if (offline) assert.equal(expectedFailure?.origin, 'push');
        const afterEdits = counters(host, server, transport), queuedBeforeAck = journal.unsyncedCount();
        assert(queuedBeforeAck > 0 && !engine.hasConfirmedMatch());
        let resumeAt = null;
        if (offline) {
            gate.setVisible(false, 'pagehide'); await gate.waitForQuiescence();
            assert.equal(gate.snapshot().paused, true);
            mode = link; resumeAt = performance.now(); assert(gate.setVisible(true));
        }
        await until(() => ackTimes.length > 0 && !engine.isBusy() && journal.unsyncedCount() === 0 && base.getHash(path) === wasm.wasm_hash(final), 'ack and final local base');
        await client.waitForLocalVerification(engine, 'verify saved edit', 30_000);
        if (!typing) assert.equal(ackTimes.length, 1);
        // getLastError is historical. Reject any new failure after the injected offline error.
        assert(ackTimes.at(-1) >= lastEdit && engine.getState() === 'idle');
        assert(engine.getLastError() === null || engine.getLastError() === expectedFailure);
        assert.equal(engine.getPendingChangeCount(), 0);
        const settledAt = performance.now(), afterAck = counters(host, server, transport);
        assert.deepEqual(new Uint8Array(await host.adapter.readBinary(path)), final);
        // Independent server read: fetch the accepted root and verify the object's bytes.
        const head = await mobile.api.getRoot(vault), root = wasm.wasm_root_hash_from_bytes(head);
        assert.equal(root, tree.root_hash_hex());
        assert.equal(root, base.treeBaseRoot);
        const page = await mobile.api.getDiffPage(vault, '0'.repeat(64), root, null);
        assert.equal(page.deltas.length, 1); assert.equal(page.deltas[0].path, path);
        const hash = wasm.wasm_hash(final); assert.equal(page.deltas[0].hash, hash);
        const objects = await mobile.api.getObjectsOwned(0, [hash]);
        try { assert.deepEqual(new Uint8Array(objects.objects.get(hash)), final); } finally { objects.release(); }
        results.push({ kind, repetition, saves, pauseMs, maxLatencyMs: queue.maxLatencyMs,
            longestAckGapMs: round(Math.max(...ackTimes.map((t, i) => t - (ackTimes[i - 1] ?? start)))),
            phases: { edits: delta(before, afterEdits), afterEditsToAck: delta(afterEdits, ackSnapshots.at(-1)), ackToSettled: delta(ackSnapshots.at(-1), afterAck) },
            ackFromStartMs: round(ackTimes[0] - start), ackAfterLastEditMs: round(ackTimes.at(-1) - lastEdit),
            ackAfterResumeMs: resumeAt === null ? null : round(ackTimes.at(-1) - resumeAt), settledMs: round(settledAt - start),
            queuedBeforeAck, superseded, retainedFailure: !!engine.getLastError(), acknowledgedCommits: ackTimes.length, finalMatchesDiskBaseAndServer: true, queuedAfter: journal.unsyncedCount() });
        if (kind === 'control') {
            // Outside timing. A page from the previous head sees the change.
            // A page from the new head stays empty even during a new local edit.
            stage = 'empty-page safety';
            const changed = await mobile.api.getDiffPage(vault, initialRoot, null, null);
            assert(initialRoot && initialRoot !== root && changed.fromRoot === initialRoot && changed.toRoot === root);
            assert(changed.deltas.length === 1 && changed.deltas[0].hash === hash);
            const clean = () => engine.hasConfirmedMatch() && base.treeBaseRoot === root && !journal.unsyncedCount();
            const check = () => mobile.api.getDiffPage(vault, root, null, null);
            const empty = p => p && p.fromRoot === root && p.toRoot === root && !p.deltas.length && !p.nextCursor;
            assert(clean() && empty(await check()) && clean());
            engine.setAutoSync(false);
            const pending = encoder.encode(text(saves + 1));
            const [reply] = await Promise.all([check(), host.write(path, pending).then(file => host.callback('modify', file))]);
            assert(empty(reply) && empty(await check()));
            assert(!clean() && !engine.hasConfirmedMatch() && journal.unsyncedCount() === 1);
            assert.equal(base.treeBaseRoot, root);
            await engine.forceSync();
            await client.waitForLocalVerification(engine, 'verify pending edit', 30_000);
            const updated = await check();
            assert(engine.hasConfirmedMatch() && base.treeBaseRoot === updated.toRoot && updated.toRoot !== root);
            assert(updated.deltas.length === 1 && updated.deltas[0].hash === wasm.wasm_hash(pending));
            assert.equal(journal.unsyncedCount(), 0);
            assert.deepEqual(new Uint8Array(await host.adapter.readBinary(path)), pending);
            const saved = await seedDevice.api.getContent(updated.deltas[0].hash);
            assert.deepEqual(saved, pending);
            results.at(-1).checkedEmptyPageDuringEdit = true;
        }
        mode = 'online'; await engine.stopAndDrain(); await Promise.all([base.closeAndDrain(), journal.closeAndDrain()]); tree.free(); gate.dispose(); current = undefined;
        mobile.api.closeDataLane(); seedDevice.api.closeDataLane();
        await server.close(); server = undefined;
    }
    Object.assign(console, log);
    console.log(JSON.stringify({ kind: typing ? 'isolated-mobile-typing' : 'isolated-mobile-return', results, repeatsPerScenario: 3,
        limitations: ['Node simulated Obsidian host, not iOS or real battery', 'HTTP only; no WebSocket', 'offline injected before requestUrl; slow adds 120ms before each HTTP call',
            'clientState adapter counts logical IO, not kernel physical bytes; transport body excludes HTTP headers', 'single file and no concurrent peer edits', 'no process crash or forced power loss'] }));
} catch (error) {
    Object.assign(console, log); console.error(JSON.stringify({ stage, error: error.name, code: error.code,
        line: /bench-mobile-return\.mjs:(\d+)/.exec(error.stack)?.[1] })); process.exitCode = 1;
} finally {
    mode = 'online';
    for (const close of [() => current?.engine?.stopAndDrain(), () => current?.base?.closeAndDrain(), () => current?.journal?.closeAndDrain(),
        () => current?.tree?.free(), () => current?.gate?.dispose(), ...apis.map(api => () => api.closeDataLane()), () => server?.close(),
        () => client?.disposeWorkScheduler(), cleanupClientDirectories]) {
        try { await close(); } catch (error) { console.error('cleanup:', error.name); process.exitCode = 1; }
    }
    delete globalThis.__nativeRootRequestUrl;
}
