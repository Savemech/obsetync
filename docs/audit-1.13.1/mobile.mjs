// Count adapter work, not time. A host either emits no callback or one create per write.
import assert from "node:assert/strict";
import { api } from "./model.mjs";
import { createRequire } from "node:module";
import { resolve } from "node:path";

const { blake3 } = createRequire(resolve("plugin/package.json"))("@noble/hashes/blake3");
const hash = data => Buffer.from(blake3(data)).toString("hex");
const profiles = api.resourceProfilesFor({
    runtime: "mobile", os: "ios", architecture: "arm64", hardwareConcurrency: 4, simdAvailable: true,
}).profiles;
const count = 128, size = 4096;
const conservative = profiles.find(p => p.name === "conservative").tuning;
const cases = profiles.flatMap(p => [false, true].map(echo => ({ tuning: p.tuning, echo })));
for (const applyConcurrency of [1, 2, 4]) cases.push({ tuning: { ...conservative, applyConcurrency }, echo: true });
for (const delay of [59000, 61000]) cases.push({ tuning: conservative, echo: true, delay });
for (const { tuning, echo, delay = 0 } of cases) {
    api.configureHashTuning(tuning);
    api.configureTransientMemory(tuning);
    const f = await api.fixture(0);
    try {
        const { engine } = await f.create("mobile", { autoSync: false });
        let clock = 0;
        // Time here controls only the expectation tracker. No wall-clock delay.
        engine.pullEchoes = new api.PullEchoTracker(60000, () => clock);
        const create = engine.eventRefs.find(r => r.event === "create").callback;
        const files = new Map(), contents = new Map(), callbacks = [];
        const fire = path => create(Object.assign(new api.TFile(), { path, stat: fileStat }));
        const stats = { name: tuning.profile, apply: tuning.applyConcurrency, echo, delay, requests: 0,
            writes: 0, fileStat: 0, dirStat: 0, reads: 0, wal: 0, journalWrites: 0, journalReads: 0, appends: 0, acks: 0 };
        const fileStat = { type: "file", size, mtime: 3 };
        const deltas = Array.from({ length: count }, (_, n) => {
            const path = "Notes/" + api.pathAt(n);
            const bytes = Buffer.alloc(size, 65); bytes.writeUInt32LE(n);
            const digest = hash(bytes);
            f.server.entries.set(path, { hash: digest, mtime: 3, size });
            contents.set(digest, bytes);
            return { action: "added", path, size, hash: digest, mtime_ms: 3 };
        });
        const root = await engine.api.getRoot(), toRoot = engine.wasm.wasm_root_hash_from_bytes(root);
        engine.wasm.wasm_hash = hash;
        engine.io = new api.ObsetyncMobileIO({ vault: { adapter: {
            async stat(path) {
                if (path === "Notes") { stats.dirStat++; return { type: "folder" }; }
                stats.fileStat++;
                return files.has(path) ? fileStat : null;
            },
            async writeBinary(path, bytes) {
                stats.writes++;
                files.set(path, bytes.slice(0));
                if (echo && !delay) callbacks.push(fire(path));
            },
            async readBinary(path) { stats.reads++; return files.get(path).slice(0); },
        } } });
        Object.assign(engine.api, {
            runtime: "mobile",
            // Exercise the real retention and work budgets, replace the actual transport.
            getObjectsOwned: api.ObsetyncApi.prototype.getObjectsOwned,
            async getObjectsInternal(_kind, hashes) {
                stats.requests++;
                return new Map(hashes.map(h => [h, Uint8Array.from(contents.get(h))]));
            },
            async supportsPagedDiff() { return true; },
            async getRootAt() { return root; },
            async getDiffPage(_vault, fromRoot) {
                return { fromRoot, toRoot, nextCursor: null, wireBytes: 32768, deltas };
            },
        });
        const start = f.storage.events.length;
        await engine.pullRemote();
        if (delay) {
            clock += delay;
            for (const path of files.keys()) callbacks.push(fire(path));
        }
        await Promise.all(callbacks);
        for (const event of f.storage.events.slice(start)) {
            const rows = api.rows(event, api.JOURNAL_STORE_PATH);
            if (rows.length) stats.wal++;
            if (event.phase === "before" && event.path.startsWith(api.JOURNAL_STORE_PATH + "/")) {
                if (event.method === "write") stats.journalWrites++;
                if (event.method === "read") stats.journalReads++;
            }
            for (const r of rows) {
                if (r.op === "append") stats.appends++;
                if (r.op === "ack") stats.acks++;
            }
        }
        const { base, journal } = await f.cold();
        const pending = journal.unsyncedCount();
        console.log("ADAPTER", JSON.stringify({ ...stats, pending }));
        const late = delay > 60000;
        const calls = echo && !late ? count : 0;
        assert.deepEqual([stats.appends, stats.acks, stats.reads], [echo ? count : 0, calls, calls]);
        assert.deepEqual([stats.requests, stats.writes, stats.fileStat, stats.dirStat],
            [Math.ceil(count / tuning.maxBatchFiles), count, 2 * count + 3 * calls, count]);
        assert.deepEqual([base.treeBaseRoot, journal.unsyncedCount(), engine.getPendingChangeCount()], [toRoot, late ? count : 0, late ? count : 0]);
        for (const delta of deltas) {
            assert.equal(hash(new Uint8Array(files.get(delta.path))), delta.hash);
            assert.equal(base.getEntry(delta.path).hash, delta.hash);
        }
        assert.equal(api.transientMemorySnapshot().usedBytes, 0);
    } finally { await f.close(); }
}
