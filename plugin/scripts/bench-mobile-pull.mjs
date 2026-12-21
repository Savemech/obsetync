// Run from the repository root. Delays model host calls, not actual iOS timing.
// Compare revisions by running this same script in two isolated source copies.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { resolve } from "node:path";

const require = createRequire(resolve("plugin/package.json"));
const { build } = require("esbuild");
const { blake3 } = require("@noble/hashes/blake3.js");
const { outputFiles } = await build({
    stdin: { resolveDir: resolve("plugin/src"), contents: `
        export { fixture, pathAt, rows } from "./engine-root-test-fixture";
        export { resourceProfilesFor } from "./resource-governor";
        export { configureHashTuning } from "./hash-runtime";
        export { configureTransientMemory, transientMemorySnapshot } from "./transient-memory";
        export { ObsetyncMobileIO } from "./platform";
        export { ObsetyncApi } from "./api";
        export { JOURNAL_STORE_PATH } from "./journal";
        export { PullEchoTracker } from "./pull-echo";
        export { TFile } from "obsidian";
    ` },
    platform: "node", bundle: true, format: "esm", write: false,
    plugins: [{ name: "mock-obsidian", setup(b) {
        b.onResolve({ filter: /^obsidian$/ }, () => ({ path: "obsidian", namespace: "mock" }));
        b.onLoad({ filter: /.*/, namespace: "mock" }, () => ({ contents: `
            export class Notice {} export class TFile {} export class TAbstractFile {}
            export function requestUrl() { throw Error("offline"); } export const Platform = {};
        ` }));
    } }],
});
const api = await import("data:text/javascript;base64," + Buffer.from(outputFiles[0].text).toString("base64"));
const hash = data => Buffer.from(blake3(data)).toString("hex");
const profiles = api.resourceProfilesFor({
    runtime: "mobile", os: "ios", architecture: "arm64", hardwareConcurrency: 4, simdAvailable: true,
}).profiles;
const count = 128, size = 4096;
const ioDelayMs = Number(process.env.OBSETYNC_BENCH_IO_DELAY_MS ?? 0);
assert(Number.isInteger(ioDelayMs) && ioDelayMs >= 0 && ioDelayMs <= 10);
const hostDelayMs = Number(process.env.OBSETYNC_BENCH_HOST_DELAY_MS ?? 0);
assert(Number.isInteger(hostDelayMs) && hostDelayMs >= 0 && hostDelayMs <= 10);
const hostTurn = () => hostDelayMs ? new Promise(resolve => setTimeout(resolve, hostDelayMs)) : Promise.resolve();
const conservative = profiles.find(p => p.name === "conservative").tuning;
const selected = process.env.OBSETYNC_BENCH_APPLY;
assert(!selected || ["1", "2", "4", "8"].includes(selected));
const cases = (selected ? [Number(selected)] : [1, 2, 4, 8])
    .map(applyConcurrency => ({ tuning: { ...conservative, applyConcurrency }, echo: true }));
for (const { tuning, echo, delay = 0 } of cases) {
    api.configureHashTuning(tuning);
    api.configureTransientMemory(tuning);
    const f = await api.fixture(0);
    try {
        const boundary = f.storage.onBoundary;
        f.storage.onBoundary = async event => {
            await boundary?.(event);
            if (ioDelayMs && event.phase === "before" && event.path.startsWith(api.JOURNAL_STORE_PATH + "/") &&
                (event.method === "write" || event.method === "read")) {
                await new Promise(resolve => setTimeout(resolve, ioDelayMs));
            }
        };
        const { engine } = await f.create("mobile", { autoSync: false });
        let clock = 0;
        // Time here controls only the expectation tracker. No wall-clock delay.
        engine.pullEchoes = new api.PullEchoTracker(60000, () => clock);
        const create = engine.eventRefs.find(r => r.event === "create").callback;
        const files = new Map(), trash = new Map(), contents = new Map(), callbacks = [];
        const folders = new Set(["Notes", ".obsidian", ".obsidian/plugins", ".obsidian/plugins/obsetync"]);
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
        engine.io = new api.ObsetyncMobileIO({ vault: {
            async createBinary(path, bytes) {
                await hostTurn();
                if (files.has(path)) throw new Error("file already exists");
                stats.writes++;
                files.set(path, bytes.slice(0));
                if (echo && !delay) callbacks.push(fire(path));
                return { path };
            },
            adapter: {
            async stat(path) {
                await hostTurn();
                if (folders.has(path)) { stats.dirStat++; return { type: "folder" }; }
                stats.fileStat++;
                return files.has(path) ? { type: "file", size: files.get(path).byteLength, mtime: 3 } : null;
            },
            async exists(path) { await hostTurn(); return files.has(path) || folders.has(path); },
            async mkdir(path) { await hostTurn(); folders.add(path); },
            async list(path) {
                await hostTurn();
                if (!folders.has(path)) throw new Error("directory missing");
                const prefix = `${path}/`;
                return { files: [...files.keys()].filter(p => p.startsWith(prefix)),
                    folders: [...folders].filter(p => p.startsWith(prefix)) };
            },
            async rename(from, to) {
                await hostTurn();
                if (!files.has(from)) throw new Error("source missing");
                if (files.has(to) || folders.has(to)) throw new Error("destination exists");
                files.set(to, files.get(from)); files.delete(from);
            },
            async copy(from, to) {
                await hostTurn();
                if (!files.has(from)) throw new Error("source missing");
                if (files.has(to) || folders.has(to)) throw new Error("destination exists");
                files.set(to, files.get(from).slice(0));
            },
            async remove(path) { await hostTurn(); if (!files.delete(path)) throw new Error("file missing"); },
            async writeBinary(path, bytes) {
                await hostTurn();
                stats.writes++;
                files.set(path, bytes.slice(0));
                if (echo && !delay) callbacks.push(fire(path));
            },
            async readBinary(path) { await hostTurn(); stats.reads++; return files.get(path).slice(0); },
            async trashLocal(path) {
                await hostTurn();
                if (!files.has(path)) throw new Error("file missing");
                trash.set(path, files.get(path)); files.delete(path);
            },
            async process(path, update) {
                await hostTurn();
                const bytes = files.get(path);
                if (!bytes) throw new Error("file missing");
                const text = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
                const updated = update(text);
                files.set(path, new TextEncoder().encode(updated).buffer);
                return updated;
            },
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
        const startedAt = performance.now();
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
        console.log("ADAPTER", JSON.stringify({ ...stats, ioDelayMs, hostDelayMs, pending, durationMs: Math.round(performance.now() - startedAt) }));
        assert.deepEqual([base.treeBaseRoot, journal.unsyncedCount(), engine.getPendingChangeCount()], [toRoot, 0, 0]);
        for (const delta of deltas) {
            assert.equal(hash(new Uint8Array(files.get(delta.path))), delta.hash);
            assert.equal(base.getEntry(delta.path).hash, delta.hash);
        }
        assert.equal(api.transientMemorySnapshot().usedBytes, 0);
    } finally { await f.close(); }
}
