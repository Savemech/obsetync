import { strict as assert } from "node:assert";
import { pull } from "./pull";
import { ObsetyncSyncBase } from "./sync-base";
import { MemorySegmentedIO } from "./segmented-store-test-io";
import { configureHashTuning, getHashTuning } from "./hash-runtime";
import type { FileDelta } from "./api";

const root = "e".repeat(64), zero = "0".repeat(64);
const hash = (n: number) => (n & 15).toString(16).repeat(64);
const deltas: FileDelta[] = [1, 2, 3].map(n => ({
    action: "added", path: `${n}.md`, hash: hash(n), size: 1, mtime_ms: 1_800_000_000_000 + n,
}));

class Vault {
    files = new Map<string, { bytes: Uint8Array; mtime: number }>();
    writes: string[] = [];
    beforeCreate?: (path: string) => void;
    onStat?: (path: string) => void;
    put(path: string, n: number): void { this.files.set(path, { bytes: Uint8Array.of(n), mtime: 100 }); }
    async readFile(path: string): Promise<Uint8Array> {
        const file = this.files.get(path); if (!file) throw new Error("missing");
        return file.bytes.slice();
    }
    async writeFile(path: string, bytes: Uint8Array): Promise<void> {
        this.writes.push(path); this.files.set(path, { bytes: bytes.slice(), mtime: 100 + this.writes.length });
    }
    async createFileExclusive(path: string, bytes: Uint8Array, _perf?: unknown, before?: () => Promise<void>): Promise<void> {
        this.beforeCreate?.(path);
        await before?.();
        if (this.files.has(path)) throw new Error("destination exists");
        await this.writeFile(path, bytes);
    }
    async copyFileExclusive(from: string, to: string, before?: () => Promise<void>): Promise<void> {
        await before?.(); if (this.files.has(to)) throw new Error("destination exists");
        await this.writeFile(to, await this.readFile(from));
    }
    async trashLocal(path: string): Promise<void> { this.files.delete(path); }
    async retireFile(path: string, matches: (path: string) => Promise<boolean>, replace?: () => Promise<void>): Promise<boolean> {
        if (!await matches(path)) return false;
        await this.trashLocal(path); await replace?.(); return true;
    }
    async stat(path: string): Promise<{ mtime: number; size: number } | null> {
        this.onStat?.(path);
        const f = this.files.get(path); return f ? { mtime: f.mtime, size: f.bytes.length } : null;
    }
    async exists(path: string): Promise<boolean> { return this.files.has(path); }
    async mkdir(): Promise<void> {}
    async deleteFile(path: string): Promise<void> { this.files.delete(path); }
    async listDirectory(path: string) {
        return { files: [...this.files.keys()].filter(file => file.startsWith(`${path}/`)), folders: [] };
    }
    async appendFile(path: string, bytes: Uint8Array): Promise<void> {
        const previous = await this.readFile(path);
        const joined = new Uint8Array(previous.length + bytes.length);
        joined.set(previous); joined.set(bytes, previous.length);
        await this.writeFile(path, joined);
    }
    async openMobileRangeReader(path: string) {
        return { readBorrowed: async (offset: number, length: number) =>
            this.files.get(path)!.bytes.slice(offset, offset + length), verify: async () => {}, close() {} };
    }
    getAbsolutePath(): null { return null; }
}

const wasm = {
    wasm_hash: (bytes: Uint8Array) => hash(bytes[0]),
    wasm_root_hash_from_bytes: () => root,
    wasm_root_count_from_bytes: () => 3,
    wasm_root_version_from_bytes: () => 1,
    Hasher: class { private n = 0; update(bytes: Uint8Array) { this.n = bytes[0]; }
        update_and_hash(bytes: Uint8Array) { this.update(bytes); return hash(this.n); }
        finalize() { return hash(this.n); } free() {} },
} as any;

async function fixture() {
    const adapter = new MemorySegmentedIO();
    const app = { vault: { adapter } } as any;
    const base = new ObsetyncSyncBase(app); await base.load();
    const io = new Vault(), pages: number[] = [], downloads: string[] = [];
    const api = {
        supportsPagedDiff: async () => true,
        getRootAt: async (_vault: string, requested: string) => { assert.equal(requested, root); return Uint8Array.of(42); },
        getDiffPage: async (_vault: string, from: string, target: string | null, cursor: Uint8Array | null) => {
            assert.equal(from, zero); assert.ok(target === null || target === root);
            const index = cursor ? cursor[0] : 0; pages.push(index);
            return { fromRoot: zero, toRoot: root, deltas: [deltas[index]],
                nextCursor: index < 2 ? Uint8Array.of(index + 1) : null, wireBytes: 128 };
        },
        getContent: async (value: string) => { downloads.push(value); return Uint8Array.of(parseInt(value[0], 16)); },
    } as any;
    return { app, base, io, api, pages, downloads };
}

async function run(f: Awaited<ReturnType<typeof fixture>>, base: ObsetyncSyncBase, guard: any,
    boundary: () => Promise<void> = async () => {}, window: () => Promise<void> = async () => {}): Promise<any> {
    return pull(f.api, f.io as any, base, "vault", null, wasm, null,
        undefined, undefined, guard, undefined, undefined, boundary, undefined, window);
}

function incoming(options: {
    valid?: () => boolean; onFinish?: (saved: boolean) => void; dirty?: () => boolean;
} = {}) {
    const begun: Array<[string, number]> = [], finished: boolean[] = [];
    let claimed = false;
    return {
        begun, finished,
        guard: {
            has: (path: string) => path === "3.md" && !!options.dirty?.(),
            incoming: {
                begin: (r: string, count: number) => { begun.push([r, count]); },
                take: (r: string) => {
                    assert.equal(r, root);
                    if (claimed) return undefined;
                    claimed = true;
                    return { delta: deltas[2], current: () => options.valid?.() ?? true,
                        finish: (saved: boolean) => { finished.push(saved); options.onFinish?.(saved); } };
                },
            },
        },
    };
}

async function priorityAndRestart(): Promise<void> {
    const f = await fixture(); let finished = false, fenceAfterWrite = false;
    const request = incoming({ onFinish: saved => { assert.equal(saved, true); finished = true; } });
    await assert.rejects(run(f, f.base, request.guard, async () => {
        if (f.io.writes.includes("3.md")) fenceAfterWrite = true;
        if (finished) throw new Error("synthetic renderer stop");
    }), /synthetic renderer stop/);
    assert.deepEqual(request.begun, [[root, 3]]);
    assert.equal(f.io.writes[0], "3.md", "selected far-page note was not first");
    assert.ok(fenceAfterWrite, "success preceded the echo fence");
    const cold = new ObsetyncSyncBase(f.app); await cold.load();
    assert.equal(cold.getHash("3.md"), hash(3), "success preceded durable checkpoint");
    assert.equal(cold.verifiedBaseRequired, true);
    const checkpoint = cold.diffPageCheckpoint;
    assert.equal(checkpoint, null, "priority write advanced the page cursor");
    await run(f, cold, { has: () => false });
    assert.deepEqual([1, 2, 3].map(n => f.io.files.get(`${n}.md`)?.bytes[0]), [1, 2, 3]);
    assert.equal(f.io.writes.filter(path => path === "3.md").length, 1);
    assert.equal(cold.diffPageCheckpoint?.complete, true);
}

async function refusesLocalAndRacingChanges(): Promise<void> {
    for (const race of [false, true]) {
        const f = await fixture(); let dirty = !race;
        if (!race) f.io.put("3.md", 9);
        else f.io.beforeCreate = path => {
            if (path === "3.md" && !dirty) { f.io.put(path, 9); dirty = true; }
        };
        const request = incoming({ dirty: () => dirty });
        await run(f, f.base, request.guard);
        assert.equal(f.io.files.get("3.md")?.bytes[0], 9, "local bytes were overwritten");
        assert.ok(!request.finished.includes(true), "local conflict was reported saved");
        assert.equal(f.base.getHash("3.md"), null);
    }
}

async function staleAndCancellation(): Promise<void> {
    for (const invalidateDuringCreate of [false, true]) {
        const f = await fixture(); let valid = invalidateDuringCreate;
        if (invalidateDuringCreate) f.io.beforeCreate = path => { if (path === "3.md") valid = false; };
        const request = incoming({ valid: () => valid });
        await run(f, f.base, request.guard);
        assert.deepEqual(f.io.writes, ["1.md", "2.md", "3.md"], "stale request changed ordinary ordering");
        assert.ok(!request.finished.includes(true), "stale selection was reported saved");
        assert.equal(f.base.diffPageCheckpoint?.complete, true);
    }
}

async function tapDuringBatch(): Promise<void> {
    const tuning = getHashTuning();
    configureHashTuning({ ...tuning, applyConcurrency: 1 });
    try {
        for (const stage of ["prepare", "transfer", "write"]) {
            const f = await fixture(), request = incoming();
            let ready = false, owned = 0;
            f.api.getDiffPage = async () => ({ fromRoot: zero, toRoot: root, deltas, nextCursor: null, wireBytes: 300 });
            if (stage === "prepare") f.io.onStat = () => { ready = true; };
            if (stage === "write") f.io.beforeCreate = () => { ready = true; };
            f.api.getObjectsOwned = async (_kind: number, hashes: string[]) => {
                if (stage === "transfer") ready = true;
                assert.equal(++owned, 1, "nested download held the previous batch lease");
                const objects = new Map(hashes.map(h => [h, Uint8Array.of(parseInt(h[0], 16))]));
                return { objects, release: () => { objects.clear(); owned--; } };
            };
            const original = request.guard.incoming;
            const result = await run(f, f.base, {
                ...request.guard, incoming: { ...original, pending: () => ready && !request.finished.length,
                    take: (r: string) => ready ? original.take(r) : undefined },
            });
            assert.deepEqual(request.finished, [true], stage);
            assert.equal(owned, 0);
            assert.deepEqual(f.io.writes, stage === "write" ? ["1.md", "3.md", "2.md"] : ["3.md", "1.md", "2.md"]);
            assert.deepEqual([result.applied, result.downloaded, result.deferredCount], [3, 3, 0]);
            assert.equal(f.base.diffPageCheckpoint?.complete, true);
        }
    } finally { configureHashTuning(tuning); }
}

async function completeV2Snapshot(): Promise<void> {
    const f = await fixture();
    const originalVersion = wasm.wasm_root_version_from_bytes;
    wasm.wasm_root_version_from_bytes = () => 2;
    f.api.getDiffPage = async (_vault: string, from: string, target: string | null, cursor: Uint8Array | null) => {
        assert.equal(from, zero); assert.ok(target === null || target === root);
        const index = cursor ? 1 : 0; f.pages.push(index);
        return { fromRoot: zero, toRoot: root, deltas: index ? [deltas[2]] : deltas.slice(0, 2),
            nextCursor: index ? null : Uint8Array.of(1), wireBytes: 128 };
    };
    let fence = 0, fenceAtFinish = 0;
    const request = incoming({ onFinish: saved => { if (saved) fenceAtFinish = fence; } });
    try {
        const result = await run(f, f.base, request.guard, async () => { if (f.io.writes.includes("3.md")) fence++; });
        assert.deepEqual(request.begun, [[root, 3]]);
        assert.deepEqual(request.finished, [true]);
        assert.ok(fenceAtFinish > 0);
        assert.equal(f.io.writes[0], "3.md");
        assert.deepEqual([...f.io.writes].sort(), ["1.md", "2.md", "3.md"]);
        assert.deepEqual([...f.downloads].sort(), [hash(1), hash(2), hash(3)]);
        assert.deepEqual([result.applied, result.downloaded, result.deferredCount], [3, 3, 0]);
        assert.deepEqual([f.base.diffPageCheckpoint?.recordsSeen, f.base.diffPageCheckpoint?.filesApplied,
            f.base.diffPageCheckpoint?.downloaded, f.base.diffPageCheckpoint?.bytesDownloaded], [3, 3, 3, 3]);
        assert.equal(f.base.diffPageCheckpoint?.complete, true);
        assert.deepEqual([1, 2, 3].map(n => f.io.files.get(`${n}.md`)?.bytes[0]), [1, 2, 3]);
    } finally { wasm.wasm_root_version_from_bytes = originalVersion; }
}

async function editBetweenQualificationAndPrepare(): Promise<void> {
    const f = await fixture(); let stats = 0, dirty = false;
    f.io.onStat = path => {
        if (path === "3.md" && ++stats === 2) f.io.put(path, 9);
    };
    const request = incoming({ dirty: () => dirty, onFinish: () => { dirty = true; } });
    await run(f, f.base, request.guard);
    assert.ok(stats >= 2);
    assert.deepEqual(request.finished, [false]);
    assert.equal(f.io.files.get("3.md")?.bytes[0], 9);
    assert.equal(f.base.getHash("3.md"), null);
    assert.ok(!f.io.writes.includes("3.md"));
}

async function interactiveEditBeforeEchoFence(): Promise<void> {
    const f = await fixture(); let dirty = false;
    const request = incoming({ dirty: () => dirty });
    await run(f, f.base, request.guard, async () => {}, async () => {
        if (!dirty && f.io.writes.includes("3.md")) { f.io.put("3.md", 9); dirty = true; }
    });
    assert.deepEqual(request.finished, [false]);
    assert.equal(f.io.files.get("3.md")?.bytes[0], 9);
    assert.equal(f.base.getHash("3.md"), null);
    assert.equal(f.base.diffPageCheckpoint, null, "page containing a dirty file must be replayed");
}

async function editedAfterFinish(): Promise<void> {
    const f = await fixture();
    const candidates: string[] = [];
    let dirty = false;
    const request = incoming({ dirty: () => dirty, onFinish: saved => {
        assert.equal(saved, true);
        f.io.put("3.md", 9);
        dirty = true;
    } });
    const result = await run(f, f.base, {
        ...request.guard, firstSyncCandidate: (d: { path: string }) => candidates.push(d.path),
    });
    assert.equal(f.io.files.get("3.md")?.bytes[0], 9);
    assert.equal(f.base.getHash("3.md"), hash(3));
    assert.equal(result.localDeferredCount, 1);
    assert.equal(f.base.diffPageCheckpoint, null);
    assert.deepEqual(candidates, ["3.md"]);
}

async function qualificationErrorsFailClosed(): Promise<void> {
    for (const kind of ["stat", "guard"] as const) {
        const f = await fixture();
        const request = incoming();
        if (kind === "stat") f.io.onStat = path => { if (path === "3.md") throw new Error("synthetic stat error"); };
        else {
            let taken = false;
            const take = request.guard.incoming.take;
            request.guard.incoming.take = r => { const claim = take(r); taken = !!claim; return claim; };
            request.guard.has = () => { if (taken) throw new Error("synthetic guard error"); return false; };
        }
        if (kind === "guard") await assert.rejects(run(f, f.base, request.guard), /synthetic guard error/);
        else {
            const result = await run(f, f.base, request.guard);
            assert.equal(result.deferredCount, 1, "an unreadable selection must stay pending");
            assert.deepEqual(f.io.writes, ["1.md", "2.md"], "an optional read must not stop unrelated work");
        }
        assert.deepEqual(request.finished, [false]);
        assert.ok(!f.io.writes.includes("3.md"));
        const cold = new ObsetyncSyncBase(f.app); await cold.load();
        assert.equal(cold.getHash("3.md"), null);
        assert.notEqual(cold.diffPageCheckpoint?.complete, true);
        assert.equal(cold.verifiedBaseRequired, true);
    }
}

async function largeSelection(): Promise<void> {
    const bytes = new Uint8Array(1_048_577).fill(3);
    const oldSize = deltas[2].size;
    deltas[2].size = bytes.length;
    try {
        for (const interrupted of [false, true]) {
            const f = await fixture();
            let valid = true, dirty = false, calls = 0;
            const request = incoming({ valid: () => valid, dirty: () => dirty });
            f.api.getManifest = async (value: string) => {
                assert.equal(value, hash(3));
                assert.equal(f.downloads.length, 0, "large selection did not dispatch first");
                return { file_hash: value, total_size: bytes.length,
                    chunks: [{ hash: value, offset: 0, size: bytes.length }] };
            };
            f.api.getContentChunk = async (value: string) => {
                assert.equal(value, hash(3)); calls++;
                if (interrupted) {
                    valid = false; dirty = true;
                    f.io.put("3.md", 9);
                    throw new Error("synthetic connection loss");
                }
                return bytes;
            };
            await run(f, f.base, request.guard);
            assert.ok(calls > 0);
            assert.deepEqual(request.finished, [!interrupted]);
            assert.deepEqual(await f.io.readFile("3.md"), interrupted ? Uint8Array.of(9) : bytes);
            const cold = new ObsetyncSyncBase(f.app); await cold.load();
            assert.equal(cold.getHash("3.md"), interrupted ? null : hash(3));
            assert.equal(f.io.writes.includes("3.md"), !interrupted);
            if (!interrupted) assert.equal(f.io.writes.find(path => /^\d\.md$/.test(path)), "3.md");
        }
    } finally { deltas[2].size = oldSize; }
}

async function main(): Promise<void> {
    const tuning = getHashTuning();
    try {
        configureHashTuning({ ...tuning, runtime: "mobile" });
        await priorityAndRestart();
        await refusesLocalAndRacingChanges();
        await staleAndCancellation();
        await completeV2Snapshot();
        await tapDuringBatch();
        await editBetweenQualificationAndPrepare();
        await interactiveEditBeforeEchoFence();
        await editedAfterFinish();
        await qualificationErrorsFailClosed();
        await largeSelection();
        console.log("incoming-pull.test: passed");
    } finally { configureHashTuning(tuning); }
}
void main().catch(error => { console.error(error); process.exitCode = 1; });
