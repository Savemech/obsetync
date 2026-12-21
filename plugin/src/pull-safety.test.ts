import { strict as assert } from "node:assert";
import { fixture, hashFor, pathAt } from "./engine-root-test-fixture";
import { copyFile, mkdtemp, readFile, rename, rm, stat, utimes, writeFile } from "node:fs/promises";
import { constants as fsConstants } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { blake3 } from "@noble/hashes/blake3.js";
import { reserveTransientScope, transientMemorySnapshot } from "./transient-memory";
import { pull, verifiedDiskHash } from "./pull";
import { ObsetyncMobileIO } from "./platform";

/** Synthetic disk adapter: move first, verify the moved bytes, then trash. */
function stagedDiskIO(dir: string, path: string, onTrash: () => void = () => {}) {
    const file = join(dir, path), staged = join(dir, "synthetic-pending"), trash = join(dir, "trash");
    const stagedPath = `.obsidian/plugins/obsetync/pending-removal-v1/${"0".repeat(32)}-synthetic.pending`;
    const physical = (p: string) => {
        assert(p === path || p === stagedPath, `unexpected disk path ${p}`);
        return p === path ? file : staged;
    };
    return {
        getAbsolutePath: (p: string) => physical(p),
        stat: async (p: string) => {
            try { const s = await stat(physical(p)); return { mtime: s.mtimeMs, size: s.size }; }
            catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return null; throw error; }
        },
        readFile: async (p: string) => new Uint8Array(await readFile(physical(p))),
        trashLocal: async (p: string) => { assert.equal(p, path); onTrash(); await rename(file, trash); },
        retireFile: async (p: string, matches: (stagedPath: string) => Promise<boolean>, replace?: () => Promise<void>) => {
            assert.equal(p, path);
            await rename(file, staged);
            let matched = false;
            try { matched = await matches(stagedPath) === true; } catch { /* restore and defer */ }
            if (!matched) await copyFile(staged, file, fsConstants.COPYFILE_EXCL);
            else await replace?.();
            onTrash(); await rename(staged, trash);
            return matched;
        },
    };
}

async function safetyCases(): Promise<void> {
    const path = pathAt(0);
    for (const mode of ["delete-same", "delete-base", "delete-absent", "delete-appeared", "read-failure", "during-download", "after-write", "after-write-same", "after-write-readfail", "normal", "untracked", "tracked-collision", "mobile-large", "mobile-range-base", "mobile-range-edit", "mobile-range-replace"]) {
        const f = await fixture(1);
        try {
            if (mode === "untracked") { f.base.removeEntry(path); await f.base.save(); }
            const { engine } = await f.create(mode, { autoSync: false });
            const before = f.base.treeBaseRoot;
            const deleting = mode.startsWith("delete-") || (mode.startsWith("mobile-range-") && mode !== "mobile-range-replace");
            if (deleting) f.server.entries.delete(path);
            else f.server.entries.set(path, { hash: hashFor(3), mtime: 3, size: 1 });
            const root = await engine.api.getRoot();
            const toRoot = engine.wasm.wasm_root_hash_from_bytes(root);
            let writes = 0, deletes = 0, reads = 0;
            let targetStats = 0;
            if (mode === "delete-appeared" || mode === "delete-absent") f.source.delete(path);
            if (["delete-same", "read-failure", "untracked", "tracked-collision", "mobile-range-edit"].includes(mode)) f.source.set(path, 2);
            const originalRead = engine.io.readFile;
            const originalStat = engine.io.stat;
            const trash: number[] = [];
            const store = (p: string, value: number) => {
                writes++;
                f.source.set(p, mode.startsWith("after-write") ? 4 : value);
            };
            Object.assign(engine.io, {
                stat: async (p: string) => {
                    if (mode === "delete-appeared" && p === path && ++targetStats === 2) f.source.set(path, 2);
                    const value = await originalStat(p);
                    if (p !== path || !value) return value;
                    if (mode === "mobile-large" && !writes) return { size: 96 * 1024 * 1024, mtime: 1 };
                    if (mode.startsWith("mobile-range-") && !writes) return { size: 2 * 1024 * 1024, mtime: 1 };
                    if ((["delete-same", "read-failure", "during-download", "tracked-collision"].includes(mode) && !writes) || mode === "after-write-same") return { size: 1, mtime: 1 };
                    return value;
                },
                readFile: async (p: string) => { reads++; if (mode === "read-failure" || (mode === "after-write-readfail" && writes)) throw new Error("offline read"); return originalRead(p); },
                exists: async (p: string) => f.source.has(p),
                trashLocal: async (p: string) => { deletes++; trash.push(f.source.get(p)!); f.source.delete(p); },
                async retireFile(p: string, matches: (stagedPath: string) => Promise<boolean>, replace?: () => Promise<void>) {
                    try { if (!await matches(p)) return false; } catch { return false; }
                    await this.trashLocal(p);
                    await replace?.();
                    return true;
                },
                copyFileExclusive: async (from: string, to: string, before?: () => Promise<void>) => {
                    await before?.();
                    assert(!f.source.has(to));
                    f.source.set(to, f.source.get(from)!);
                },
                createFileExclusive: async (p: string, data: Uint8Array, _perf: unknown, before?: () => Promise<void>) => {
                    await before?.();
                    assert(!f.source.has(p));
                    store(p, data[0]);
                },
                processText: async (p: string, update: (current: string) => string) => {
                    const next = update(String.fromCharCode(f.source.get(p)!));
                    store(p, next.charCodeAt(0));
                },
            });
            if (mode.startsWith("mobile-range-")) {
                engine.wasm.Hasher = class {
                    first = 0;
                    update(data: Uint8Array) { this.first = data[0]; }
                    finalize() { return hashFor(this.first); }
                    free() {}
                };
                engine.io.openMobileRangeReader = async (_path: string, _stat: unknown, _signal: unknown, owner: any) => ({
                    read: async (_offset: number, length: number) => {
                        assert(length <= 64 * 1024);
                        reads++;
                        return { bytes: new Uint8Array(length).fill(f.source.get(path)!), release() {} };
                    },
                    readBorrowed: async (_offset: number, length: number, actualOwner: any) => {
                        assert.equal(actualOwner, owner);
                        assert(owner.snapshot().work.usedBytes >= 4 * 64 * 1024);
                        reads++;
                        return new Uint8Array(length).fill(f.source.get(path)!);
                    },
                    verify: async () => {}, close() {},
                });
            }
            engine.wasm.wasm_hash = (data: Uint8Array) => hashFor(data[0]);
            Object.assign(engine.api, {
                supportsPagedDiff: async () => true,
                getRootAt: async () => root,
                getDiffPage: async (_vault: string, fromRoot: string) => ({ fromRoot, toRoot, nextCursor: null, wireBytes: 128,
                    deltas: deleting ? [{ action: "deleted", path }] : [{ action: "modified", path, hash: hashFor(3), size: 1, mtime_ms: 3 }] }),
                getContent: async () => { if (mode === "during-download") f.source.set(path, 2); return Uint8Array.of(3); },
            });
            if (mode === "mobile-range-replace") {
                engine.api.getObjectsOwned = async () => {
                    const memory = await reserveTransientScope({ ownerBytes: 64, workBytes: 512 * 1024 });
                    return { objects: new Map([[hashFor(3), Uint8Array.of(3)]]), memory, release: () => memory.close() };
                };
            }
            await engine.pullRemote();
            const cold = await f.cold();
            if (mode === "delete-same" || mode === "delete-appeared" || mode === "mobile-range-edit") {
                assert.deepEqual([f.source.get(path), deletes, cold.base.treeBaseRoot], [2, 0, before]);
                assert(reads > 0);
                assert.equal(cold.journal.unsyncedCount(), 1);
                assert.equal(cold.journal.unsynced()[0].hash, hashFor(2));
                if (mode === "delete-same") {
                    await engine.stopAndDrain();
                    const restarted = await f.create("delete-restarted", { autoSync: false, active: false });
                    restarted.engine.journal = cold.journal;
                    restarted.engine.syncBase = cold.base;
                    await restarted.engine.prepareLocal();
                    assert.equal(restarted.engine.getPendingChangeCount(), 1);
                }
            } else if (mode === "delete-base" || mode === "mobile-range-base") {
                assert.deepEqual([f.source.has(path), deletes, cold.base.treeBaseRoot], [false, 1, toRoot]);
                assert.deepEqual(trash, [1]);
            } else if (mode === "delete-absent") {
                assert.deepEqual([f.source.has(path), deletes, cold.base.treeBaseRoot], [false, 0, toRoot]);
            } else if (mode === "read-failure" || mode === "mobile-large") {
                assert.equal(writes, 0);
                assert.equal(cold.base.treeBaseRoot, before);
                if (mode === "mobile-large") assert.equal(reads, 0);
            } else if (mode === "during-download") {
                assert.deepEqual([f.source.get(path), writes, cold.base.treeBaseRoot], [2, 0, before]);
                assert.equal(cold.journal.unsyncedCount(), 1);
                assert.equal(cold.journal.unsynced()[0].hash, hashFor(2));
            } else if (mode.startsWith("after-write")) {
                assert.deepEqual([f.source.get(path), writes, cold.base.getEntry(path)?.hash, cold.base.treeBaseRoot], [4, 1, hashFor(1), before]);
                if (mode !== "after-write-readfail") assert.equal(cold.journal.unsynced()[0].hash, hashFor(4));
            } else if (mode === "normal" || mode === "mobile-range-replace") {
                assert.deepEqual([f.source.get(path), writes, cold.base.getEntry(path)?.hash, cold.base.treeBaseRoot], [3, 1, hashFor(3), toRoot]);
            } else {
                assert.equal(f.source.get(path), 3);
                assert([...f.source.entries()].some(([p, value]) => p !== path && value === 2));
                assert.equal(cold.base.getEntry(path)?.hash, hashFor(3));
            }
        } finally { await f.close(); }
    }
}

async function desktopStreamDeletion(): Promise<void> {
    const dir = await mkdtemp(join(tmpdir(), "obsetync-pull-safety-"));
    const path = pathAt(0), file = join(dir, path);
    try {
        for (const changedMtime of [false, true]) {
            const f = await fixture(1);
            try {
                await writeFile(file, Uint8Array.of(1));
                await utimes(file, 1700000000, 1700000000);
                const initial = await stat(file);
                f.base.setEntry(path, hashFor(1), initial.mtimeMs, initial.size);
                await f.base.save();
                const { engine } = await f.create("stream-delete", { autoSync: false });
                const before = f.base.treeBaseRoot;
                await writeFile(file, Uint8Array.of(2));
                await utimes(file, 1700000000, 1700000000 + (changedMtime ? 2 : 0));
                const changed = await stat(file);
                assert.equal(changed.mtimeMs === initial.mtimeMs, !changedMtime);
                let deletes = 0;
                Object.assign(engine.io, {
                    ...stagedDiskIO(dir, path, () => { deletes++; }),
                });
                f.server.entries.delete(path);
                const root = await engine.api.getRoot(), toRoot = engine.wasm.wasm_root_hash_from_bytes(root);
                Object.assign(engine.api, { supportsPagedDiff: async () => true, getRootAt: async () => root,
                    getDiffPage: async (_vault: string, fromRoot: string) => ({ fromRoot, toRoot, nextCursor: null, wireBytes: 128,
                        deltas: [{ action: "deleted", path }] }) });
                await engine.pullRemote();
                assert.deepEqual([...await readFile(file)], [2]);
                assert.equal(deletes, 0);
                assert.equal((await f.cold()).base.treeBaseRoot, before);
            } finally { await f.close(); }
        }
    } finally { await rm(dir, { recursive: true, force: true }); }
}

async function renameCollisionQueuesIndependentTarget(): Promise<void> {
    const f = await fixture(1);
    const oldPath = pathAt(0), target = "other.md";
    try {
        const { engine } = await f.create("rename-collision", { autoSync: false });
        engine.wasm.wasm_hash = (value: Uint8Array) => Buffer.from(blake3(value)).toString("hex");
        f.source.set(target, 2);
        f.server.entries.delete(oldPath);
        f.server.entries.set(target, { hash: hashFor(1), mtime: 1, size: 1 });
        const root = await engine.api.getRoot(), toRoot = engine.wasm.wasm_root_hash_from_bytes(root);
        engine.io.exists = async (path: string) => f.source.has(path);
        Object.assign(engine.api, {
            supportsPagedDiff: async () => true, getRootAt: async () => root,
            getDiffPage: async (_vault: string, fromRoot: string) => ({ fromRoot, toRoot, nextCursor: null, wireBytes: 128,
                deltas: [{ action: "renamed", old_path: oldPath, path: target, hash: hashFor(1), size: 1, mtime_ms: 1 }] }),
        });
        await engine.pullRemote();
        assert.deepEqual([f.source.get(oldPath), f.source.get(target)], [1, 2]);
        const cold = await f.cold();
        assert.equal(cold.journal.unsyncedCount(), 1);
        assert.equal(cold.journal.unsynced()[0].path, target);
        assert.equal(cold.journal.unsynced()[0].hash, hashFor(2));
        assert.equal(cold.journal.unsynced()[0].action, "created");
    } finally { await f.close(); }
}

async function largeToSmallWithDownloadOwner(mode: "desktop" | "mobile" | "denied"): Promise<void> {
    const dir = await mkdtemp(join(tmpdir(), "obsetync-pull-safety-"));
    const path = pathAt(0), file = join(dir, path);
    const f = await fixture(1);
    try {
        const content = new Uint8Array((mode === "desktop" ? 1 : 8) * 1024 * 1024).fill(1);
        await writeFile(file, content);
        const initial = await stat(file);
        f.base.setEntry(path, Buffer.from(blake3(content)).toString("hex"), initial.mtimeMs, initial.size);
        await f.base.save();
        const { engine } = await f.create("stream-replace", { autoSync: false });
        let retired = 0, requested = 0;
        engine.wasm.Hasher = class {
            private readonly hash = blake3.create();
            update(bytes: Uint8Array) { this.hash.update(bytes); }
            finalize() { return Buffer.from(this.hash.digest()).toString("hex"); }
            free() { this.hash.destroy(); }
        };
        f.server.entries.set(path, { hash: hashFor(3), mtime: 3, size: 1 });
        const root = await engine.api.getRoot(), toRoot = engine.wasm.wasm_root_hash_from_bytes(root);
        Object.assign(engine.io, {
            ...stagedDiskIO(dir, path, () => retired++),
            ...(mode === "desktop" ? {} : {
                getAbsolutePath: () => null,
                openMobileRangeReader: async () => null,
                mobileRangeCapability: () => ({ state: "rejected" }),
            }),
            createFileExclusive: async (p: string, value: Uint8Array, _perf: unknown, before?: () => Promise<void>) => {
                assert.equal(p, path);
                await before?.();
                await writeFile(file, value, { flag: "wx" });
            },
        });
        engine.wasm.wasm_hash = (value: Uint8Array) => hashFor(value[0]);
        Object.assign(engine.api, {
            supportsPagedDiff: async () => true, getRootAt: async () => root,
            getDiffPage: async (_vault: string, fromRoot: string) => ({ fromRoot, toRoot, nextCursor: null, wireBytes: 128,
                deltas: [{ action: "modified", path, hash: hashFor(3), size: 1, mtime_ms: 3 }] }),
            getObjectsOwned: async (_kind: unknown, _hashes: unknown, _perf: unknown, _signal: unknown, applyBytes = 0) => {
                requested = applyBytes;
                const workBytes = Math.max(512 * 1024, mode === "denied" ? 0 : applyBytes);
                const memory = await reserveTransientScope({ ownerBytes: 64, workBytes });
                return { objects: new Map([[hashFor(3), Uint8Array.of(3)]]), memory, release: () => memory.close() };
            },
        });
        await engine.pullRemote();
        if (mode === "denied") {
            assert.equal(retired, 0, "an undersized owner must defer before staging the original");
            assert.deepEqual(new Uint8Array(await readFile(file)), content);
            assert.equal((await f.cold()).base.getEntry(path)?.hash, Buffer.from(blake3(content)).toString("hex"));
            return;
        }
        assert.equal(retired, 1);
        assert.deepEqual(await readFile(file), Buffer.from([3]));
        if (mode === "desktop") assert.equal(requested, 0);
        else assert.ok(requested > 3 * content.length && requested < (32 << 20));
        assert.deepEqual(new Uint8Array(await readFile(join(dir, "trash"))), content);
        assert.equal((await f.cold()).base.getEntry(path)?.hash, hashFor(3));
    } finally { await f.close(); await rm(dir, { recursive: true, force: true }); }
}

async function newLargeMobileWithoutRange(mode: "works" | "retry" | "range-failure"): Promise<void> {
    const verificationFails = mode === "range-failure";
    const path = "large.bin", hash = "a".repeat(64), size = 1024 * 1024;
    const files = new Map<string, Uint8Array>();
    let targetReads = 0;
    let rangeAvailable = false, chunks = 0;
    let recorded: { mtime: number; treeMtime?: number } | undefined;
    const io = {
        getAbsolutePath: () => null,
        openMobileRangeReader: async () => verificationFails || rangeAvailable ? {
            readBorrowed: async (_offset: number, length: number) => {
                if (verificationFails) throw new Error("range verification failed");
                return new Uint8Array(length).fill(7);
            },
            verify: async () => {}, close() {},
        } : null,
        stat: async (p: string) => files.has(p) ? { size: files.get(p)!.length, mtime: 42 } : null,
        exists: async (p: string) => files.has(p),
        readFile: async (p: string) => {
            if (p === path) {
                targetReads++;
                if (mode === "retry") throw new Error("whole file unavailable");
            }
            return files.get(p)!;
        },
        writeFile: async (p: string, value: Uint8Array) => { files.set(p, value.slice()); },
        appendFile: async (p: string, value: Uint8Array) => {
            const previous = files.get(p) ?? new Uint8Array();
            const result = new Uint8Array(previous.length + value.length);
            result.set(previous); result.set(value, previous.length); files.set(p, result);
        },
        copyFileExclusive: async (from: string, to: string, before?: () => Promise<void>) => {
            await before?.();
            assert(!files.has(to));
            files.set(to, files.get(from)!.slice());
        },
        deleteFile: async (p: string) => { assert.notEqual(p, path); files.delete(p); },
        mkdir: async () => {},
        listDirectory: async (dir: string) => ({ files: [...files.keys()].filter(p => p.startsWith(`${dir}/`)), folders: [] }),
    } as any;
    const api = {
        getDiff: async () => [{ action: "added", path, hash, size, mtime_ms: 10 }],
        getRoot: async () => Uint8Array.of(1),
        getManifest: async () => ({ file_hash: hash, total_size: size, chunks: [{ hash, offset: 0, size }] }),
        getContentChunk: async () => { chunks++; return new Uint8Array(size).fill(7); },
    } as any;
    const base = {
        entryCount: () => recorded ? 1 : 0, getEntry: () => null, getTreeMtime: () => null,
        setEntry: (_path: string, _hash: string, mtime: number, _size: number, treeMtime?: number) => { recorded = { mtime, treeMtime }; },
        checkpoint: async () => {}, save: async () => {}, setLastSyncTimestamp: () => {},
    } as any;
    const wasm = { wasm_root_hash_from_bytes: () => "b".repeat(64), wasm_hash: () => hash,
        Hasher: class { update(): void {} update_and_hash(): string { return hash; } finalize(): string { return hash; } free(): void {} } } as any;
    const result = await pull(api, io, base, "vault", "1".repeat(64), wasm, null);
    assert.equal(files.get(path)?.length, size);
    assert.equal(targetReads, verificationFails ? 0 : 1);
    if (mode === "works") {
        assert.equal(result.deferredCount, 0);
        assert.equal(result.unverifiedCount, 0);
        assert.deepEqual(recorded, { mtime: 42, treeMtime: 10 });
        assert.equal(chunks, 1);
        return;
    }
    assert.equal(result.deferredCount, 1);
    assert.equal(result.unverifiedCount, 1);
    assert.equal(result.localDeferredCount, 0);
    assert.equal(recorded, undefined);
    if (verificationFails) return;
    rangeAvailable = true;
    const retry = await pull(api, io, base, "vault", "1".repeat(64), wasm, null);
    assert.equal(retry.deferredCount, 0);
    assert.equal(chunks, 1, "qualified retry downloaded the file again");
    const retryRecord = recorded as { mtime: number; treeMtime?: number } | undefined;
    assert(retryRecord);
    assert.equal(retryRecord.mtime, 42);
    assert.equal(retryRecord.treeMtime, 10);
}

async function wholeVerificationRespectsOwner(): Promise<void> {
    const hash = "b".repeat(64), stat = { size: 1 << 20, mtime: 3 };
    let reads = 0;
    const io = { getAbsolutePath: () => null, stat: async () => stat,
        readFile: async () => { reads++; return new Uint8Array(stat.size); } } as any;
    const wasm = { Hasher: class { update() {} finalize() { return hash; } free() {} } } as any;
    for (const workBytes of [512 << 10, 5 << 20]) {
        const memory = await reserveTransientScope({ ownerBytes: 0, workBytes });
        try {
            const before = transientMemorySnapshot().usedBytes;
            const result = await verifiedDiskHash(io, wasm, "file.bin", undefined, memory, stat);
            assert.equal(result?.hash, workBytes < stat.size ? undefined : hash);
            assert.equal(memory.snapshot().work.usedBytes, 0);
            assert.equal(transientMemorySnapshot().usedBytes, before);
        } finally { memory.close(); }
    }
    assert.equal(reads, 1, "an undersized owner must refuse before reading");
}

async function mobileVerificationRejectsGrowthBeforeRead(): Promise<void> {
    const expected = { size: 1, mtime: 3 };
    let reads = 0, size = 64 << 20, readSize = 1;
    const io = new ObsetyncMobileIO({ vault: { adapter: {
        stat: async () => ({ ...expected, type: "file", size }),
        readBinary: async () => { reads++; return new ArrayBuffer(readSize); },
    } } } as any);
    const wasm = { wasm_hash: () => hashFor(3) } as any;
    const memory = await reserveTransientScope({ ownerBytes: 0, workBytes: 256 << 10 });
    try {
        const verify = () => verifiedDiskHash(io, wasm, "note.md", undefined, memory, expected);
        assert.equal(await verify(), null);
        assert.equal(reads, 0, "a file replaced after the echo must not exceed the small read reservation");
        assert.equal(memory.snapshot().work.usedBytes, 0);
        // A change after the last stat can only be rejected once the native read returns.
        size = expected.size;
        readSize = 2;
        assert.equal(await verify(), null);
        assert.equal(reads, 1);
        assert.equal(memory.snapshot().work.usedBytes, 0);
        readSize = expected.size;
        assert.equal((await verify())?.hash, hashFor(3));
        assert.equal(reads, 2);
    } finally { memory.close(); }
}

async function interruptedWriteIsReverifiedOnRestart(): Promise<void> {
    const f = await fixture(0);
    const path = pathAt(0), hash = hashFor(3);
    try {
        const { engine } = await f.create("interrupted-pull", { autoSync: false });
        f.server.entries.set(path, { hash, size: 1, mtime: 3 });
        let downloads = 0;
        Object.assign(engine.io, {
            exists: async (p: string) => f.source.has(p),
            createFileExclusive: async (p: string, value: Uint8Array, _perf: unknown, before?: () => Promise<void>) => {
                await before?.();
                assert(!f.source.has(p));
                f.source.set(p, value[0]);
            },
        });
        engine.wasm.wasm_hash = (value: Uint8Array) => hashFor(value[0]);
        const api = {
            getDiff: async () => [{ action: "added", path, hash, size: 1, mtime_ms: 3 }],
            getRoot: async () => engine.api.getRoot(),
            getContent: async () => { downloads++; return Uint8Array.of(3); },
        } as any;
        const stopped = new Error("simulated stop after file write");
        await assert.rejects(pull(api, engine.io, f.base, "vault", "1".repeat(64), engine.wasm, null,
            undefined, undefined, undefined, undefined, undefined, async () => {}, undefined,
            async () => { throw stopped; }), error => error === stopped);
        assert.equal(f.source.get(path), 3);
        const { base } = await f.cold();
        assert.equal(base.getEntry(path), null);
        const retry = await pull(api, engine.io, base, "vault", "1".repeat(64), engine.wasm, null);
        assert.equal(retry.deferredCount, 0);
        assert.equal(base.getEntry(path)?.hash, hash);
        assert.equal(downloads, 1);
    } finally { await f.close(); }
}

const unfinished = () => { throw new Error("pull safety suite did not finish"); };
process.once("beforeExit", unfinished);
void safetyCases().then(desktopStreamDeletion).then(renameCollisionQueuesIndependentTarget)
    .then(() => largeToSmallWithDownloadOwner("desktop"))
    .then(() => largeToSmallWithDownloadOwner("mobile"))
    .then(() => largeToSmallWithDownloadOwner("denied"))
    .then(() => newLargeMobileWithoutRange("works"))
    .then(() => newLargeMobileWithoutRange("retry"))
    .then(() => newLargeMobileWithoutRange("range-failure"))
    .then(wholeVerificationRespectsOwner)
    .then(mobileVerificationRejectsGrowthBeforeRead)
    .then(interruptedWriteIsReverifiedOnRestart)
    .then(() => console.log("pull-safety.test: passed"))
    .finally(() => process.off("beforeExit", unfinished))
    .catch(error => { console.error(error); process.exitCode = 1; });
