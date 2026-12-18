// Characterization of 1.13.1 with test adapters. Passing means we reproduced the
// observation. For a product regression test, invert the unsafe cases after the fix.
import assert from "node:assert/strict";
import { mkdtemp, writeFile, readFile, stat, utimes, unlink, rmdir } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { api } from "./model.mjs";

const { fixture, hashFor, pathAt, findConflicts, ObsetyncConflictModal, conflictCopyPath } = api;
const path = pathAt(0);

// Only deletion cases use a real file. No Obsidian vault, watcher or trash is involved.
async function deletionAdapter(directory, f, mode) {
    assert.equal(path, "note-0000.md");
    const file = join(directory, path);
    const checked = p => { assert.equal(p, path); return file; };
    const seconds = 1700000000;
    async function put(value, offset) {
        await writeFile(file, Uint8Array.of(value), { mode: 0o600 });
        await utimes(file, seconds, seconds + offset);
        return stat(file);
    }
    const a = await put(1, 0);
    f.base.setEntry(path, hashFor(1), a.mtimeMs, a.size);
    await f.base.save();
    const differentTime = mode === "delete-changed-stat";
    const b = mode === "delete-base" ? a : await put(2, differentTime ? 2 : 0);
    assert.deepEqual([a.size === b.size, a.mtimeMs === b.mtimeMs], [true, !differentTime]);
    async function metadata(p) {
        try {
            const s = await stat(checked(p));
            return { type: "file", size: s.size, mtime: s.mtimeMs };
        } catch (e) { if (e.code === "ENOENT") return null; throw e; }
    }
    let reads = 0, deletes = 0;
    const adapter = {
        stat: metadata, async exists(p) { return !!await metadata(p); },
        async readBinary(p) { reads++; return Uint8Array.from(await readFile(checked(p))).buffer; },
        async remove(p) { deletes++; await unlink(checked(p)); },
    };
    return {
        io: new api.ObsetyncDesktopIO({ vault: { adapter } }),
        async result() {
            assert.deepEqual([reads, deletes], differentTime ? [1, 0] : [0, 1]);
            console.log("ADAPTER", { mode, localReads: reads, deletes });
            if (await adapter.exists(path)) return (await readFile(file))[0];
        },
    };
}

for (const mode of ["external", "journaled", "unavailable", "first",
    "after-write", "after-pull", "read-failure", "read-ok",
    "delete-same-stat", "delete-changed-stat", "delete-base"]) {
    const deleting = mode.startsWith("delete-");
    const first = mode === "first";
    const f = await fixture(first ? 0 : 1);
    const directory = deleting && await mkdtemp(join(tmpdir(), "obsetync-delete-"));
    try {
        if (first) { f.base.setTreeBaseRoot(null); await f.base.save(); }
        const local = deleting && await deletionAdapter(directory, f, mode);
        const { engine: e } = await f.create(mode, { autoSync: false });
        let status, writes = 0, reads = 0, pages = 0;
        e.onStatusUpdate = text => { status = text; };
        const before = f.base.treeBaseRoot, previousSync = e.getLastSyncTimestamp();
        if (deleting) f.server.entries.delete(path);
        else f.server.entries.set(path, { hash: hashFor(3), mtime: 3, size: 1 });
        const bytes = await e.api.getRoot(), toRoot = e.wasm.wasm_root_hash_from_bytes(bytes);
        Object.assign(e.io, {
            async exists(p) { return f.source.has(p); },
            async deleteFile(p) { f.source.delete(p); },
            async writeFile(p, data) {
                writes++;
                f.source.set(p, data[0]);
                // External write after the adapter saved the incoming file, before post-stat.
                if (mode === "after-write") f.source.set(p, 4);
            },
            async renameFile(from, to) { f.source.set(to, f.source.get(from)); f.source.delete(from); },
        });
        const collision = mode === "read-failure" || mode === "read-ok";
        if (local) {
            for (const name of ["stat", "readFile", "deleteFile", "exists", "getAbsolutePath"]) {
                e.io[name] = local.io[name].bind(local.io);
            }
        }
        if (collision) {
            f.source.set(path, 2);
            const stat = e.io.stat;
            e.io.stat = p => p === path && !writes ? Promise.resolve({ mtime: 1, size: 1 }) : stat(p);
            if (mode === "read-failure") f.control.beforeRead = async () => { throw Error("synthetic read error"); };
        }
        e.wasm.wasm_hash = data => hashFor(data[0]);
        Object.assign(e.api, {
            supportsPagedDiff: async () => true, getRootAt: async () => bytes,
            async getDiffPage(_vault, fromRoot) {
                pages++;
                return { fromRoot, toRoot, nextCursor: null, wireBytes: 128,
                    deltas: deleting ? [{ action: "deleted", path }] : [{ action: first ? "added" : "modified", path, hash: hashFor(3), size: 1, mtime_ms: 3 }] };
            },
            async getContent() {
                reads++;
                if (mode === "unavailable") throw Error("offline");
                if (mode === "external") f.source.set(path, 2);
                if (mode === "journaled") await f.event(e, path, 2);
                return new Uint8Array([3]);
            },
        });
        if (first) { await f.event(e, path, 2); await e.forceSync(); await e.forceSync(); }
        else await e.pullRemote();
        if (mode === "after-pull") f.source.set(path, 4);
        const disk = local ? await local.result() : f.source.get(path), pending = e.getPendingChangeCount();
        assert.equal(e.getState(), "idle");
        const root = e.getRootSyncStatus();
        // Mirrors the fields shown after work settles in main.ts syncStatusTruth().
        const display = new api.SyncStatusPresenter().render(status, [], {
            busy: e.isBusy(), pendingChanges: pending, deferredChanges: 0,
            rootPending: root.pending, rootRecovering: root.recovering,
            rootRecoveryRequired: root.recoveryRequired, error: e.getState() === "error",
        });
        console.log("CHECK", { mode, disk, writes, remoteReads: reads, pending, display, advanced: before !== f.base.treeBaseRoot });
        if (deleting) {
            const changed = mode === "delete-changed-stat";
            const { base } = await f.cold();
            assert.deepEqual([disk, reads, base.getEntry(path)?.hash], [changed ? 2 : undefined, 0, changed ? hashFor(1) : undefined]);
            assert.deepEqual([display, pending, base.treeBaseRoot], ["sync ✓", 0, changed ? before : toRoot]);
        }
        if (mode === "after-write" || mode === "after-pull") {
            const { base, journal } = await f.cold();
            const plan = api.planMetadataScan(e.io.statBulk(), base.allPaths(), p => base.getEntry(p), () => false);
            const saved = base.getEntry(path);
            console.log("SCAN", mode, { mtime: saved.mtime, toHash: plan.toHash.length });
            assert.deepEqual([disk, writes, saved.hash, pending, journal.unsyncedCount()], [4, 1, hashFor(3), 0, 0]);
            assert.deepEqual([saved.mtime, plan.toHash.length], mode === "after-write" ? [4, 0] : [3, 1]);
        }
        if (collision) {
            assert(f.events.includes(mode + ":source-read"));
            assert.deepEqual([disk, writes, [...f.source.values()].includes(2)], [3, 1, mode === "read-ok"]);
        }
        if (mode === "external") assert.deepEqual([disk, writes, f.source.size, f.base.treeBaseRoot], [3, 1, 1, toRoot]);
        if (mode === "journaled") assert.deepEqual([disk, writes, pending, (await f.cold()).journal.unsyncedCount()], [2, 0, 1, 1]);
        if (mode === "unavailable") {
            assert.deepEqual([disk, writes, reads, display, f.base.treeBaseRoot], [1, 0, 2, "sync ✓", before]);
            const { base } = await f.cold();
            assert.deepEqual([base.treeBaseRoot, base.getEntry(path)?.hash], [before, hashFor(1)]);
            assert(base.lastSyncTimestamp > previousSync && e.getLastSyncTimestamp() === base.lastSyncTimestamp);
            e.api.getContent = async () => { reads++; return new Uint8Array([3]); };
            await e.pullRemote();
            const saved = (await f.cold()).base;
            assert.deepEqual([f.source.get(path), writes, saved.getEntry(path)?.hash, saved.treeBaseRoot],
                [3, 1, hashFor(3), toRoot]);
            console.log("RECOVERY timestamp advanced despite omission, content verified after retry");
        }
        if (first) assert.deepEqual([pages, reads, disk, pending, f.base.treeBaseRoot, f.server.requests.length], [2, 0, 2, 1, null, 0]);
    } finally {
        if (directory) {
            await unlink(join(directory, "note-0000.md")).catch(e => { if (e.code !== "ENOENT") throw e; });
            await rmdir(directory);
        }
        await f.close();
    }
}

const copy = await conflictCopyPath(path, "local-before-pull", new Date("2026-01-02T03:04:00Z"));
function openConflict(io) {
    api.buttons.clear();
    let resolved = false;
    new ObsetyncConflictModal({}, io, findConflicts(io), () => { resolved = true; }).onOpen();
    return () => resolved;
}

for (const mode of ["missing", "compare-missing", "same-stat", "changed-stat", "keep-both"]) {
    const files = new Map([[copy, 2]]);
    if (!mode.includes("missing")) files.set(path, 3);
    let stamp = 2, reads = 0;
    const io = { listFiles: () => [...files.keys()],
        async stat(p) { return files.has(p) ? { size: 1, mtime: stamp } : null; },
        async readFile(p) { reads++; return new Uint8Array([files.get(p)]); },
        async deleteFile(p) { files.delete(p); } };
    const resolved = openConflict(io);
    if (mode === "compare-missing" || mode.endsWith("-stat")) await api.buttons.get("Compare")();
    if (mode.endsWith("-stat")) {
        assert.equal(reads, 2);
        files.set(copy, 4);
        if (mode === "changed-stat") stamp++;
    }
    await api.buttons.get(mode === "keep-both" ? "Keep Both" : "Keep Remote")();
    console.log("CHECK", { mode, remaining: files.size, resolved: resolved() });
    const removed = mode === "missing" || mode === "same-stat";
    assert.equal(files.has(copy), !removed);
    assert.equal(files.has(path), !mode.includes("missing"));
    assert.equal(resolved(), removed || mode === "keep-both");
    if (mode === "keep-both") assert.equal(findConflicts(io).length, 1);
}

// Stop at the adapter boundary. No large file is allocated or written.
{
    const size = 96 * 1024 * 1024;
    let requested;
    const adapter = { async stat() { return { type: "file", size, mtime: 1 }; },
        async readBinary(p) { requested = p; throw new Error("whole read requested"); } };
    const io = new api.ObsetyncMobileIO({ vault: { adapter, getFiles: () => [{ path }, { path: copy }] } });
    const resolved = openConflict(io);
    await api.buttons.get("Compare")();
    assert.equal(requested, undefined);
    await assert.rejects(api.buttons.get("Keep Local")(), /whole read requested/);
    assert.equal(requested, copy);
    assert.equal(resolved(), false);
    console.log("CHECK", { mode: "mobile-whole-read-request", size });
}
