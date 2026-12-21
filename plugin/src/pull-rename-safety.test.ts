import { strict as assert } from "node:assert";
import { blake3 } from "@noble/hashes/blake3.js";
import { TFile } from "obsidian";
import { fixture, hashFor } from "./engine-root-test-fixture";
import { ObsetyncDesktopIO, ObsetyncMobileIO } from "./platform";
import { isPendingRemovalPath } from "./pull-removal";

type Scenario = "normal" | "target-during-mkdir" | "target-during-copy" | "source-during-copy" |
    "trash-fails" | "copy-fails" | "copy-complete-error" | "trash-complete-error" | "bad-marker" | "stop-after-copy";
async function check(IO: typeof ObsetyncDesktopIO | typeof ObsetyncMobileIO, scenario: Scenario, notify = false): Promise<void> {
    const f = await fixture(0), oldPath = "nested/old.md", target = "nested/new.md", A = 65, B = 66;
    try {
        f.source.set(oldPath, A); f.base.setEntry(oldPath, hashFor(A), A, 1);
        const seed = await f.create("seed", { active: false });
        f.base.setTreeBaseRoot(seed.tree.root_hash_hex()); await f.base.save();
        const before = f.base.treeBaseRoot, { engine } = await f.create("rename", { autoSync: false });
        f.server.entries.delete(oldPath); f.server.entries.set(target, { hash: hashFor(A), mtime: A, size: 1 });
        const root = await engine.api.getRoot(), toRoot = engine.wasm.wasm_root_hash_from_bytes(root);
        const internal = new Map<string, Uint8Array>(), trash: Array<[string, number]> = [];
        let injected = false, copies = 0, targetWrites = 0;
        if (scenario === "bad-marker") {
            const pathHash = Buffer.from(blake3(new TextEncoder().encode(`${oldPath}\0${target}`))).toString("hex").slice(0, 16);
            internal.set(`.obsidian/plugins/obsetync/transfers/${hashFor(A).slice(0, 16)}-${pathHash}.rename.json`, Uint8Array.of(7));
            injected = true;
        }
        const callback = async (event: string, path: string, byte: number) => {
            const ref = engine.eventRefs.find((item: any) => item.event === event); assert(ref);
            await ref.callback(Object.assign(new TFile(), { path, stat: { size: 1, mtime: byte } }));
        };
        const editTarget = async () => {
            injected = true; f.source.set(target, B);
            if (notify) await callback("create", target, B);
        };
        const adapter = {
            async stat(path: string) {
                if (path === "nested") {
                    if (scenario === "target-during-mkdir" && !injected) await editTarget();
                    return { type: "folder", mtime: 1, size: 0 };
                }
                const bytes = internal.get(path);
                if (bytes) return { type: "file", size: bytes.length, mtime: isPendingRemovalPath(path) ? A : 1 };
                if (path.startsWith(".obsidian/")) return path.endsWith(".json") ? null : { type: "folder", size: 0, mtime: 1 };
                const value = f.source.get(path);
                return value === undefined ? null : { type: "file", size: 1, mtime: A };
            },
            async exists(path: string) { return internal.has(path) || f.source.has(path) ||
                [...internal.keys()].some(item => item.startsWith(path + "/")); },
            async list(path: string) {
                return { files: [...internal.keys()].filter(item => item.startsWith(path + "/")), folders: [] };
            },
            async readBinary(path: string) {
                const bytes = internal.get(path); if (bytes) return bytes.slice().buffer;
                const value = f.source.get(path); if (value === undefined) throw new Error("missing");
                return Uint8Array.of(value).buffer;
            },
            async writeBinary(path: string, data: ArrayBuffer) { internal.set(path, new Uint8Array(data).slice()); },
            async remove(path: string) { if (!internal.delete(path)) throw new Error("unexpected remove"); },
            async rename(from: string, to: string) {
                assert.equal(from, oldPath); assert(isPendingRemovalPath(to));
                if (internal.has(to) || f.source.has(to)) throw new Error("destination exists");
                const value = f.source.get(from); if (value === undefined) throw new Error("source absent");
                internal.set(to, Uint8Array.of(value)); f.source.delete(from);
                await callback("delete", from, value);
            },
            async copy(from: string, to: string) {
                if (from === oldPath) {
                    copies++;
                    if (scenario === "copy-fails") { injected = true; throw new Error("copy unavailable"); }
                    if (scenario === "target-during-copy" && !injected) await editTarget();
                    if (scenario === "source-during-copy" && !injected) { injected = true; f.source.set(oldPath, B); }
                    if (f.source.has(to)) throw new Error("destination exists");
                    const value = f.source.get(from); if (value === undefined) throw new Error("source absent");
                    f.source.set(to, value); targetWrites++;
                    await callback("create", to, value);
                    if (scenario === "stop-after-copy") { injected = true; engine.stop(); }
                    if (scenario === "copy-complete-error") { injected = true; throw new Error("copy outcome unknown"); }
                } else if (isPendingRemovalPath(from) && !to.startsWith(".obsidian/")) {
                    if (f.source.has(to)) throw new Error("destination exists");
                    const value = internal.get(from); if (!value) throw new Error("source absent");
                    f.source.set(to, value[0]); await callback("create", to, value[0]);
                } else {
                    if (internal.has(to)) throw new Error("destination exists");
                    const value = internal.get(from); if (!value) throw new Error("source absent");
                    internal.set(to, value.slice());
                }
            },
            async trashLocal(path: string) {
                if (isPendingRemovalPath(path)) {
                    if (scenario === "trash-fails") { injected = true; throw new Error("trash unavailable"); }
                    const value = internal.get(path); if (!value) throw new Error("staged source absent");
                    trash.push([oldPath, value[0]]); internal.delete(path);
                    if (scenario === "trash-complete-error") { injected = true; throw new Error("trash outcome unknown"); }
                    return;
                }
                if (path.startsWith(".obsidian/")) { internal.delete(path); return; }
                throw new Error("unexpected direct trash of user path");
            },
        };
        const vault = { adapter, getFiles: f.app.vault.getFiles,
            async createBinary(path: string, bytes: ArrayBuffer) {
                if (internal.has(path)) throw new Error("file exists");
                internal.set(path, new Uint8Array(bytes).slice());
            } };
        engine.io = new IO({ vault } as any);
        engine.wasm.wasm_hash = (bytes: Uint8Array) => Buffer.from(blake3(bytes)).toString("hex");
        Object.assign(engine.api, {
            supportsPagedDiff: async () => true, getRootAt: async () => root,
            getDiffPage: async (_vault: string, fromRoot: string) => ({ fromRoot, toRoot, nextCursor: null, wireBytes: 128,
                deltas: [{ action: "renamed", old_path: oldPath, path: target, hash: hashFor(A), size: 1, mtime_ms: A }] }),
        });
        try { await engine.pullRemote(); }
        catch (error) {
            if (!["stop-after-copy", "trash-fails", "trash-complete-error"].includes(scenario)) throw error;
        }
        const cold = await f.cold();
        if (scenario === "normal") {
            assert.equal(f.source.has(oldPath), false); assert.equal(f.source.get(target), A);
            assert.deepEqual(trash, [[oldPath, A]]); assert.equal(cold.base.treeBaseRoot, toRoot);
            assert.equal(cold.journal.unsyncedCount(), 0);
        } else if (scenario === "trash-fails" || scenario === "trash-complete-error") {
            assert.equal(injected, true); assert.equal(f.source.has(oldPath), false);
            assert.equal(f.source.get(target), A); assert.equal(cold.base.treeBaseRoot, before);
            assert.equal(engine.getState(), "error", "interrupted removal must stop the pull");
            assert.match(engine.getLastError()?.message ?? "", /trash unavailable|trash outcome unknown/);
            assert.equal(engine.io.hasInterruptedRemoval?.(), true);
            const staged = [...internal.entries()].filter(([name]) => isPendingRemovalPath(name));
            assert.equal(staged.length, scenario === "trash-fails" ? 1 : 0);
            if (staged.length) assert.deepEqual([...staged[0][1]], [A]);
            assert.deepEqual(trash, scenario === "trash-complete-error" ? [[oldPath, A]] : []);
            assert([...internal.keys()].some(name => name.startsWith(".obsidian/plugins/obsetync/pending-removal-v1/") && name.endsWith(".json")));
            await assert.rejects(engine.pullRemote(), /Preserve|removal|pending/i);
            assert.equal((await f.cold()).base.treeBaseRoot, before);
            const requests = f.server.requests.length;
            await assert.rejects(engine.forceSync(), /Preserve|removal|pending/i);
            assert.equal(f.server.requests.length, requests, "interrupted removal allowed publication");
            if (scenario === "trash-fails") {
                f.source.set(oldPath, A); await callback("create", oldPath, A);
                f.source.delete(oldPath); await callback("delete", oldPath, A);
                const later = await f.cold();
                assert(later.journal.unsynced().some(row => row.path === oldPath && row.action === "deleted"),
                    "failed trash suppressed a later user delete");
            }
        } else {
            assert.equal(injected, true); assert.equal(cold.base.treeBaseRoot, before);
            assert.equal(f.source.get(oldPath), scenario === "source-during-copy" ? B : A);
            if (scenario === "target-during-mkdir" || scenario === "target-during-copy") assert.equal(f.source.get(target), B);
            if (scenario === "source-during-copy") assert.equal(f.source.get(target), B);
            if (scenario === "copy-complete-error") assert.equal(f.source.get(target), A);
            if (scenario === "stop-after-copy") assert.equal(f.source.get(target), A);
            assert.equal(trash.length, 0);
            if (notify) assert(cold.journal.unsynced().some(row => row.path === target));
            if (scenario === "bad-marker") assert.equal(copies, 0);
            if (scenario === "copy-complete-error") {
                assert(cold.journal.unsynced().some(row => row.path === target));
                await engine.pullRemote();
                assert.equal(f.source.get(oldPath), A); assert.equal(f.source.get(target), A);
            }
            if (scenario === "copy-fails") {
                f.source.set(target, A); await callback("create", target, A);
                const later = await f.cold();
                assert(later.journal.unsynced().some(row => row.path === target), "failed copy suppressed a later matching user create");
            }
        }
        if (scenario === "target-during-mkdir") assert.equal(targetWrites, 0);
        if (scenario === "target-during-copy") assert.equal(targetWrites, 0);
        if (scenario === "normal") assert.equal(copies, 1);
    } finally { await f.close(); }
}

async function run(): Promise<void> {
    for (const IO of [ObsetyncDesktopIO, ObsetyncMobileIO]) {
        for (const scenario of ["normal", "target-during-mkdir", "target-during-copy", "source-during-copy", "trash-fails", "copy-fails", "copy-complete-error", "trash-complete-error", "bad-marker", "stop-after-copy"] as const) {
            await check(IO, scenario);
        }
        await check(IO, "target-during-mkdir", true);
        await check(IO, "target-during-copy", true);
    }
}
const unfinished = () => assert.fail("rename safety test stalled");
process.once("beforeExit", unfinished);
void run().finally(() => process.off("beforeExit", unfinished))
    .then(() => console.log("pull-rename-safety.test: passed"))
    .catch(error => { console.error(error); process.exitCode = 1; });
