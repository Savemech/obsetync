import { strict as assert } from "node:assert";
import { blake3 } from "@noble/hashes/blake3.js";
import { fixture, hashFor } from "./engine-root-test-fixture";
import { ObsetyncDesktopIO, ObsetyncMobileIO } from "./platform";
import { reserveTransientScope } from "./transient-memory";

type Operation = "create" | "replace" | "delete" | "binary";
type Boundary = "mkdir" | "create" | "after-read" | "process" | "trash" | "trash-error" | "disk-full" | "disk-full-restore" | "before-move" | "after-move" | "both-move";
const A = 65, B = 66, C = 67, D = 68;

// Keep the real pull engine and both platform wrappers. Only the host and
// network are synthetic. B has the same size and timestamp as the base A.
async function check(IO: typeof ObsetyncDesktopIO | typeof ObsetyncMobileIO,
    operation: Operation, boundary?: Boundary, notify = false): Promise<void> {
    const f = await fixture(0);
    const path = operation === "binary" ? "nested/file.bin" : "nested/note.md";
    const name = [IO.name, operation, boundary, notify && "modify"].filter(Boolean).join(" ");
    try {
        if (operation !== "create") {
            f.source.set(path, A);
            f.base.setEntry(path, hashFor(A), A, 1);
            const seed = await f.create("seed", { active: false });
            f.base.setTreeBaseRoot(seed.tree.root_hash_hex());
            await f.base.save();
        }
        const before = f.base.treeBaseRoot;
        const { engine } = await f.create(name, { autoSync: false });
        const deleting = operation === "delete";
        if (!deleting) f.server.entries.set(path, { hash: hashFor(C), mtime: C, size: 1 });
        const root = await engine.api.getRoot(), toRoot = engine.wasm.wasm_root_hash_from_bytes(root);
        assert.notEqual(before, toRoot);

        const trash: number[] = [];
        const privateFiles = new Map<string, Uint8Array>();
        const directories = new Set(["nested", ".obsidian", ".obsidian/plugins", ".obsidian/plugins/obsetync"]);
        let injected = false, downloaded = false, afterRead = false;
        let writes = 0, removes = 0, creates = 0, updates = 0, parentStats = 0;
        let outOfSpace = boundary === "disk-full" || boundary === "disk-full-restore";
        function requireSpace() {
            if (!outOfSpace) return;
            injected = true;
            throw Object.assign(new Error("no space left on device"), { code: "ENOSPC" });
        }
        async function edit(at: Boundary) {
            if (injected || at !== boundary) return;
            injected = true;
            if (notify) await f.event(engine, path, B);
            else f.source.set(path, B);
        }
        const adapter = {
            async stat(p: string) {
                if (p === "nested") {
                    parentStats++;
                    await edit("mkdir");
                    return { type: "folder", mtime: 1, size: 0 };
                }
                if (directories.has(p)) return { type: "folder", mtime: 1, size: 0 };
                const privateFile = privateFiles.get(p);
                if (privateFile) return { type: "file", size: privateFile.length, mtime: 1 };
                if (p === path && afterRead) await edit("after-read");
                const current = f.source.get(p);
                const mtime = (current === B || current === D) && operation !== "create" ? A : current;
                return current === undefined ? null : { type: "file", size: 1, mtime };
            },
            async exists(p: string) { return f.source.has(p) || privateFiles.has(p) || directories.has(p); },
            async readBinary(p: string) {
                const privateFile = privateFiles.get(p);
                if (privateFile) return privateFile.slice().buffer;
                const current = f.source.get(p);
                assert(current !== undefined);
                if (p === path && current === A && (deleting || downloaded)) afterRead = true;
                return Uint8Array.of(current).buffer;
            },
            async process(p: string, update: (current: string) => string) {
                updates++;
                await edit("process");
                const next = update(String.fromCharCode(f.source.get(p)!));
                assert.equal(next.length, 1);
                requireSpace();
                f.source.set(p, next.charCodeAt(0));
                return next;
            },
            async trashLocal(p: string) {
                await edit("trash");
                if (boundary === "trash-error") {
                    await edit("trash-error");
                    throw new Error("local trash unavailable");
                }
                trash.push(f.source.get(p)!);
                f.source.delete(p);
            },
            async mkdir(p: string) { directories.add(p); },
            async list(p: string) {
                return { files: [...privateFiles.keys(), ...f.source.keys()].filter(k => k.startsWith(p + "/")), folders: [] };
            },
            async rename(from: string, to: string) {
                if (from === path) await edit("before-move");
                if (from === path && boundary === "both-move") { injected = true; f.source.set(path, B); }
                if (f.source.has(to) || privateFiles.has(to)) throw new Error("destination exists");
                const value = f.source.get(from);
                assert.notEqual(value, undefined, "rename source exists");
                f.source.delete(from); f.source.set(to, value!);
                if (from === path && boundary === "after-move" && !injected) {
                    injected = true; f.source.set(path, D);
                }
                if (from === path && boundary === "both-move") f.source.set(path, D);
            },
            async copy(from: string, to: string) {
                if (boundary === "disk-full-restore") requireSpace();
                if (f.source.has(to) || privateFiles.has(to)) throw new Error("destination exists");
                const value = f.source.get(from);
                assert.notEqual(value, undefined, "copy source exists");
                f.source.set(to, value!);
            },
            async remove(p: string) { if (p === path) removes++; f.source.delete(p); privateFiles.delete(p); },
            async writeBinary(p: string, bytes: ArrayBuffer) {
                if (p === path) writes++;
                if (p.startsWith(".obsidian/")) privateFiles.set(p, new Uint8Array(bytes).slice());
                else f.source.set(p, new Uint8Array(bytes)[0]);
            },
        };
        const vault = {
            adapter, getFiles: f.app.vault.getFiles,
            async createBinary(p: string, bytes: ArrayBuffer) {
                creates++;
                await edit("create");
                if (f.source.has(p)) throw new Error("file already exists");
                requireSpace();
                f.source.set(p, new Uint8Array(bytes)[0]);
            },
        };
        engine.io = new IO({ vault } as any);
        engine.wasm.wasm_hash = (bytes: Uint8Array) => Buffer.from(blake3(bytes)).toString("hex");
        Object.assign(engine.api, {
            supportsPagedDiff: async () => true,
            getRootAt: async () => root,
            getDiffPage: async (_vault: string, fromRoot: string) => ({
                fromRoot, toRoot, nextCursor: null, wireBytes: 128,
                deltas: deleting ? [{ action: "deleted", path }] : [{
                    action: operation === "create" ? "added" : "modified", path,
                    hash: hashFor(C), size: 1, mtime_ms: C,
                }],
            }),
            getObjectsOwned: async () => {
                downloaded = true;
                const memory = await reserveTransientScope({ ownerBytes: 64, workBytes: 512 * 1024 });
                return { objects: new Map([[hashFor(C), Uint8Array.of(C)]]), memory, release: () => memory.close() };
            },
        });
        try { await engine.pullRemote(); }
        catch (error) {
            if (boundary !== "trash-error") throw error;
            assert.match(String(error), /local trash unavailable/);
        }
        const cold = await f.cold();
        assert.equal(injected, !!boundary, name);
        assert.deepEqual([writes, removes], [0, 0], name);
        if (operation === "replace") assert.equal(parentStats, 0, name);
        if (boundary === "disk-full-restore") {
            assert.equal(creates, 1, "do not retry past an unfinished move");
            assert.equal(engine.hasInterruptedRemoval(), true, name);
            assert.equal(engine.hasConfirmedMatch(), false, name);
            assert.equal(cold.base.treeBaseRoot, before, name);
            assert.equal(cold.base.getHash(path), hashFor(A), name);
            assert.equal(privateFiles.size, 1, name);
            assert([...f.source].some(([p, value]) => p.endsWith(".pending") && value === A), name);
            const reopened = new IO({ vault } as any);
            await assert.rejects(reopened.recoverRetiredFiles(), /pending-removal-v1/);
        } else if (outOfSpace) {
            assert.equal(engine.getIncomingStatus().unfetched, 1, name);
            assert.equal(engine.hasConfirmedMatch(), false, name);
            assert.equal(cold.base.treeBaseRoot, before, name);
            assert.equal(cold.base.getHash(path), operation === "create" ? null : hashFor(A), name);
            assert.equal(f.source.get(path), operation === "create" ? undefined : A, name);
            assert(trash.every(value => value === A) && privateFiles.size === 0, name);
            outOfSpace = false;
            await engine.pullRemote();
            const recovered = await f.cold();
            assert.equal(engine.getIncomingStatus().unfetched, 0, name);
            assert.equal(f.source.get(path), C, name);
            assert.equal(recovered.base.treeBaseRoot, toRoot, name);
            assert.equal(recovered.base.getHash(path), hashFor(C), name);
            assert.equal(recovered.journal.unsyncedCount(), 0, name);
        } else if (!boundary) {
            assert.equal(f.source.get(path), deleting ? undefined : C, name);
            assert.deepEqual(trash, deleting || operation === "binary" ? [A] : [], name);
            assert.equal(creates, operation === "create" || operation === "binary" ? 1 : 0, name);
            assert.equal(updates, operation === "replace" ? 1 : 0, name);
            assert.equal(cold.base.treeBaseRoot, toRoot, name);
            assert.equal(cold.base.getHash(path), deleting ? null : hashFor(C), name);
            assert.equal(cold.journal.unsyncedCount(), 0, name);
        } else {
            const expected = boundary === "after-move" || boundary === "both-move" ? D : B;
            assert.equal(f.source.get(path), expected, name);
            assert.equal(cold.base.treeBaseRoot, before, name);
            assert.equal(cold.base.getHash(path), operation === "create" ? null : hashFor(A), name);
            if (boundary !== "trash-error") {
                const pending = cold.journal.unsynced().find(row => row.path === path);
                assert(pending, name);
                if (!notify) assert.equal(pending.hash, hashFor(expected), name);
            }
            assert.equal(engine.hasConfirmedMatch(), false, name);
            if (boundary === "both-move") assert([...f.source].some(([p, value]) => p !== path && !p.startsWith(".obsidian/") && value === B),
                `${name}: displaced B must be preserved alongside D`);
        }
    } finally { await f.close(); }
}

async function run(): Promise<void> {
    for (const IO of [ObsetyncDesktopIO, ObsetyncMobileIO]) {
        for (const op of ["create", "replace", "delete", "binary"] as const) await check(IO, op);
        for (const notify of [false, true]) {
            await check(IO, "create", "mkdir", notify);
            await check(IO, "create", "create", notify);
        }
        await check(IO, "replace", "process");
        await check(IO, "replace", "after-read");
        await check(IO, "delete", "after-read");
        await check(IO, "delete", "before-move");
        await check(IO, "delete", "after-move");
        await check(IO, "delete", "both-move");
        await check(IO, "binary", "before-move");
        await check(IO, "binary", "after-move");
        await check(IO, "binary", "both-move");
        await check(IO, "delete", "trash");
        await check(IO, "delete", "trash-error");
        await check(IO, "binary", "create");
        for (const op of ["create", "replace", "binary"] as const) await check(IO, op, "disk-full");
        await check(IO, "binary", "disk-full-restore");
    }
}

const unfinished = () => assert.fail("pull host test stalled");
process.once("beforeExit", unfinished);
void run().finally(() => process.off("beforeExit", unfinished))
    .then(() => console.log("pull-host-race.test: passed"))
    .catch(error => { console.error(error); process.exitCode = 1; });
