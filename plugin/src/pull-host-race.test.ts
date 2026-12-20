import { strict as assert } from "node:assert";
import { blake3 } from "@noble/hashes/blake3";
import { fixture, hashFor } from "./engine-root-test-fixture";
import { ObsetyncDesktopIO, ObsetyncMobileIO } from "./platform";
import { reserveTransientScope } from "./transient-memory";

type Operation = "create" | "replace" | "delete" | "binary";
type Boundary = "mkdir" | "create" | "after-read" | "process" | "trash" | "trash-error";
const A = 65, B = 66, C = 67;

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
        let injected = false, downloaded = false, afterRead = false;
        let writes = 0, removes = 0, creates = 0, updates = 0, parentStats = 0;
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
                if (p === path && afterRead) await edit("after-read");
                const current = f.source.get(p);
                const mtime = current === B && operation !== "create" ? A : current;
                return current === undefined ? null : { type: "file", size: 1, mtime };
            },
            async exists(p: string) { return f.source.has(p); },
            async readBinary(p: string) {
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
            async remove(p: string) { if (p === path) removes++; f.source.delete(p); },
            async writeBinary(p: string, bytes: ArrayBuffer) {
                if (p === path) writes++;
                f.source.set(p, new Uint8Array(bytes)[0]);
            },
        };
        const vault = {
            adapter, getFiles: f.app.vault.getFiles,
            async createBinary(p: string, bytes: ArrayBuffer) {
                creates++;
                await edit("create");
                if (f.source.has(p)) throw new Error("file already exists");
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
        if (!boundary) {
            assert.equal(f.source.get(path), deleting ? undefined : C, name);
            assert.deepEqual(trash, deleting || operation === "binary" ? [A] : [], name);
            assert.equal(creates, operation === "create" || operation === "binary" ? 1 : 0, name);
            assert.equal(updates, operation === "replace" ? 1 : 0, name);
            assert.equal(cold.base.treeBaseRoot, toRoot, name);
            assert.equal(cold.base.getHash(path), deleting ? null : hashFor(C), name);
            assert.equal(cold.journal.unsyncedCount(), 0, name);
        } else if (deleting && !f.source.has(path)) {
            assert.notEqual(boundary, "trash-error", name);
            assert.deepEqual(trash, [B], name);
            assert.equal(cold.base.treeBaseRoot, toRoot, name);
            assert.equal(cold.base.getEntry(path), null, name);
        } else {
            assert.equal(f.source.get(path), B, name);
            assert.equal(cold.base.treeBaseRoot, before, name);
            assert.equal(cold.base.getHash(path), operation === "create" ? null : hashFor(A), name);
            assert.deepEqual(trash, operation === "binary" ? [A] : [], name);
            if (boundary !== "trash-error") {
                const pending = cold.journal.unsynced().find(row => row.path === path);
                assert(pending, name);
                if (!notify) assert.equal(pending.hash, hashFor(B), name);
            }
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
        await check(IO, "delete", "trash");
        await check(IO, "delete", "trash-error");
        await check(IO, "binary", "create");
    }
}

const unfinished = () => assert.fail("pull host test stalled");
process.once("beforeExit", unfinished);
void run().finally(() => process.off("beforeExit", unfinished))
    .then(() => console.log("pull-host-race.test: passed"))
    .catch(error => { console.error(error); process.exitCode = 1; });
