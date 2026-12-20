import { strict as assert } from "node:assert";
import type { App } from "obsidian";
import { ObsetyncDesktopIO, ObsetyncMobileIO } from "./platform";
import { isPendingRemovalPath } from "./pull-removal";

const directory = ".obsidian/plugins/obsetync/pending-removal-v1";
const source = "notes/chapter.md";
const encode = (text: string) => new TextEncoder().encode(text).buffer;
type IO = typeof ObsetyncDesktopIO | typeof ObsetyncMobileIO;

function fixture(Host: IO) {
    const files = new Map([[source, "A"]]);
    const trash: string[] = [];
    let folder = false;
    const adapter = {
        async mkdir(path: string) { assert.equal(path, directory); folder = true; },
        async list(path: string) {
            assert.equal(path, directory);
            return { files: [...files.keys()].filter(file => file.startsWith(directory + "/")), folders: [] };
        },
        async exists(path: string) { return path === directory ? folder : files.has(path); },
        async stat(path: string) {
            if (path === directory && folder) return { type: "folder", size: 0, mtime: 1 };
            const text = files.get(path);
            return text === undefined ? null : { type: "file", size: encode(text).byteLength, mtime: 1 };
        },
        async readBinary(path: string) { assert(files.has(path)); return encode(files.get(path)!); },
        async writeBinary(path: string, data: ArrayBuffer) {
            assert(path.startsWith(directory + "/") && path.endsWith(".json") && !files.has(path));
            files.set(path, new TextDecoder().decode(data));
        },
        async rename(path: string, target: string) {
            assert.equal(path, source);
            assert(isPendingRemovalPath(target) && !files.has(target));
            const token = target.slice(directory.length + 1, directory.length + 33);
            assert.deepEqual(JSON.parse(files.get(`${directory}/${token}.json`)!), { version: 1, path, token });
            files.set(target, files.get(path)!);
            files.delete(path);
        },
        async copy(path: string, target: string) {
            assert(isPendingRemovalPath(path));
            if (files.has(target)) throw new Error("occupied");
            files.set(target, files.get(path)!);
        },
        async trashLocal(path: string) {
            assert(isPendingRemovalPath(path) && files.has(path));
            trash.push(files.get(path)!); files.delete(path);
        },
        async remove(path: string) {
            assert(path.startsWith(directory + "/") && path.endsWith(".json"));
            files.delete(path);
        },
    };
    const open = () => new Host({ vault: { adapter } } as unknown as App);
    return { files, trash, adapter, open, io: open() };
}

async function compareMovedBytes(Host: IO) {
    for (const mode of ["same", "changed", "unreadable", "occupied"] as const) {
        const { adapter, files, trash, io, open } = fixture(Host);
        await io.recoverRetiredFiles();
        const rename = adapter.rename;
        adapter.rename = async (path, target) => {
            if (mode !== "same") files.set(path, "B"); // identical size and timestamp
            await rename(path, target);
        };
        let token = "";
        const result = await io.retireFile(source, async staged => {
            assert(!files.has(source) && isPendingRemovalPath(staged));
            token = staged.slice(directory.length + 1, directory.length + 33);
            if (mode === "occupied") files.set(source, "C");
            if (mode === "unreadable") throw new Error("read failed");
            return (await io.readFile(staged))[0] === 65;
        });
        assert(token);
        assert.equal(result, mode === "same");
        assert.deepEqual(trash, [mode === "same" ? "A" : "B"]);
        if (mode === "occupied") {
            assert.equal(files.get(source), "C");
            assert.equal(files.get(`notes/chapter (conflict sync ${token}).md`), "B");
        } else assert.equal(files.get(source), mode === "same" ? undefined : "B");
        assert.equal(io.hasInterruptedRemoval(), false);
        assert.deepEqual((await adapter.list(directory)).files, []);
        await open().recoverRetiredFiles();
    }
}

async function ambiguousHostFailures(Host: IO) {
    for (const fault of ["record", "rename", "copy", "trash", "after-trash"] as const) {
        const { adapter, files, trash, io, open } = fixture(Host);
        const { rename, trashLocal, copy } = adapter;
        if (fault === "record") adapter.writeBinary = async path => { files.set(path, "corrupt"); };
        if (fault === "rename") adapter.rename = async (path, target) => {
            await rename(path, target); throw new Error("unknown outcome");
        };
        if (fault === "copy") adapter.copy = async (path, target) => {
            files.set(target, "C"); await copy(path, target);
        };
        if (fault.includes("trash")) adapter.trashLocal = async path => {
            if (fault === "after-trash") await trashLocal(path);
            throw new Error("unknown outcome");
        };
        await assert.rejects(io.retireFile(source, async () => fault !== "copy"));
        assert(io.hasInterruptedRemoval());
        if (fault === "record") assert.equal(files.get(source), "A");
        else if (fault === "after-trash") assert.deepEqual(trash, ["A"]);
        else assert.equal(files.get([...files.keys()].find(isPendingRemovalPath)!), "A");
        if (fault === "copy") assert.equal(files.get(source), "C");
        const before = [...files];
        await assert.rejects(io.retireFile(source, async () => true), /pending-removal-v1/);
        const cold = open();
        await assert.rejects(cold.recoverRetiredFiles(), /pending-removal-v1/);
        assert(cold.hasInterruptedRemoval());
        assert.deepEqual([...files], before);
    }
}

async function untrustedRecovery(Host: IO) {
    const { files, adapter, io } = fixture(Host);
    await adapter.mkdir(directory);
    const token = "1".repeat(32);
    const staged = `${directory}/${token}-chapter_md.pending`;
    const record = `${directory}/${token}.json`;
    files.set(staged, "B");
    await assert.rejects(io.recoverRetiredFiles(), /pending-removal-v1/);
    for (const path of ["../escape", ".obsidian/plugins/obsetync/main.js", "template.js", "other.md"]) {
        files.set(record, JSON.stringify({ version: 1, token, path }));
        const before = [...files];
        await assert.rejects(io.recoverRetiredFiles(), /pending-removal-v1/);
        assert.deepEqual([...files], before);
    }
    files.clear(); // simulate manual recovery on an isolated copy
    await io.recoverRetiredFiles();
    assert(!io.hasInterruptedRemoval());
}

async function unavailableDirectory(Host: IO) {
    const { files, adapter, io } = fixture(Host);
    const { mkdir, exists } = adapter;
    adapter.mkdir = adapter.list = async () => { throw new Error("storage unavailable"); };
    // No directory is required until an actual file needs to be moved.
    await io.recoverRetiredFiles();
    adapter.exists = async () => { throw Object.assign(new Error(), { code: "ENOENT" }); };
    await io.recoverRetiredFiles();
    adapter.exists = exists;
    for (const path of ["../out", "a/../b", ".TRASH/file", ".Obsidian/plugins/obsetync/main.js"]) {
        assert.equal(await io.retireFile(path, async () => true), false);
    }
    await assert.rejects(io.retireFile(source, async () => true), /storage unavailable/);
    assert(io.hasInterruptedRemoval());
    await io.recoverRetiredFiles();
    assert(!io.hasInterruptedRemoval());
    await mkdir(directory);
    await assert.rejects(io.recoverRetiredFiles(), /private copy.*pending-removal-v1.*\.trash/);
    assert(io.hasInterruptedRemoval());
    assert.deepEqual([...files], [[source, "A"]]);
}

async function replacementWindow(Host: IO) {
    for (const writes of [true, false]) {
        const { io, open, files, trash } = fixture(Host);
        const replacing = io.retireFile(source, async () => true, async () => {
            assert(!files.has(source));
            assert.equal(files.get([...files.keys()].find(isPendingRemovalPath)!), "A");
            await assert.rejects(open().recoverRetiredFiles(), /pending-removal-v1/);
            if (writes) files.set(source, "C");
            else {
                // A competing creation can win the last gap, even if the host reports ENOSPC.
                files.set(source, "B");
                throw new Error("replacement unavailable");
            }
        });
        if (writes) assert(await replacing);
        else await assert.rejects(replacing, /replacement unavailable/);
        assert.equal(io.hasInterruptedRemoval(), false);
        assert.deepEqual([...files], [[source, writes ? "C" : "B"]]);
        assert.deepEqual(trash, ["A"]);
        await open().recoverRetiredFiles();
    }
}

async function privateNamesMustStayOwned(Host: IO) {
    const { adapter, files, io } = fixture(Host);
    const { writeBinary } = adapter;
    adapter.writeBinary = async (path, data) => {
        await writeBinary(path, data);
        const { token } = JSON.parse(files.get(path)!);
        files.set(`${directory}/${token}-chapter_md.pending`, "occupied");
    };
    await assert.rejects(io.retireFile(source, async () => true), /pending-removal-v1/);
    assert(io.hasInterruptedRemoval());
    assert.equal(files.get(source), "A");
    assert.equal(files.get([...files.keys()].find(isPendingRemovalPath)!), "occupied");

    const next = fixture(Host);
    await assert.rejects(next.io.retireFile(source, async staged => {
        const record = staged.slice(0, directory.length + 33) + ".json";
        next.files.set(record, "altered");
        return false;
    }), /pending-removal-v1/);
    assert.equal(next.files.get(source), "A");
    assert([...next.files.values()].includes("altered"));
    assert(next.io.hasInterruptedRemoval());
}

async function run() {
    for (const Host of [ObsetyncDesktopIO, ObsetyncMobileIO]) {
        await compareMovedBytes(Host);
        await ambiguousHostFailures(Host);
        await untrustedRecovery(Host);
        await unavailableDirectory(Host);
        await privateNamesMustStayOwned(Host);
        await replacementWindow(Host);
    }
    console.log("pull-removal.test: moved bytes, exclusive recovery and interrupted operations passed on both hosts");
}

void run().catch(error => { console.error(error); process.exitCode = 1; });
