import assert from "node:assert/strict";
import test from "node:test";
import { build } from "esbuild";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../", import.meta.url));
let buttons = new Map(), messages = [];
class Element {
    addClass() {}
    constructor() { this.children = []; this.text = ""; }
    empty() { this.children = []; this.text = ""; }
    setText(text) { this.text = text; messages.push(text); }
    createDiv() { const el = new Element(); this.children.push(el); return el; }
    createEl(_tag, options = {}) { const el = new Element(); el.text = options.text ?? ""; messages.push(el.text); this.children.push(el); return el; }
    setAttribute() {}
}
class Button {
    setButtonText(text) { this.text = text; return this; }
    setCta() { return this; }
    onClick(callback) { buttons.set(this.text, callback); return this; }
}
class TFile { constructor(path) { this.path = path; } }
const bundled = await build({
    absWorkingDir: root, entryPoints: ["src/conflict-ui.ts"], bundle: true,
    platform: "node", format: "esm", target: "node20", write: false, logLevel: "silent",
    plugins: [{ name: "obsidian-fixture", setup(builder) {
        builder.onResolve({ filter: /^obsidian$/ }, () => ({ path: "obsidian", namespace: "fixture" }));
        builder.onLoad({ filter: /.*/, namespace: "fixture" }, () => ({ contents: `
            export class App {}
            export const TFile = globalThis.__conflictFence.TFile;
            export class Notice { constructor(text) { globalThis.__conflictFence.messages().push(text); } }
            export class Modal {
                constructor(app) { this.app = app; this.contentEl = new globalThis.__conflictFence.Element(); }
                open() { this.onOpen(); } close() { this.onClose(); }
            }
            export class Setting {
                setName() { return this; } setDesc() { return this; }
                addButton(callback) { callback(new globalThis.__conflictFence.Button()); return this; }
            }
        `, loader: "js" }));
    } }],
});
globalThis.__conflictFence = { Element, Button, TFile, messages: () => messages };
const source = Buffer.from(bundled.outputFiles[0].contents).toString("base64");
const { ObsetyncConflictModal, conflictCopyPath, findConflicts } = await import(`data:text/javascript;base64,${source}`);
const original = "note.md", conflict = "note (conflict iPad 2026-01-02 0304).md";
const bytes = value => new TextEncoder().encode(value);
function deferred() { let resolve; const promise = new Promise(yes => { resolve = yes; }); return { promise, resolve }; }
function fixture(options = {}) {
    buttons = new Map(); messages = [];
    const files = new Map([[original, bytes("before")], [conflict, bytes("local!")]]);
    if (options.missing) files.delete(original);
    const calls = { portableReads: 0, writes: 0, deletes: 0, resolved: 0, opened: [] };
    const io = {
        listFiles: () => [...files.keys()],
        async stat(path) { const data = files.get(path); return data ? { size: data.byteLength, mtime: 1 } : null; },
        async readFile() { calls.portableReads++; throw new Error("unbounded read forbidden"); },
        async readFileIdentityVerified(path) { const value = files.get(path); if (!value) throw new Error("missing"); return value.slice(); },
        async writeFile() { calls.writes++; }, async deleteFile() { calls.deletes++; },
        ...options.io,
    };
    const app = { vault: { getAbstractFileByPath: path => files.has(path) ? new TFile(path) : null },
        workspace: { getLeaf: () => ({ openFile: async file => calls.opened.push(file.path) }) } };
    const modal = new ObsetyncConflictModal(app, io,
        [{ original: options.original === undefined ? original : options.original, preservedAs: conflict }], () => calls.resolved++);
    modal.open(); return { modal, files, calls, io };
}
const click = name => { const callback = buttons.get(name); assert(callback, `missing button ${name}`); return callback(); };

test("a missing original never permits destructive resolution", async () => {
    const f = fixture({ missing: true });
    assert(!buttons.has("Keep Remote") && !buttons.has("Keep Local"));
    await click("Compare"); await click("Open original");
    assert.equal(f.files.has(conflict), true); assert.deepEqual(f.calls.opened, []);
    assert.equal(f.calls.deletes + f.calls.writes + f.calls.portableReads, 0);
    await click("Keep both and close");
    assert.equal(f.calls.resolved, 0); assert.equal(findConflicts(f.io).length, 1);
});

test("same-size, same-mtime changes after comparison remain accessible and are never overwritten", async () => {
    const f = fixture(); await click("Compare"); f.files.set(conflict, bytes("newer!"));
    await click("Open conflict copy");
    assert.deepEqual(f.calls.opened, [conflict]);
    assert.equal(new TextDecoder().decode(f.files.get(conflict)), "newer!");
    assert.equal(f.calls.deletes + f.calls.writes, 0); assert.equal(findConflicts(f.io).length, 1);
    assert(messages.some(value => /may change|snapshot/i.test(value)), "comparison not described as a snapshot");
});

test("open both uses exact paths and does not report a resolved conflict", async () => {
    const f = fixture();
    await click("Open both files");
    assert.deepEqual(f.calls.opened, [original, conflict]);
    assert.equal(f.calls.resolved, 0);
    assert.equal(findConflicts(f.io).length, 1);
    assert.equal(f.calls.deletes + f.calls.writes, 0);
});

test("unsafe paths, large files and failed reads never use unbounded reads or alter files", async () => {
    for (const mode of ["large", "failed", "unsafe", "unavailable"]) {
        const io = mode === "large" ? { async stat() { return { size: 96 * 1024 * 1024, mtime: 1 }; } } :
            mode === "failed" ? { async readFileIdentityVerified() { throw new Error("read failed"); } } :
            mode === "unavailable" ? { async readFileIdentityVerified() { return null; } } : {};
        const f = fixture({ io, ...(mode === "unsafe" ? { original: ".obsidian/note.md" } : {}) });
        await click("Compare");
        assert.equal(f.calls.deletes + f.calls.writes + f.calls.portableReads, 0, mode);
        assert(messages.some(value => /unavailable|cannot|too large/i.test(value)), `${mode}: no explanation`);
    }
});

test("small mobile notes without range support still require the adapter's admission check", async () => {
    for (const mode of ["same", "empty", "growth", "unchecked", "large-buffer", "changed", "bad-text", "range-error"]) {
        let issued = 0;
        const f = fixture({ io: {
            async readFileIdentityVerified() { return null; },
            async openMobileRangeReader() {
                if (mode === "range-error") throw new Error("read interrupted");
                return null;
            },
            async readFileAfterStat(path, check) {
                if (mode !== "unchecked") check(mode === "growth" ? { size: 96 * 1024 * 1024, mtime: 1 } : await f.io.stat(path));
                issued++;
                const data = f.files.get(path);
                if (mode === "large-buffer") return new Uint8Array(16385).subarray(0, data.length);
                if (mode === "changed") return data.slice(1);
                if (mode === "bad-text") return data.slice().fill(255);
                return data.slice();
            },
        } });
        if (mode === "empty") f.files.set(original, new Uint8Array());
        await click("Compare");
        const valid = mode === "same" || mode === "empty";
        assert.equal(messages.some(text => text.includes("First difference")), valid, mode);
        assert.equal(issued, valid ? 2 : mode === "growth" || mode === "range-error" ? 0 : 1, mode);
        assert.equal(f.calls.portableReads + f.calls.deletes + f.calls.writes, 0);
    }
});

test("qualified mobile range comparison is bounded and releases its owners", async () => {
    let released = 0, closed = 0, max = 0;
    const f = fixture({ io: { async readFileIdentityVerified() { return null; },
        async openMobileRangeReader(path, stat) { return { size: stat.size,
            async read(offset, size) { max = Math.max(max, size); assert.equal(offset, 0);
                return { bytes: f.files.get(path).slice(), release() { released++; } }; },
            close() { closed++; } }; } } });
    await click("Compare");
    assert.equal(released, 2); assert.equal(closed, 2); assert(max <= 16384);
    assert.equal(f.calls.portableReads + f.calls.deletes + f.calls.writes, 0);
});

test("comparison distinguishes a UTF-8 BOM without changing either file", async () => {
    const f = fixture();
    f.files.set(original, new Uint8Array([0xef, 0xbb, 0xbf, ...bytes("same")]));
    f.files.set(conflict, bytes("same"));
    await click("Compare");
    assert(messages.some(value => value.includes("First difference at line 1")));
    assert.equal(f.calls.writes + f.calls.deletes + f.calls.portableReads, 0);
});

test("mobile range failures release and close without unbounded fallback", async () => {
    let closed = 0;
    const f = fixture({ io: { async readFileIdentityVerified() { return null; },
        async openMobileRangeReader() { return {
            async read() { throw new Error("range rejected"); }, close() { closed++; },
        }; } } });
    await click("Compare");
    assert.equal(closed, 1);
    assert.equal(f.calls.portableReads + f.calls.writes + f.calls.deletes, 0);
    assert(messages.some(value => /unavailable/i.test(value)));
});

test("a failed file open leaves the conflict available", async () => {
    const f = fixture({ missing: true });
    await click("Open both files");
    assert.deepEqual(f.calls.opened, []);
    assert.equal(findConflicts(f.io).length, 1);
    assert(messages.some(value => /unavailable/i.test(value)));
});

test("revoke prevents stale actions and waits for admitted reads", async () => {
    const gate = deferred(), started = deferred();
    const f = fixture({ io: { async readFileIdentityVerified() { started.resolve(); await gate.promise; return bytes("before"); } } });
    const compare = click("Compare"); await started.promise;
    const drain = f.modal.closeAndDrain(); let done = false; void drain.then(() => { done = true; });
    await Promise.resolve(); assert.equal(done, false);
    await click("Open original"); gate.resolve(); await compare; await drain;
    assert.equal(done, true); assert.equal(f.calls.deletes + f.calls.writes, 0); assert.deepEqual(f.calls.opened, []);
});

test("discovery does not infer a shortened original or treat ordinary files as conflicts", async () => {
    const path = "notes (archive)/черновик.v2.md";
    const legacy = await conflictCopyPath(path, "iPad (local)", new Date(2026, 9, 28, 12, 34));
    const digest = "notes (archive)/черновик.v2 (conflict sync " + "a".repeat(64) + ").md";
    const files = [legacy, digest, "note (selected version 1).md", "memo (conflict sync abc).md"];
    assert.deepEqual(findConflicts({ listFiles: () => files }), [
        { original: path, preservedAs: legacy }, { original: null, preservedAs: digest },
    ]);
    const f = fixture({ original: null });
    assert.equal(buttons.has("Compare"), false); assert.equal(buttons.has("Open conflict copy"), true);
    await click("Keep both and close"); assert.equal(f.calls.resolved, 0);
});

test("long legacy conflict names remain portable and never imply an original", async () => {
    const stamp = new Date(2026, 9, 28, 12, 34);
    const prefix = "notes/" + "猫".repeat(80);
    const copy = await conflictCopyPath(prefix + "a.md", "iPad", stamp);
    assert.ok(copy.startsWith("notes/") && copy.endsWith(".md") && Buffer.byteLength(copy.slice(6)) <= 255);
    assert.notEqual(copy, await conflictCopyPath(prefix + "b.md", "iPad", stamp));
    assert.notEqual(copy, await conflictCopyPath(prefix + "a.md", "iPad", new Date(+stamp + 60_000)));
    assert.deepEqual(findConflicts({ listFiles: () => [copy] }), [{ original: null, preservedAs: copy }]);
});
