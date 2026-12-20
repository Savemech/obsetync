import assert from "node:assert/strict";
import test from "node:test";
import { build } from "esbuild";
import { resolve } from "node:path";

const bundle = await build({ entryPoints: ["src/sync-activity.ts"], bundle: true, write: false,
    format: "esm", plugins: [{ name: "modal-host", setup(build) {
        build.onResolve({ filter: /^obsidian$/ }, () => ({ path: "obsidian", namespace: "mock" }));
        build.onLoad({ filter: /.*/, namespace: "mock" }, () => ({ contents:
            `export class Modal { constructor(app) { this.app = app; } }
             export class Setting {
               constructor(el) { this.el = el; } setName() { return this; } setDesc() { return this; }
               addText(fn) { const inputEl = this.el.createEl("input");
                 fn({ inputEl, setPlaceholder(v) { inputEl.placeholder = v; return this; },
                   onChange(cb) { inputEl.oninput = () => cb(inputEl.value); return this; } }); return this; }
             }` }));
    } }] });
const { ActivityModal, FileHistoryModal, FullScanModal } = await import("data:text/javascript;base64," +
    Buffer.from(bundle.outputFiles[0].contents).toString("base64"));

class Element {
    addClass() {}
    children = [];
    createDiv() { return this.createEl("div"); }
    createEl(tag, props) {
        const child = Object.assign(new Element(), { tag, text: props?.text });
        this.children.push(child);
        return child;
    }
    setAttribute(name, value) { (this.attributes ??= {})[name] = value; }
    setText(text) { this.text = text; }
    empty() { this.children = []; }
    click() { return this.onclick?.({ preventDefault() {} }); }
    find(label) { return this.text === label ? this : this.children.map(c => c.find(label)).find(Boolean); }
}

test("full rescan lists bounded pages, requires confirmation and releases a cancelled review", () => {
    const components = Array.from({ length: 26 }, (_, i) =>
        ({ path: `folder/${i}.md`, action: i === 0 ? "deleted" : "created" }));
    const calls = [];
    function open() {
        const modal = new FullScanModal({}, "fixture vault", { components, created: 25, modified: 0, deleted: 1 },
            () => calls.push("confirmed"), submitted => calls.push(submitted));
        modal.close = () => modal.onClose();
        modal.contentEl = new Element();
        modal.onOpen();
        return modal.contentEl;
    }
    const el = open(), confirm = el.find("Scan and sync including 1 deletions");
    assert.ok(el.find("deleted · folder/0.md"));
    assert.equal(el.find("created · folder/25.md"), undefined);
    el.find("Next").click();
    assert.ok(el.find("created · folder/25.md"));
    assert.ok(el.find("26–26 of 26 paths"));
    el.find("Previous").click();
    assert.ok(el.find("1–25 of 26 paths"));
    assert.deepEqual(calls, []);
    el.find("Cancel").click();
    confirm.click();
    assert.deepEqual(calls, [false]);
    const submit = open().find("Scan and sync including 1 deletions");
    submit.click(); submit.click();
    assert.deepEqual(calls, [false, true, "confirmed"]);
});

test("deleted path search follows the pinned cursor and opens history for the selected file", async () => {
    const calls = [];
    let opened;
    const plugin = {
        getRootHistory: async () => [{ root: "root", created_ms: 100 }],
        readHistoryPage: async (entry, cursor) => {
            calls.push([entry.root, cursor]);
            return cursor ? { deltas: [{ action: "deleted", path: "a.md" }], nextCursor: null }
                : { deltas: [{ action: "modified", path: "other.md" }], nextCursor: "second" };
        },
        showHistory: path => { opened = path; },
    };
    const modal = new FileHistoryModal({}, plugin, null, () => {});
    modal.contentEl = new Element();
    modal.onOpen();
    await modal.contentEl.find("Search recent revisions").click();
    assert.deepEqual(calls, [["root", null], ["root", "second"]]);
    assert.ok(modal.contentEl.find("1 matches across 1 recent revisions."));
    modal.contentEl.find("Earlier versions").click();
    assert.equal(opened, "a.md");
    modal.onClose();
});

test("deleted search stops at 50 matches and tells the user to narrow it", async () => {
    let pages = 0;
    const plugin = { getRootHistory: async () => [{ created_ms: 100 }],
        readHistoryPage: async () => { pages++; return { deltas: Array.from({ length: 60 }, (_, i) =>
            ({ action: "deleted", path: `folder/${i}.md` })), nextCursor: "more" }; } };
    const modal = new FileHistoryModal({}, plugin, null, () => {});
    modal.contentEl = new Element(); modal.onOpen();
    await modal.contentEl.find("Search recent revisions").click();
    assert.equal(pages, 1);
    assert.ok(modal.contentEl.find("Showing the 50 newest matches. Narrow the path to search again."));
    modal.onClose();
});

test("closing while a diff page is in flight stops history traversal", async () => {
    let finish, started;
    const ready = new Promise(resolve => { started = resolve; });
    const plugin = { getRootHistory: async () => [{}], readHistoryPage: () => {
        started();
        return new Promise(resolve => { finish = resolve; });
    } };
    const modal = new FileHistoryModal({}, plugin, null, () => {});
    modal.contentEl = new Element();
    modal.onOpen();
    const search = modal.contentEl.find("Search recent revisions").click();
    await ready;
    modal.onClose();
    finish({ deltas: [], nextCursor: "unused" });
    await search;
    assert.deepEqual(modal.contentEl.children, []);
});

test("history waits to render a completed page until visible and closing cancels the wait", async () => {
    const oldDocument = globalThis.document;
    const listeners = new Set();
    globalThis.document = { hidden: false, addEventListener(_name, cb) { listeners.add(cb); },
        removeEventListener(_name, cb) { listeners.delete(cb); } };
    try {
        for (const close of [false, true]) {
            let finish, started;
            const ready = new Promise(resolve => { started = resolve; });
            const plugin = { getRootHistory: async () => [{ created_ms: 100 }], readHistoryPage: () => {
                started(); return new Promise(resolve => { finish = resolve; });
            } };
            const modal = new FileHistoryModal({}, plugin, null, () => {});
            modal.contentEl = new Element(); modal.onOpen();
            const search = modal.contentEl.find("Search recent revisions").click();
            await ready;
            globalThis.document.hidden = true;
            finish({ deltas: [{ action: "deleted", path: "a.md" }], nextCursor: null });
            await new Promise(resolve => setImmediate(resolve));
            assert.equal(modal.contentEl.find("Earlier versions"), undefined);
            if (close) modal.onClose();
            else { globalThis.document.hidden = false; for (const cb of [...listeners]) cb(); }
            await search;
            if (!close) { assert.ok(modal.contentEl.find("Earlier versions")); modal.onClose(); }
            assert.equal(listeners.size, 0);
            globalThis.document.hidden = false;
        }
    } finally { globalThis.document = oldDocument; }
});

test("a matching text revision is previewed before creating a separate copy", async () => {
    const calls = [];
    let opened;
    const plugin = {
        getRootHistory: async () => [{ root: "root", created_ms: 100 }],
        readHistoryPage: async () => ({ deltas: [
            { action: "modified", path: "a.md", hash: "h", size: 3 },
            { action: "modified", path: "b.md", hash: "other", size: 9 },
        ], nextCursor: null }),
        readHistoryText: async (...args) => { calls.push(args); return "old"; },
        restoreHistoryCopy: async (...args) => { calls.push(args); return "a (restored).md"; },
    };
    const modal = new FileHistoryModal({ workspace: { openLinkText: async path => { opened = path; } } }, plugin, "a.md", () => {});
    modal.contentEl = new Element();
    modal.onOpen();
    await new Promise(resolve => setImmediate(resolve));
    await modal.contentEl.find("Preview version").click();
    assert.deepEqual(calls, [["h", 3]]);
    assert.ok(modal.contentEl.find("old"));
    assert.ok(modal.contentEl.find("Creates a (restored <time>).md in the vault root. Existing files are not overwritten."));
    await modal.contentEl.find("Restore a copy in vault root").click();
    assert.deepEqual(calls[1], ["a.md", "old"]);
    await modal.contentEl.find("Open a (restored).md").click();
    assert.equal(opened, "a (restored).md");
    modal.onClose();
});

test("history explains text size and format limits, including 64 KiB boundary", async () => {
    for (const [name, size, canPreview] of [["a.md", 65536, true], ["a.md", 65537, false], ["a.pdf", 1, false]]) {
        const plugin = { getRootHistory: async () => [{ created_ms: 100 }],
            readHistoryPage: async () => ({ deltas: [{ action: "modified", path: name, hash: "h", size }], nextCursor: null }) };
        const modal = new FileHistoryModal({}, plugin, name, () => {});
        modal.contentEl = new Element(); modal.onOpen();
        await new Promise(resolve => setImmediate(resolve));
        assert.equal(!!modal.contentEl.find("Preview version"), canPreview);
        assert.equal(!!modal.contentEl.find("Preview and copy support Markdown or text up to 64 KiB. Try another version or the server version explorer."), !canPreview);
        modal.onClose();
    }
});

test("activity stops its timer while hidden and keeps the query input", () => {
    const oldDocument = globalThis.document, oldWindow = globalThis.window;
    let visibility, currentTimer, starts = 0, renders = 0;
    globalThis.document = { hidden: false, addEventListener(_name, cb) { visibility = cb; },
        removeEventListener(_name, cb) { assert.equal(cb, visibility); visibility = undefined; } };
    globalThis.window = { setInterval(fn) { currentTimer = fn; return ++starts; }, clearInterval() { currentTimer = undefined; } };
    try {
        const plugin = { settings: { deviceName: "phone" }, activityStatus() { renders++; return "sync"; },
            syncEngineOrNull: () => null, showHistory() {} };
        const modal = new ActivityModal({}, plugin); modal.contentEl = new Element(); modal.onOpen();
        assert.equal(starts, 1); assert.equal(renders, 1);
        const input = modal.contentEl.children.find(c => c.tag === "input");
        assert.equal(input.attributes["aria-label"], "Find a queued file by name or exact path");
        input.value = "meeting"; input.oninput();
        globalThis.document.hidden = true; visibility();
        assert.equal(currentTimer, undefined);
        const hiddenRenders = renders; input.oninput(); assert.equal(renders, hiddenRenders);
        globalThis.document.hidden = false; visibility();
        assert.equal(input.value, "meeting"); assert.equal(renders, hiddenRenders + 1);
        modal.onClose(); assert.equal(visibility, undefined); assert.equal(currentTimer, undefined);
    } finally { globalThis.document = oldDocument; globalThis.window = oldWindow; }
});

test("queue preview searches only a bounded prefix and exact paths use the full queue", async () => {
    const result = await build({ stdin: { resolveDir: resolve("src"), contents: 'export { fixture } from "./engine-root-test-fixture";' },
        bundle: true, write: false, platform: "node", format: "esm", plugins: [{ name: "host", setup(b) {
            b.onResolve({ filter: /^obsidian$/ }, () => ({ path: "obsidian", namespace: "mock" }));
            b.onLoad({ filter: /.*/, namespace: "mock" }, () => ({ contents:
                'export class TFile {} export class TAbstractFile {} export class Notice {} export const Platform = {}; export function requestUrl() { throw Error("offline") }' }));
        } }] });
    const { fixture } = await import("data:text/javascript;base64," + Buffer.from(result.outputFiles[0].text).toString("base64"));
    const f = await fixture(0);
    try {
        const { engine } = await f.create("preview", { active: false });
        for (let i = 0; i < 1000; i++) engine.pendingChanges.add({ action: "modified", path: `notes/note-${i}.md` }, i + 1);
        engine.pendingChanges.add({ action: "created", path: "late/Secret.md" }, 1001);
        engine.pendingChanges.add({ action: "created", path: "Root.md" }, 1002);
        const limited = engine.pendingPreview("secret");
        assert.deepEqual([limited.rows.length, limited.scanned, limited.total, limited.exact], [0, 1000, 1002, false]);
        const exact = engine.pendingPreview("late/Secret.md");
        assert.deepEqual([exact.rows.length, exact.scanned, exact.total, exact.exact], [1, 1, 1002, true]);
        assert.equal(engine.pendingPreview("./Root.md").rows.length, 1);
        const matches = engine.pendingPreview("NOTE-");
        assert.equal(matches.rows.length, 30);
        assert.equal(matches.scanned, 30);
    } finally { await f.close(); }
});
