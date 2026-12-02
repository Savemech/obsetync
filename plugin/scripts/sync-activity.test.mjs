import assert from "node:assert/strict";
import test from "node:test";
import { build } from "esbuild";

const bundle = await build({ entryPoints: ["src/sync-activity.ts"], bundle: true, write: false,
    format: "esm", plugins: [{ name: "modal-host", setup(build) {
        build.onResolve({ filter: /^obsidian$/ }, () => ({ path: "obsidian", namespace: "mock" }));
        build.onLoad({ filter: /.*/, namespace: "mock" }, () => ({ contents:
            "export class Modal {} export class Setting {}" }));
    } }] });
const { FileHistoryModal } = await import("data:text/javascript;base64," +
    Buffer.from(bundle.outputFiles[0].contents).toString("base64"));

class Element {
    children = [];
    createDiv() { return this.createEl("div"); }
    createEl(tag, props) {
        const child = Object.assign(new Element(), { tag, text: props?.text });
        this.children.push(child);
        return child;
    }
    setAttribute() {}
    setText(text) { this.text = text; }
    empty() { this.children = []; }
    click() { return this.onclick(); }
    find(label) { return this.text === label ? this : this.children.map(c => c.find(label)).find(Boolean); }
}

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

test("a matching text revision is previewed before creating a separate copy", async () => {
    const calls = [];
    const plugin = {
        getRootHistory: async () => [{ root: "root", created_ms: 100 }],
        readHistoryPage: async () => ({ deltas: [
            { action: "modified", path: "a.md", hash: "h", size: 3 },
            { action: "modified", path: "b.md", hash: "other", size: 9 },
        ], nextCursor: null }),
        readHistoryText: async (...args) => { calls.push(args); return "old"; },
        restoreHistoryCopy: async (...args) => { calls.push(args); return "a (restored).md"; },
    };
    const modal = new FileHistoryModal({}, plugin, "a.md", () => {});
    modal.contentEl = new Element();
    modal.onOpen();
    await new Promise(resolve => setImmediate(resolve));
    await modal.contentEl.find("Preview version").click();
    assert.deepEqual(calls, [["h", 3]]);
    assert.ok(modal.contentEl.find("old"));
    await modal.contentEl.find("Restore a copy in vault root").click();
    assert.deepEqual(calls[1], ["a.md", "old"]);
    modal.onClose();
});
