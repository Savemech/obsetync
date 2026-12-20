import assert from "node:assert/strict";
import { test } from "node:test";
import { build } from "esbuild";
import { fileURLToPath } from "node:url";

const directory = fileURLToPath(new URL("../src/", import.meta.url));
const bundle = await build({ entryPoints: [directory + "debug-modal.ts"], bundle: true, write: false,
    platform: "node", format: "esm", plugins: [{ name: "modal-host", setup(b) {
        b.onResolve({ filter: /^obsidian$/ }, () => ({ path: "obsidian", namespace: "fixture" }));
        b.onLoad({ filter: /.*/, namespace: "fixture" }, () => ({ contents: `
            export class Modal {
                constructor() { this.contentEl = globalThis.__debugModalHost.element(); }
                close() { this.onClose(); }
            }
            export class Notice { constructor(text) { globalThis.__debugModalHost.notices.push(text); } }
        ` }));
    } }] });
const { ObsetyncDebugModal } = await import("data:text/javascript;base64," +
    Buffer.from(bundle.outputFiles[0].text + "\n//# sourceURL=debug-modal-fixture.mjs").toString("base64"));
class Element {
    addClass() {}
    children = []; attrs = {}; text = ""; disabled = false; onclick;
    constructor(tag = "div", text = "") { this.tag = tag; this.text = text; }
    get textContent() { return this.text; }
    empty() { this.children = []; }
    createEl(tag, options = {}) { const node = new Element(tag, options.text ?? ""); this.children.push(node); return node; }
    createDiv(options = {}) { return this.createEl("div", options); }
    setAttribute(name, value) { this.attrs[name] = value; }
    all() { return [this, ...this.children.flatMap(child => child.all())]; }
    button(text) { const result = this.all().find(node => node.tag === "button" && node.text === text); assert(result, `missing button ${text}`); return result; }
}
const flush = () => new Promise(resolve => setImmediate(resolve));
const host = { element: () => new Element(), notices: [] };
globalThis.__debugModalHost = host;
const previousNavigator = Object.getOwnPropertyDescriptor(globalThis, "navigator");
let clipboard = "", failClipboard = false;
Object.defineProperty(globalThis, "navigator", { configurable: true, value: { clipboard: { async writeText(value) {
    if (failClipboard) throw Error("clipboard unavailable"); clipboard = value;
} } } });

test("only allowlisted summary is rendered or copied before an explicit details action", async () => {
    const secret = "TOKEN-private-https://secret.test/Notes/private.md";
    const calls = [];
    const modal = new ObsetyncDebugModal({}, { summary: { version: "1.13.1", platform: "mobile",
        pendingChanges: 3, deviceName: secret, serverUrl: secret, lastError: secret },
        loadDetailed: async live => { calls.push(live); return `Local ${secret}`; } });
    modal.onOpen();
    assert.deepEqual(calls, []);
    assert(!modal.contentEl.all().some(node => node.text.includes(secret)));
    const summary = modal.contentEl.all().find(node => node.tag === "pre");
    assert.equal(summary.attrs.tabindex, "0"); assert(summary.attrs["aria-label"]);
    assert(modal.contentEl.all().some(node => /clipboard.*other apps/i.test(node.text)));
    await modal.contentEl.button("Copy summary").onclick();
    assert.match(clipboard, /Pending changes: 3/); assert(!clipboard.includes(secret));
    modal.contentEl.button("Show local details").onclick(); await flush();
    assert.deepEqual(calls, [false]); assert(modal.contentEl.all().some(node => node.text.includes(secret)));
    await modal.contentEl.button("Copy summary").onclick();
    assert(!clipboard.includes(secret), "copy button exposed the detailed report");
    modal.onClose(); assert.equal(modal.contentEl.all().length, 1);
});

test("connection check requires confirmation, cancel and close do not run it", async () => {
    const calls = []; let resolve;
    const pending = new Promise(done => { resolve = done; });
    const modal = new ObsetyncDebugModal({}, { summary: {}, loadDetailed: live => { calls.push(live); return pending; } });
    modal.onOpen(); modal.contentEl.button("Run connection check").onclick();
    assert.deepEqual(calls, []);
    assert(modal.contentEl.all().some(node => /contacts your configured server/i.test(node.text)));
    modal.contentEl.button("Cancel").onclick(); assert.deepEqual(calls, []);
    modal.contentEl.button("Run connection check").onclick();
    const confirm = modal.contentEl.button("Run connection check now");
    confirm.onclick(); confirm.onclick(); assert.deepEqual(calls, [true]);
    modal.onClose(); resolve("late /private/secret.md"); await flush();
    assert.equal(modal.contentEl.all().length, 1, "late response changed a closed modal");
});

test("explicit local test results open immediately without a misleading summary or network check", async () => {
    const modal = new ObsetyncDebugModal({}, "Legacy /private/secret.md"); modal.onOpen();
    assert(modal.contentEl.all().some(node => node.text.includes("/private/secret.md")));
    assert(!modal.contentEl.all().some(node => node.text.includes("support summary")));
    assert(!modal.contentEl.all().some(node => node.text === "Run connection check"));
    assert(modal.contentEl.all().some(node => /clipboard.*other apps/i.test(node.text)));
    await modal.contentEl.button("Copy local results").onclick();
    assert.equal(clipboard, "Legacy /private/secret.md");
    failClipboard = true; await modal.contentEl.button("Copy local results").onclick(); failClipboard = false;
    assert(host.notices.includes("Clipboard unavailable — select the results manually."));
    modal.onClose();
    modal.onOpen();
    assert(modal.contentEl.all().some(node => /no longer available/i.test(node.text)));
    assert(!modal.contentEl.all().some(node => node.text.includes("support summary")));
    modal.onClose();
});

test("failed local gathering never displays its arbitrary error text", async () => {
    const secret = "TOKEN-inside-private-Notes/secret.md";
    const modal = new ObsetyncDebugModal({}, { summary: {}, loadDetailed: async () => { throw Error(secret); } });
    modal.onOpen(); modal.contentEl.button("Show local details").onclick(); await flush();
    assert(modal.contentEl.all().some(node => node.text === "Could not gather details. Try again."));
    assert(!modal.contentEl.all().some(node => node.text.includes(secret)));
    modal.onClose();
});

test.after(() => {
    if (previousNavigator) Object.defineProperty(globalThis, "navigator", previousNavigator);
    else Reflect.deleteProperty(globalThis, "navigator");
    delete globalThis.__debugModalHost;
});
