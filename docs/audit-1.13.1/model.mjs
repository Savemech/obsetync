// Test-only adapter, source and segmented store. Nothing is mounted or sent to a server.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { resolve } from "node:path";

const require = createRequire(resolve("plugin/package.json"));
const { build } = require("esbuild");
assert.equal(require("./package.json").version, "1.13.1");
const { outputFiles } = await build({
    stdin: { resolveDir: resolve("plugin/src"), contents: `
        export { fixture, hashFor, pathAt, rows } from "./engine-root-test-fixture";
        export { findConflicts, ObsetyncConflictModal, conflictCopyPath } from "./conflict-ui";
        export { SyncStatusPresenter } from "./sync-status";
        export { ObsetyncMobileIO, ObsetyncDesktopIO } from "./platform";
        export { planMetadataScan } from "./scan-planner";
        export { ObsetyncApi } from "./api";
        export { resourceProfilesFor } from "./resource-governor";
        export { configureHashTuning } from "./hash-runtime";
        export { configureTransientMemory, transientMemorySnapshot } from "./transient-memory";
        export { JOURNAL_STORE_PATH } from "./journal";
        export { PullEchoTracker } from "./pull-echo";
        export { buttons, TFile } from "obsidian";
    ` },
    platform: "node", bundle: true, format: "esm", write: false,
    plugins: [{ name: "memory-only", setup(b) {
        b.onResolve({ filter: /^obsidian$/ }, () => ({ path: "obsidian", namespace: "mock" }));
        b.onLoad({ filter: /.*/, namespace: "mock" }, () => ({ contents: `
            export class Notice {} export class TFile {} export class TAbstractFile {}
            export function requestUrl() { throw Error("offline"); }
            export const Platform = {}, buttons = new Map();
            class El { empty() {} createDiv() { return this } createEl() { return this } }
            export class Modal { contentEl = new El(); close() { this.onClose() } }
            export class Setting {
                setName() { return this } setDesc() { return this }
                addButton(f) {
                    f({ setButtonText(t) { this.t = t; return this }, onClick(cb) { buttons.set(this.t, cb) } });
                    return this;
                }
            }
        ` }));
    } }],
});
// Name the in-memory bundle so the intentional read error doesn't print a multi-MB data URL.
const source = outputFiles[0].text + "\n//# sourceURL=obsetync-audit-fixture.mjs";
export const api = await import("data:text/javascript;base64," + Buffer.from(source).toString("base64"));
