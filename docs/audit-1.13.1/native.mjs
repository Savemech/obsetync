// Standalone test processes only. The caller supplies its own isolated loopback bridge.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { resolve } from "node:path";

const require = createRequire(resolve("plugin/package.json"));
assert.equal(require("./package.json").version, "1.13.1");
export const asModule = bytes => import("data:text/javascript;base64," + Buffer.from(bytes).toString("base64"));

export async function publishedWasm(directory) {
    async function checked(file, sum) {
        const bytes = await readFile(resolve(directory, file));
        assert.equal(createHash("sha256").update(bytes).digest("hex"), sum, file);
        return bytes;
    }
    const wasm = await asModule(await checked("sync_core.js", "2feda0699454d1302887bb098c00b140196987dd0c3c5adc322809142aab21d2"));
    wasm.initSync({ module: await checked("sync_core_bg.wasm", "b1af9cf359f31f32d5ba179708fec1c998593b9ab73274fd2e6a6c597fa4b6a9") });
    return wasm;
}

const bundle = await require("esbuild").build({
    entryPoints: ["plugin/src/api.ts"], write: false, platform: "node", format: "esm", bundle: true,
    plugins: [{ name: "loopback", setup(b) {
        b.onResolve({ filter: /^obsidian$/ }, () => ({ path: "obsidian", namespace: "owned" }));
        b.onLoad({ filter: /.*/, namespace: "owned" }, () => ({
            contents: "export const requestUrl = arg => globalThis.localFixture.requestUrl(arg);",
        }));
    } }],
});
export const { ObsetyncApi } = await asModule(bundle.outputFiles[0].contents);
globalThis.window = globalThis;

export function deviceApi(server, enrollment, transport = {}) {
    globalThis.localFixture = server;
    if (!transport.wireVersion) Object.assign(transport, { wireVersion: enrollment.wire_version,
        esPub: enrollment.Es_pub_initial, esPubValidUntil: enrollment.Es_pub_valid_until, lastOutgoingSeq: 0 });
    return new ObsetyncApi(server.syncUrl, enrollment.server_box_pub, enrollment.bearer_token,
        { get: () => ({ ...transport }), update: async patch => { Object.assign(transport, patch); } }, "desktop");
}

export async function publish(wasm, api, vault, deviceId, expected, n, parent) {
    const entries = [], records = [];
    for (const [path, text] of Object.entries(expected)) {
        const data = new TextEncoder().encode(text), hash = wasm.wasm_hash(data);
        entries.push({ path, hash, size: data.length, mtime_ms: 1740500000000 + n });
        records.push({ kind: 0, hash, data });
    }
    await api.putObjects(records);
    const tree = new wasm.WasmTree(vault, deviceId);
    try {
        tree.rebuild_from_entries_in_version(1, JSON.stringify(entries));
        await api.putObjects(wasm.wasm_tree_committed_chunk_hashes(tree).map(hash => ({
            kind: 2, hash, data: wasm.wasm_tree_get_chunk(tree, hash),
        })));
        await api.putRoot(vault, tree.root_bytes(), parent);
        const root = tree.root_hash_hex();
        assert.equal(wasm.wasm_root_hash_from_bytes(await api.getRoot(vault)), root);
        return { root, expected };
    } finally { tree.free(); }
}
