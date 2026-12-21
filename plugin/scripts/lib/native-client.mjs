// Shared host shell for the isolated first-merge and first-pull tests.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { createRequire } from "node:module";
import { lstat, mkdtemp, readFile, realpath, rm } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";

const plugin = fileURLToPath(new URL("../../", import.meta.url));
const owned = [];
export async function temporaryDirectory() {
    const path = await mkdtemp("/tmp/obsetync-native-root-client-"), info = await lstat(path);
    assert.equal(await realpath(path), path);
    assert.equal(info.mode & 0o777, 0o700);
    owned.push({ path, info });
    return path;
}
async function cleanup({ path, info }) {
    const now = await lstat(path);
    assert(now.isDirectory() && now.ino === info.ino && now.dev === info.dev && now.uid === info.uid);
    assert.equal(await realpath(path), path);
    await rm(path, { recursive: true });
}

export async function bundleClient(runtime) {
    assert(runtime === "desktop" || runtime === "mobile");
    const mobile = runtime === "mobile";
    globalThis.window = globalThis;
    globalThis.WebSocket = undefined;
    const outfile = join(await temporaryDirectory(), "client.cjs");
    await build({ absWorkingDir: plugin, bundle: true, platform: "node", format: "cjs", target: "node20", outfile,
        stdin: { resolveDir: plugin, contents: `
            export { ObsetyncApi } from "./src/api";
            export { ObsetyncSyncEngine } from "./src/sync";
            export { ObsetyncDesktopIO, ObsetyncMobileIO } from "./src/platform";
            export { ObsetyncSyncBase, SYNC_BASE_STORE_PATH } from "./src/sync-base";
            export { ObsetyncJournal, JOURNAL_STORE_PATH } from "./src/journal";
            export { RootIntentStore } from "./src/root-intent";
            export { captureRootStreamScope } from "./src/root-stream-scope";
            export { rebuildRootTreeFromBase } from "./src/root-tree-repair";
            export { configureHashTuning } from "./src/hash-runtime";
            export { perfTrace } from "./src/perf-trace";
            export { resourceProfilesFor, ResourceVisibilityGate } from "./src/resource-governor";
            export { configureTransientMemory, transientMemorySnapshot } from "./src/transient-memory";
            export { SyncMemoryArbiter } from "./src/sync-memory-arbiter";
            export { disposeWorkScheduler } from "./src/work-scheduler";
            export { createNativeRootFixtureHost, configureNativeRootFixtureTuning, waitForLocalVerification } from "./scripts/lib/native-root-fixture.mjs";
        ` },
        plugins: [{ name: "native-client-shell", setup(builder) {
            builder.onResolve({ filter: /^obsidian$/ }, () => ({ path: "obsidian", namespace: "shell" }));
            builder.onLoad({ filter: /.*/, namespace: "shell" }, () => ({ contents: `
                export class TAbstractFile {} export class TFile extends TAbstractFile {}
                export class Notice { setMessage() {} hide() {} }
                export const Platform = { isDesktop: ${!mobile}, isDesktopApp: ${!mobile}, isMobile: ${mobile}, isMobileApp: ${mobile} };
                export const requestUrl = params => globalThis.__nativeRootRequestUrl(params);
            ` }));
        } }],
    });
    return createRequire(import.meta.url)(outfile);
}

export async function cleanupClientDirectories() {
    await Promise.all(owned.splice(0).map(cleanup));
}

export async function loadWasm(wasmDir, variant) {
    const stem = join(wasmDir ?? join(plugin, "wasm"), variant);
    const source = await readFile(stem + ".js");
    const bytes = await readFile(stem + "_bg.wasm");
    // wasm-bindgen reuses the first instance. Different builds can have identical JS.
    const digest = createHash("sha256").update(bytes).digest("hex");
    const wasm = await import("data:text/javascript;base64," + source.toString("base64") + "#" + digest);
    await wasm.default({ module_or_path: bytes });
    return wasm;
}

export async function connectDevice(client, server, apis, vaultId, runtime, name, saved) {
    const e = saved?.enrollment ?? await server.enroll(name, client.ObsetyncApi);
    const transport = saved?.transport ?? { wireVersion: e.wire_version, esPub: e.Es_pub_initial,
        esPubValidUntil: e.Es_pub_valid_until, lastOutgoingSeq: 0 };
    const api = new client.ObsetyncApi(server.syncUrl, e.server_box_pub, e.bearer_token, {
        get: () => ({ ...transport }), update: async patch => { Object.assign(transport, patch); },
    }, runtime);
    apis.push(api);
    assert.equal((await api.negotiateTreeVersion(vaultId)).currentVersion, 1);
    const offer = await api.negotiateRootOutcomes(true);
    assert(offer);
    const settings = { serverUrl: server.syncUrl, serverBoxPub: e.server_box_pub, vaultId,
        deviceId: e.device_id, enrolled: true, bearerToken: e.bearer_token };
    const scope = client.captureRootStreamScope(settings, api, api.baseUrl);
    return { api, saved: { enrollment: e, transport }, incarnation: offer.serverIncarnation,
        identity: { vaultId, deviceId: e.device_id, scopeHash: scope.scopeHash,
        assertApiScope: () => scope.assertCurrent(settings, api, api.baseUrl) } };
}
