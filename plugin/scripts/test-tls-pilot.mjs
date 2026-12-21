// Standalone process only. No external endpoints, production keys or vaults.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { constants } from "node:crypto";
import { channel } from "node:diagnostics_channel";
import { once } from "node:events";
import { connect as backend } from "node:net";
import { isAbsolute } from "node:path";
import { fileURLToPath } from "node:url";
import { setTimeout as sleep } from "node:timers/promises";
import { connect, createServer, setDefaultCACertificates } from "node:tls";
import { build } from "esbuild";
import { bundleClient, cleanupClientDirectories, connectDevice, loadWasm, temporaryDirectory } from "./lib/native-client.mjs";
import { startNativeRootServer } from "./lib/native-root-server.mjs";

const args = process.argv.slice(2);
assert(!args.length || (args[0] === "--binary" && isAbsolute(args[1] ?? "") &&
    (args.length === 2 || args.length === 4 && args[2] === "--wasm-dir" && isAbsolute(args[3]))),
    "usage: [--binary /absolute/path [--wasm-dir /absolute/path]]");
assert(process.env.NODE_TLS_REJECT_UNAUTHORIZED !== "0" && process.env.NODE_USE_ENV_PROXY !== "1" &&
    ![...process.execArgv, process.env.NODE_OPTIONS || ""].some(s => s.includes("--use-env-proxy")));
const host = "127.0.0.1", hybrid = "X25519MLKEM768", version = "TLSv1.3";
const { status, stdout: pem } = spawnSync("openssl", [
    "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
    "-nodes", "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
    "-keyout", "-", "-out", "-",
], { stdio: ["ignore", "pipe", "ignore"], timeout: 10000 });
assert(status === 0, "could not generate a temporary certificate with openssl req");
const cert = pem.toString().match(/-----BEGIN CERTIFICATE-----[^]+?-----END CERTIFICATE-----/)[0];
setDefaultCACertificates([cert]);

const bundle = await build({
    bundle: true, write: false, platform: "node", format: "esm",
    stdin: { resolveDir: fileURLToPath(new URL("../", import.meta.url)), contents: `
        export { ObsetyncApi } from "./src/api";
        export { ObsetyncWsChannel } from "./src/ws";
        export { blake3 } from "@noble/hashes/blake3.js";
    ` },
    plugins: [{ name: "loopback", setup(b) {
        b.onResolve({ filter: /^obsidian$/ }, () => ({ path: "obsidian", namespace: "owned" }));
        b.onLoad({ filter: /.*/, namespace: "owned" }, () => ({
            contents: "export const requestUrl = args => globalThis.pilotRequest(args);",
        }));
    } }],
});
const { ObsetyncApi, ObsetyncWsChannel, blake3 } =
    await import("data:text/javascript;base64," + Buffer.from(bundle.outputFiles[0].contents).toString("base64"));
globalThis.document = Object.assign(new EventTarget(), { visibilityState: "visible" });
globalThis.window = Object.assign(new EventTarget(), { setInterval, clearInterval, setTimeout, clearTimeout });

async function handshake(port, overrides) {
    const socket = connect({ host, port, servername: "localhost", minVersion: version,
        ca: cert, rejectUnauthorized: true, ecdhCurve: hybrid, ...overrides });
    socket.setTimeout(5000, () => socket.destroy(new Error("timeout")));
    try { await once(socket, "secureConnect"); }
    finally { socket.destroy(); }
}

function refuse(port, overrides, check) {
    return assert.rejects(handshake(port, overrides), check);
}

const sockets = new Set(), accepted = [], observed = [], upgrades = [], requests = [];
const listener = createServer({ cert, key: pem, minVersion: version, maxVersion: version,
    ecdhCurve: hybrid, secureOptions: constants.SSL_OP_NO_TICKET }, client => {
    accepted.push(client.remotePort);
    const peer = backend({ host, port: Number(target.port) });
    for (const socket of [client, peer]) {
        sockets.add(socket);
        socket.on("error", () => socket.destroy());
        socket.once("close", () => {
            sockets.delete(socket);
            (socket === client ? peer : client).destroy();
        });
    }
    client.pipe(peer).pipe(client);
});
const connected = channel("undici:client:connected");
const observe = ({ socket }) => {
    if (socket.encrypted) observed.push([socket.localPort, socket.remotePort, socket.authorized,
        socket.getProtocol(), socket.getEphemeralKeyInfo()?.name, socket.isSessionReused()]);
};
const Socket = globalThis.WebSocket;
const server = await startNativeRootServer({ binaryPath: args[1] });
const target = new URL(server.syncUrl);
let stage = "listener", writer, reader, sender, receiver;
try {
    assert(target.hostname === host && target.protocol === "http:");
    listener.listen(0, host);
    await once(listener, "listening");
    const { port } = listener.address(), origin = "https://" + host + ":" + port;
    stage = "TLS negative controls";
    await refuse(port, { minVersion: "TLSv1.2", maxVersion: "TLSv1.2", ecdhCurve: "X25519" },
        e => /alert protocol version/i.test(e.message));
    await refuse(port, { ecdhCurve: "X25519" }, e => /alert handshake failure/i.test(e.message));
    await refuse(port, { servername: "wrong.invalid" }, { code: "ERR_TLS_CERT_ALTNAME_INVALID" });
    await refuse(port, { ca: [] }, { code: "DEPTH_ZERO_SELF_SIGNED_CERT" });
    assert.equal(accepted.length, 0);

    connected.subscribe(observe);
    globalThis.WebSocket = class extends Socket {
        constructor(url) {
            const u = new URL(url);
            assert(["/api/v1/ws", "/api/v1/ws-data"].includes(u.pathname));
            assert(url === origin.replace("https:", "wss:") + u.pathname);
            super(url);
            upgrades.push(u.pathname);
        }
    };
    globalThis.pilotRequest = async ({ url, method, contentType, headers, body }) => {
        const { pathname } = new URL(url);
        assert(url === origin + pathname && (pathname === "/health" || pathname.startsWith("/api/v1/")));
        const claim = pathname === "/api/v1/enrollment/claim";
        if (pathname === "/api/v1/server-key" || pathname === "/health") {
            assert(method === "GET" && !body);
        } else {
            assert(method === "POST" && new Uint8Array(body)[0] === 3);
            assert.equal(new Headers(headers).get("content-type"), "application/octet-stream");
        }
        const fields = new Headers(headers);
        if (contentType) fields.set("content-type", contentType);
        const res = await fetch(url, { method, headers: fields, body, redirect: "error", signal: AbortSignal.timeout(10000) });
        if (claim) assert.equal(res.headers.get("cache-control"), "no-store");
        const arrayBuffer = await res.arrayBuffer();
        requests.push(pathname);
        return { status: res.status, arrayBuffer, headers: Object.fromEntries(res.headers),
            get json() { return JSON.parse(new TextDecoder().decode(arrayBuffer)); } };
    };
    async function device(name) {
        const code = await server.issueCode(name);
        const bundle = await new ObsetyncApi(origin, "", "").claimEnrollment(code, name);
        assert.equal(bundle.wire_version, "0x03");
        // Empty rotating-key cache forces authenticated bootstrap using the enrollment pin.
        const state = { wireVersion: bundle.wire_version, lastOutgoingSeq: 0 };
        return new ObsetyncApi(origin, bundle.server_box_pub, bundle.bearer_token,
            { get: () => ({ ...state }), update: async patch => { Object.assign(state, patch); } }, "desktop");
    }
    stage = "POST enrollment";
    writer = await device("writer");
    reader = await device("reader");
    stage = "HTTPS and WSS data";
    assert((await writer.ping()).ok);
    const data = Uint8Array.from({ length: 220_000 }, (_, i) => i % 251);
    const hash = Buffer.from(blake3(data)).toString("hex");
    assert.deepEqual(await writer.checkContent([hash]), [hash]);
    await writer.putObjects([{ kind: 0, hash, data }]);
    const result = await reader.getObjectsOwned(0, [hash]);
    try { assert.deepEqual(result.objects.get(hash), data); } finally { result.release(); }
    for (const api of [writer, reader]) {
        const diag = await api.getBulkDiagnostics();
        assert.deepEqual([diag.lastCarrier, diag.wsDataState, diag.wsDataWireVersion], ["ws", "ready", 2]);
    }
    stage = "WSS presence";
    let received = false;
    receiver = new ObsetyncWsChannel(reader, "pilot", () => {}, event => {
        if (event.name === "writer" && event.state === "active" && event.file === "fixture.md") received = true;
    });
    sender = new ObsetyncWsChannel(writer, "pilot", () => {});
    receiver.start();
    sender.start();
    for (let i = 0; i < 500 && !(receiver.isConnected() && sender.isConnected()); i++) await sleep(10);
    assert(receiver.isConnected() && sender.isConnected());
    sender.sendPresence("fixture.md", "active");
    for (let i = 0; i < 500 && !received; i++) await sleep(10);
    assert(received);
    stage = "connection accounting";
    assert.deepEqual(upgrades.sort(), ["/api/v1/ws", "/api/v1/ws", "/api/v1/ws-data", "/api/v1/ws-data"]);
    for (const [path, count] of [["server-key", 2], ["enrollment/claim", 2], ["server-eph", 4], ["ws-ticket", 4]])
        assert.equal(requests.filter(p => p === "/api/v1/" + path).length, count);
    stage = "HTTPS/WSS coverage";
    // An idle HTTPS connection can upgrade to WSS. Four sockets remain open together.
    assert(accepted.length >= upgrades.length);
    if (args[3]) {
        receiver.stop(); sender.stop();
        reader.closeDataLane(); writer.closeDataLane();
        stage = "open queue client";
        await verifyQueue(origin, port, args[3]);
        assert.equal(requests.filter(p => p === "/api/v1/enrollment/claim").length, 3);
        assert.equal(requests.filter(p => p.endsWith("/root-commit/queue-test")).length, 1);
    }
    stage = "client/server connection match";
    assert.deepEqual(accepted.sort(), observed.map(row => row[0]).sort());
    for (const [, endpoint, authorized, protocol, group, reused] of observed) {
        stage = "peer verification";
        assert(endpoint === port && authorized && protocol === version);
        stage = "fresh handshake";
        assert(!reused);
        stage = "X25519MLKEM768 confirmation";
        assert.equal(group, hybrid);
    }
    console.log("PASS TLS 1.3 X25519MLKEM768:", accepted.length, "full handshakes, sealed enrollment, wire 0x03,",
        "HTTPS, WSS presence and data, 220000 bytes. TLS 1.2, X25519-only, wrong host and untrusted cert refused.",
        args[3] ? "Pending edit survived TLS refusal and replayed once." : "");
} catch (error) {
    // Error objects can contain a registration response or the entire bundled client.
    const line = /test-tls-pilot\.mjs:(\d+)/.exec(error.stack)?.[1];
    throw new Error(`TLS pilot failed at ${stage} (${error.name}, line ${line ?? "unknown"})`);
} finally {
    receiver?.stop();
    sender?.stop();
    reader?.closeDataLane();
    writer?.closeDataLane();
    globalThis.WebSocket = Socket;
    connected.unsubscribe(observe);
    listener.close();
    for (const socket of sockets) socket.destroy();
    await server.close();
}

// The first client opens real TLS sockets with an incompatible group. Reopen
// its on-disk journal with a compatible transport and the same registration.
async function verifyQueue(origin, port, wasmDir) {
    const vault = "queue-test", name = "queued", path = "pending.md";
    const bytes = new TextEncoder().encode("local edit\n");
    let client;
    const apis = [], logging = { log: console.log, warn: console.warn, error: console.error };
    console.log = console.warn = console.error = () => {};
    try {
        client = await bundleClient("desktop");
        client.configureNativeRootFixtureTuning();
        const wasm = await loadWasm(wasmDir, "sync_core_simd");
        const dir = await temporaryDirectory();
        const bridge = { syncUrl: origin, enroll: async label =>
            new client.ObsetyncApi(origin, "", "").claimEnrollment(await server.issueCode(label), label) };
        let saved, refused = 0, attempts = 0;
        for (const replay of [false, true]) {
            stage = replay ? "reopen and publish journal" : "enroll queue client";
            globalThis.__nativeRootRequestUrl = globalThis.pilotRequest;
            const device = await connectDevice(client, bridge, apis, vault, "desktop", name, saved);
            saved = device.saved;
            const { api, identity } = device;
            assert.equal(await api.getRoot(vault), null);
            const f = await client.createNativeRootFixtureHost(dir);
            const base = new client.ObsetyncSyncBase(f.app), journal = new client.ObsetyncJournal(f.app);
            const tree = new wasm.WasmTree(vault, identity.deviceId);
            let engine;
            try {
                await base.load(); await journal.load(); tree.set_tree_version(1);
                if (replay) await f.hydrate(path);
                engine = new client.ObsetyncSyncEngine(f.app, api, new client.ObsetyncDesktopIO(f.app), base,
                    journal, wasm, tree, vault, 3600000, "sequential", () => {}, null, false, name,
                    false, false, [], undefined, false, null, undefined, undefined, identity);
                await engine.prepareLocal();
                if (!replay) await f.callback("create", await f.write(path, bytes));
                assert.deepEqual(journal.unsynced().map(entry => entry.path), [path]);
                const before = accepted.length;
                if (!replay) {
                    stage = "incompatible TLS with pending edit";
                    globalThis.__nativeRootRequestUrl = async ({ url }) => {
                        attempts++;
                        assert.equal(new URL(url).origin, origin);
                        try { await handshake(port, { ecdhCurve: "X25519" }); }
                        catch (error) {
                            if (/alert handshake failure/i.test(error.message)) refused++;
                            throw error;
                        }
                        assert.fail("unexpected classical connection");
                    };
                }
                await engine.start();
                if (!replay) {
                    assert(attempts > 0 && attempts === refused && accepted.length === before);
                    assert(engine.getLastError() && !engine.hasConfirmedMatch() && !engine.isReenrollmentRequired());
                    assert.equal(base.treeBaseRoot, null);
                    assert.equal(journal.unsyncedCount(), 1);
                } else {
                    await client.waitForLocalVerification(engine, stage);
                    if (engine.getIncomingStatus().needsCheck) await engine.forceSync();
                    assert(engine.hasConfirmedMatch());
                    assert.equal(journal.unsyncedCount(), 0);
                    assert.equal(base.getHash(path), wasm.wasm_hash(bytes));
                    assert.equal(wasm.wasm_root_hash_from_bytes(await api.getRoot(vault)), base.treeBaseRoot);
                    assert.equal((await api.getHistory(vault)).length, 1);
                }
                assert.deepEqual(new Uint8Array(await f.adapter.readBinary(path)), bytes);
            } finally {
                await engine?.stopAndDrain();
                await Promise.all([base.closeAndDrain(), journal.closeAndDrain()]);
                tree.free();
                api.closeDataLane();
            }
        }
    } finally {
        Object.assign(console, logging);
        delete globalThis.__nativeRootRequestUrl;
        for (const api of apis) api.closeDataLane();
        client?.disposeWorkScheduler();
        await cleanupClientDirectories();
    }
}
