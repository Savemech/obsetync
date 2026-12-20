// Standalone process only. No external endpoints, production keys or vaults.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { constants } from "node:crypto";
import { channel } from "node:diagnostics_channel";
import { once } from "node:events";
import { connect as backend } from "node:net";
import { fileURLToPath } from "node:url";
import { setTimeout as sleep } from "node:timers/promises";
import { connect, createServer, setDefaultCACertificates } from "node:tls";
import { build } from "esbuild";
import { startNativeRootServer } from "./lib/native-root-server.mjs";

const args = process.argv.slice(2);
assert(!args.length || (args.length === 2 && args[0] === "--binary"), "usage: [--binary /absolute/path]");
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
        export { blake3 } from "@noble/hashes/blake3";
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

async function refuse(port, overrides, check) {
    const socket = connect({ host, port, servername: "localhost", minVersion: version,
        ca: cert, rejectUnauthorized: true, ecdhCurve: hybrid, ...overrides });
    socket.setTimeout(5000, () => socket.destroy(new Error("timeout")));
    try { await assert.rejects(once(socket, "secureConnect"), check); }
    finally { socket.destroy(); }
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
        if (claim) {
            assert(method === "POST" && contentType === "application/json");
            assert.deepEqual(Object.keys(JSON.parse(body)).sort(), ["code", "device_name"]);
        } else if (pathname !== "/health") {
            assert(method === "POST" && new Uint8Array(body)[0] === 2);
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
        assert.equal(bundle.wire_version, "0x02");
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
    for (const [path, count] of [["enrollment/claim", 2], ["server-eph", 2], ["ws-ticket", 4]])
        assert.equal(requests.filter(p => p === "/api/v1/" + path).length, count);
    stage = "HTTPS/WSS coverage";
    // An idle HTTPS connection can upgrade to WSS. Four sockets remain open together.
    assert(accepted.length >= upgrades.length);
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
    console.log("PASS TLS 1.3 X25519MLKEM768:", accepted.length, "full handshakes, POST enrollment, wire 0x02,",
        "HTTPS, WSS presence and data, 220000 bytes. TLS 1.2, X25519-only, wrong host and untrusted cert refused.");
} catch {
    // Error objects can contain a registration response or the entire bundled client.
    throw new Error("TLS pilot failed at " + stage);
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
