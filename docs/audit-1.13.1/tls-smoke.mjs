// Optional TLS library compatibility check. Uses no ObsetyNC data, settings or hostnames.
// Tested on Node 26/OpenSSL 3.5 with group reporting and an openssl CLI for a disposable cert.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { once } from "node:events";
import { connect, createServer, setDefaultCACertificates } from "node:tls";
import { channel } from "node:diagnostics_channel";
import { connect as backend } from "node:net";
import { resolve } from "node:path";
import { createRequire } from "node:module";
import { startNativeRootServer } from "../../plugin/scripts/lib/native-root-server.mjs";

assert(process.argv.length <= 3, "Optional argument: trusted 1.13.1 server binary");

// Generate a unique local certificate in memory. Never print openssl stdout or the private key.
const pem = execFileSync("openssl", [
    "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
    "-nodes", "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
    "-keyout", "-", "-out", "-",
], { stdio: ["ignore", "pipe", "ignore"] });
const cert = pem.toString().match(/-----BEGIN CERTIFICATE-----[^]+?-----END CERTIFICATE-----/)[0];
const host = "127.0.0.1", minVersion = "TLSv1.3", hybrid = "X25519MLKEM768";
const server = createServer({ cert, key: pem, minVersion, ecdhCurve: hybrid }, s => s.end("ok"));
let accepted = 0;
server.on("secureConnection", () => { accepted++; });
server.listen(0, host);
await once(server, "listening");
try {
    for (const ecdhCurve of [hybrid, "X25519"]) {
        const socket = connect({ host, port: server.address().port, servername: "localhost",
            ca: cert, rejectUnauthorized: true, minVersion, ecdhCurve });
        socket.setTimeout(5000, () => socket.destroy(new Error("timeout")));
        try {
            const ready = once(socket, "secureConnect");
            if (ecdhCurve === hybrid) {
                await ready;
                assert.equal(socket.authorized, true);
                assert.equal(socket.getProtocol(), minVersion);
                assert.equal(socket.isSessionReused(), false);
                assert.equal(socket.getEphemeralKeyInfo()?.name, hybrid, "hybrid group not confirmed");
                const [data] = await once(socket, "data");
                assert.equal(data.toString(), "ok");
            } else {
                await assert.rejects(ready, e => /alert handshake failure/i.test(e.message));
            }
        } finally { socket.destroy(); }
    }
    const mismatch = connect({ host, port: server.address().port, servername: "wrong.invalid",
        ca: cert, rejectUnauthorized: true, minVersion, ecdhCurve: hybrid });
    mismatch.setTimeout(5000, () => mismatch.destroy(new Error("timeout")));
    try { await assert.rejects(once(mismatch, "secureConnect"), { code: "ERR_TLS_CERT_ALTNAME_INVALID" }); }
    finally { mismatch.destroy(); }
    assert.equal(accepted, 1);
    console.log(process.version, process.versions.openssl, "X25519MLKEM768 confirmed, X25519-only and wrong hostname refused");
} finally { server.close(); }

if (process.argv[2]) await withPlugin(resolve(process.argv[2]));

async function withPlugin(binaryPath) {
    // All endpoints belong to this temporary fixture. Trust only its one-time issuer in this process.
    assert.notEqual(process.env.NODE_TLS_REJECT_UNAUTHORIZED, "0");
    assert.notEqual(process.env.NODE_USE_ENV_PROXY, "1");
    assert(!process.execArgv.includes("--use-env-proxy"));
    setDefaultCACertificates([cert]);
    const { deviceApi, ObsetyncApi } = await import("./native.mjs");
    const { blake3 } = createRequire(resolve("plugin/package.json"))("@noble/hashes/blake3");
    const fixture = await startNativeRootServer({ binaryPath });
    const connections = [], acceptedPorts = [], listeners = [], sockets = new Set();
    async function terminate(target) {
        const address = new URL(target);
        assert.equal(address.hostname, host);
        assert.equal(address.protocol, "http:");
        const front = createServer({ cert, key: pem, minVersion, ecdhCurve: hybrid }, client => {
            acceptedPorts.push(client.remotePort);
            const peer = backend({ host, port: Number(address.port) });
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
        front.listen(0, host);
        listeners.push(front);
        await once(front, "listening");
        return "https://" + host + ":" + front.address().port;
    }
    const connected = channel("undici:client:connected");
    const observe = ({ socket }) => {
        if (socket.encrypted) connections.push([socket.remotePort, socket.authorized, socket.getProtocol(),
            socket.getEphemeralKeyInfo()?.name, socket.localPort]);
    };
    const Socket = globalThis.WebSocket;
    let api, upgrades = 0;
    try {
        const syncUrl = await terminate(fixture.syncUrl), adminUrl = await terminate(fixture.adminUrl);
        connected.subscribe(observe);
        globalThis.WebSocket = class extends Socket {
            constructor(url) {
                assert.equal(String(url), syncUrl.replace("https:", "wss:") + "/api/v1/ws-data");
                super(url);
                upgrades++;
            }
        };
        const bridge = {
            syncUrl, async requestUrl({ url, method, headers, body }) {
                const u = new URL(url);
                assert([adminUrl, syncUrl].includes(u.origin) && !u.username && !u.password);
                const res = await fetch(url, { method, headers, body, redirect: "error", signal: AbortSignal.timeout(10000) });
                const arrayBuffer = await res.arrayBuffer();
                return { status: res.status, arrayBuffer, headers: Object.fromEntries(res.headers),
                    get json() { return JSON.parse(new TextDecoder().decode(arrayBuffer)); } };
            },
        };
        globalThis.localFixture = bridge;
        const form = await fetch(adminUrl + "/admin/devices/new", {
            method: "POST", body: new URLSearchParams({ device_name: "test" }), redirect: "error",
            signal: AbortSignal.timeout(10000),
        });
        const code = /<code class="code">([A-Z]{4}-[0-9]{4})<\/code>/.exec(await form.text())?.[1];
        assert(code, "no disposable registration code");
        const enrollment = await new ObsetyncApi(syncUrl, "", "").claimEnrollment(code, adminUrl);
        api = deviceApi(bridge, enrollment);
        assert((await api.ping()).ok);
        const data = Uint8Array.from({ length: 220_000 }, (_, i) => i % 251);
        const hash = Buffer.from(blake3(data)).toString("hex");
        assert.deepEqual(await api.checkContent([hash]), [hash]);
        await api.putObjects([{ kind: 0, hash, data }]);
        assert.equal((await api.getBulkDiagnostics()).lastCarrier, "ws");
        const result = await api.getObjectsOwned(0, [hash]);
        try { assert.deepEqual(result.objects.get(hash), data); } finally { result.release(); }
        const diag = await api.getBulkDiagnostics();
        assert.deepEqual([diag.lastCarrier, diag.wsDataState, diag.wsDataWireVersion], ["ws", "ready", 2]);
        assert.equal(upgrades, 1);
        assert.deepEqual(acceptedPorts.sort(), connections.map(row => row[4]).sort());
        for (const row of connections) assert.deepEqual(row.slice(1, 4), [true, minVersion, hybrid]);
        for (const front of listeners) assert(connections.some(c => c[0] === front.address().port));
        console.log("PASS enrollment, HTTPS and WSS v2, 220000 bytes verified.", connections.length, "hybrid connections");
    } finally {
        globalThis.WebSocket = Socket;
        connected.unsubscribe(observe);
        api?.closeDataLane();
        for (const listener of listeners) listener.close();
        for (const socket of sockets) socket.destroy();
        await fixture.close();
    }
}
