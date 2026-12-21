// node plugin/scripts/bench-mobile-outage.mjs [/path/to/other/checkout/plugin] [--sweep]
// Reuse the engine test fixture, including the WAL, real poll and push scheduling,
// WS reconnect logic and HTTP client through requestUrl. No sockets or real data.
// One unchanged server note, three local edits, an immediate transport failure.
// The server exposes JSON diffs and durable root transactions. No WS data lane,
// encryption, packet delay, native timers, remote edits or radio measurements.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { resolve } from "node:path";
import { setImmediate } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const args = process.argv.slice(2), sweep = args.at(-1) === "--sweep";
if (sweep) args.pop();
assert(args.length <= 1);
const plugin = resolve(args[0] ?? fileURLToPath(new URL("../", import.meta.url)));
const require = createRequire(resolve(plugin, "package.json"));
const { build } = require("esbuild");
const { blake3 } = require("@noble/hashes/blake3.js");
const { outputFiles } = await build({
    stdin: { resolveDir: resolve(plugin, "src"), contents: `
        export { fixture, assertFinished, pathAt, hashFor } from "./engine-root-test-fixture";
        export { ObsetyncApi } from "./api";
        export { createRootCommitIntent } from "./root-outcome";
        export { ObsetyncWsSession, HTTP_WIRE_VERSION } from "./secure";
        export { ResourceVisibilityGate, resourceProfilesFor } from "./resource-governor";
        export { configureHashTuning } from "./hash-runtime";
        export { configureTransientMemory } from "./transient-memory";
    ` },
    platform: "node", bundle: true, format: "esm", write: false,
    plugins: [{ name: "test-host", setup(b) {
        b.onResolve({ filter: /^obsidian$/ }, () => ({ path: "obsidian", namespace: "mock" }));
        b.onLoad({ filter: /.*/, namespace: "mock" }, () => ({ contents: `
            export class Notice { setMessage() {} hide() {} }
            export class TAbstractFile {} export class TFile extends TAbstractFile {}
            export const Platform = { isMobile: true, isIosApp: true };
            export function requestUrl(params) { return globalThis.testRequest(params); }
        ` }));
    } }],
});

// Only the clock knows about time. All intervals and retry delays originate in
// the bundled sources. Zero-delay UI yields run before the next timer.
let now = 0, id = 0;
const timers = new Map();
function timer(fn, delay, repeat = false) {
    const key = ++id;
    const run = () => {
        if (repeat) timers.get(key).at += delay;
        else timers.delete(key);
        fn();
    };
    timers.set(key, { at: now + delay, run });
    if (!delay) queueMicrotask(() => timers.get(key)?.run());
    return key;
}
// Don't advance virtual time while a real Node digest for the root or WAL is in flight.
const digests = [];
const digest = crypto.subtle.digest.bind(crypto.subtle);
crypto.subtle.digest = (...args) => {
    const work = digest(...args);
    digests.push(work);
    return work;
};
async function settle() {
    do {
        await Promise.all(digests.splice(0));
        await setImmediate();
    } while (digests.length);
}
async function until(end) {
    assert(Number.isFinite(end) && end >= now, "invalid virtual deadline");
    await settle();
    for (;;) {
        const next = [...timers.values()].sort((a, b) => a.at - b.at)[0];
        if (!next || next.at >= end) break; // external events win exact ties
        now = next.at;
        next.run();
        await settle();
    }
    now = end;
}
Object.assign(globalThis, {
    setTimeout: (fn, delay = 0) => timer(fn, delay), setInterval: (fn, delay) => timer(fn, delay, true),
    clearTimeout: key => timers.delete(key), clearInterval: key => timers.delete(key),
    MessageChannel: undefined, document: Object.assign(new EventTarget(), { visibilityState: "visible" }),
    fetch: () => { throw Error("fetch disabled"); },
});
globalThis.window = Object.assign(new EventTarget(), { setTimeout, setInterval, clearTimeout, clearInterval });
Date.now = () => 1_800_000_000_000 + now;
Object.defineProperty(performance, "now", { value: () => now });
const lib = await import("data:text/javascript;base64," +
    Buffer.from(outputFiles[0].text + "\n//# sourceURL=outage-test.js").toString("base64"));
const tuning = lib.resourceProfilesFor({ runtime: "mobile", os: "ios", architecture: "arm64",
    hardwareConcurrency: 4, simdAvailable: true }).profiles.find(p => p.name === "conservative").tuning;
lib.configureHashTuning(tuning);
lib.configureTransientMemory(tuning);

// The simulated sessions pass bytes through, keeping actual ticket requests,
// client response handling and channel close/backoff/ready scheduling.
const encode = value => new TextEncoder().encode(JSON.stringify(value));
const decode = bytes => JSON.parse(new TextDecoder().decode(bytes));
const fakeHeaderBytes = lib.HTTP_WIRE_VERSION === 3 ? 145 : 53;
lib.ObsetyncWsSession.mint = async (issue, purpose) => ({ ...await issue("test", "test-kem", purpose), session: {
    seal: async text => new TextEncoder().encode(text), open: async bytes => new TextDecoder().decode(bytes),
} });
const unusedTickets = new Set();
globalThis.WebSocket = class {
    static OPEN = 1;
    readyState = 1;
    constructor() { queueMicrotask(() => this.onopen?.()); }
    send(data) {
        const frame = typeof data === "string" ? JSON.parse(data) : decode(data);
        if (frame.t === "auth") assert(unusedTickets.delete(frame.ticket), "stale or reused WS ticket");
        const t = frame.t === "auth" ? "ready" : frame.t === "ping" ? "pong" : null;
        if (t) queueMicrotask(() => this.onmessage?.({ data: encode({ v: frame.v, t }).buffer }));
    }
    close() { this.readyState = 3; this.onclose?.(); }
};

async function run(start, signal, end = start + 10 * 60_000) {
    assert.equal(timers.size, 0, "a prior scenario left timers armed");
    now = 0;
    const path = lib.pathAt(0), requests = [];
    const visibilityGate = new lib.ResourceVisibilityGate("mobile", true);
    const f = await lib.fixture(1);
    try {
        const { engine } = await f.create("outage", { active: false, autoSync: true, visibilityGate });
        const server = engine.api;
        const api = new lib.ObsetyncApi("http://outage.invalid", "", "", undefined, "mobile");
        const coordinated = typeof api.waitingForMobilePoll === "boolean";
        const present = new Set([lib.hashFor(1)]);
        let sequence = 0;
        Object.assign(api, {
            ping: server.ping, bulkLimits: null, diffPageLimits: null,
            negotiateTreeVersion: async () => ({ version: 1 }),
            channel: {
                isStale: () => false,
                encryptRequest: async (_method, _path, body) => {
                    const wire = new Uint8Array(fakeHeaderBytes + body.length + 16);
                    wire[0] = lib.HTTP_WIRE_VERSION;
                    wire.set(body, fakeHeaderBytes);
                    return wire;
                },
                decryptResponse: async (_method, _path, _nonce, body) => ({ status: 200, body }),
            },
            nextSequence: async () => ++sequence,
        });
        // The root coordinator was constructed with the fixture API too.
        // Its live capability preflight is the first network call of a push.
        engine.api = engine.rootRuntime.api = api;
        engine.realtimeWs = true;
        let accepted;
        f.control.beforeRootAnswer = async () => { accepted = now; };
        globalThis.testRequest = async ({ url, body }) => {
            const route = new URL(url).pathname.replace("/api/v1/", "");
            const offline = now >= start && now < end;
            requests.push({ at: now, route, offline, waiting: api.waitingForMobilePoll });
            if (offline) throw Error("synthetic transport disconnected");
            const payload = new Uint8Array(body, fakeHeaderBytes, body.byteLength - fakeHeaderBytes - 16), caps = f.control.caps;
            let result;
            if (route === "ws-ticket") {
                const ticket = sequence.toString(16).padStart(64, "0");
                unusedTickets.add(ticket);
                result = encode({ ticket });
            } else if (route === "diff/vault") result = encode([]);
            else if (route === "root/vault") result = await server.getRoot();
            else if (route === "capabilities") result = encode({
                capabilities: ["root-outcome-v1", "root-cancel-v1"], server_incarnation: caps.serverIncarnation,
                root_outcome: { protocol_version: 1, retained_per_device: 1, max_sequence: caps.maxSequence },
                limits: { root_commit_request_bytes: caps.commitBytes, root_commit_root_bytes: caps.rootBytes,
                    root_outcome_query_bytes: caps.queryBytes, root_cancel_request_bytes: caps.cancelBytes,
                    root_outcome_receipt_bytes: caps.receiptBytes, root_outcome_streams_per_vault: caps.streamsPerVault },
            });
            else if (route === "root-outcome/vault") result = encode(await server.queryRootOutcome("vault"));
            else if (route === "root-commit/vault") {
                const intent = await lib.createRootCommitIntent("vault", "device", decode(payload),
                    bytes => Buffer.from(blake3(bytes)).toString("hex"));
                result = encode(await server.commitRootOutcome("vault", intent));
            }
            else if (route === "content/check") result = encode({ needed: decode(payload).filter(hash => !present.has(hash)) });
            else if (route.startsWith("content/")) {
                const hash = route.slice("content/".length);
                await server.putObjects([{ hash, data: payload }]);
                present.add(hash);
                result = encode({});
            }
            else throw Error("unexpected request " + route);
            return { status: 200, arrayBuffer: result.buffer };
        };
        await engine.start();
        await until(start);
        assert(engine.wsChannel.isConnected() && engine.hasConfirmedMatch());
        engine.wsChannel.ws.close();
        assert(!api.waitingForMobilePoll, "socket loss alone paused the HTTP client");
        for (const [offset, version] of [[50_000, 2], [50_400, 3], [51_000, 4]]) {
            await until(start + offset);
            await f.event(engine, path, version);
        }
        await until(end);
        assert.equal(f.server.requests.length, 0);
        assert.equal(engine.getPendingChangeCount(), 1);
        assert((await f.cold()).journal.unsyncedCount() > 0);
        const failed = requests.filter(r => r.offline);
        const polls = failed.filter(r => r.route === "diff/vault");
        assert(polls.length > 0 && polls[0].at <= start + engine.syncInterval);
        for (let i = 1; i < polls.length; i++) {
            assert(polls[i].at > polls[i - 1].at && polls[i].at - polls[i - 1].at <= engine.syncInterval);
        }
        if (coordinated) {
            assert(api.waitingForMobilePoll, "a sync transport failure did not pause automatic retries");
            const firstSync = failed.findIndex(r => r.route !== "ws-ticket");
            assert(failed.slice(0, firstSync + 1).every(r => !r.waiting), "a ticket failure paused automatic work");
            assert(failed.slice(firstSync + 1).every(r => r.waiting && r.route === "diff/vault"),
                "non-poll request reached the transport during the outage hold");
        }
        if (signal === "online") window.dispatchEvent(new Event("online"));
        if (signal === "manual") await engine.forceSync();
        if (signal === "resume") {
            visibilityGate.setVisible(false, "pagehide");
            window.dispatchEvent(new Event("pagehide"));
            visibilityGate.setVisible(true);
            window.dispatchEvent(new Event("pageshow"));
        }
        const pushDelay = engine.autoPushCoalescer.maxLatencyMs;
        await until(end + 4 * engine.syncInterval + pushDelay);
        await lib.assertFinished(f, engine);
        assert.equal(f.server.requests.length, 1);
        assert.equal(f.server.entries.get(path)?.hash, lib.hashFor(4));
        assert(present.has(lib.hashFor(4)) && engine.wsChannel.isConnected());
        assert(!api.waitingForMobilePoll, "successful recovery left automatic work paused");
        assert.equal(unusedTickets.size, 0);
        const failures = route => failed.filter(r => r.route === route).length;
        const diff = requests.find(r => r.at >= end && r.route === "diff/vault");
        const ws = requests.find(r => r.at >= end && r.route === "ws-ticket");
        assert(ws && diff && accepted >= end);
        assert(diff.at <= polls.at(-1).at + engine.syncInterval, "missed the next poll deadline");
        assert(accepted <= end + engine.syncInterval + pushDelay, "delayed local edit past the next push window");
        if (signal === "resume" || signal === "manual" || (signal === "online" && coordinated))
            assert.equal(diff.at, end, "explicit recovery delayed until a poll");
        const poll = failures("diff/vault"), wsTicket = failures("ws-ticket"), pushPreflight = failures("capabilities");
        assert.equal(failed.length, poll + wsTicket + pushPreflight);
        return { start, signal, coordinated, failed: failed.length, poll, wsTicket, pushPreflight,
            diffAfterRestoreMs: diff.at - end, wsTicketAfterRestoreMs: ws.at - end, acceptedAfterRestoreMs: accepted - end };
    } finally { visibilityGate.dispose(); await f.close(); }
}

if (!process.env.VERBOSE) console.log = console.warn = console.error = () => {};
const results = [];
// At a poll boundary, just after one, and just after the default push delay.
for (const start of [300_000, 300_001, 300_751]) for (const signal of ["none", "online", "manual", "resume"]) {
    const sample = await run(start, signal);
    if (!args.length) assert(sample.coordinated, "current client must coordinate mobile polls");
    if (sample.coordinated) assert(sample.failed <= 25, "too many transport retries during the outage");
    results.push(sample);
}
// Same minute and step as bench-mobile-idle, now using the actual engine.
if (sweep) for (let end = 900_000; end < 960_000; end += 250) for (const signal of ["none", "online"]) {
    const sample = await run(300_000, signal, end);
    if (sample.coordinated) assert.equal(sample.failed, sample.poll);
    results.push({ ...sample, end });
}
process.stdout.write(JSON.stringify({ version: require("./manifest.json").version, results }, null, 2) + "\n");
