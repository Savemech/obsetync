import assert from "node:assert/strict";
import { webcrypto } from "node:crypto";
import test from "node:test";
import { x25519 } from "@noble/curves/ed25519.js";
import { ml_kem768 } from "@noble/post-quantum/ml-kem.js";

import { ObsetyncApi } from "./api";
import { fromBase64, toBase64 } from "./wire-base64";
import { ObsetyncWsChannel } from "./ws";

class FakeEvents {
    visibilityState: DocumentVisibilityState = "visible";
    private readonly listeners = new Map<string, Set<() => void>>();

    addEventListener(name: string, listener: () => void): void {
        let rows = this.listeners.get(name);
        if (!rows) { rows = new Set(); this.listeners.set(name, rows); }
        rows.add(listener);
    }
    removeEventListener(name: string, listener: () => void): void {
        this.listeners.get(name)?.delete(listener);
    }
    dispatch(name: string): void {
        for (const listener of [...(this.listeners.get(name) ?? [])]) listener();
    }
    count(name: string): number { return this.listeners.get(name)?.size ?? 0; }
}

class FakeSocket {
    static readonly OPEN = 1;
    static readonly sockets: FakeSocket[] = [];
    readonly url: string;
    readyState = 0;
    binaryType = "";
    onopen: (() => void) | null = null;
    onmessage: ((event: MessageEvent) => void) | null = null;
    onclose: (() => void) | null = null;
    onerror: (() => void) | null = null;
    closes = 0;
    sends = 0;
    auth: string[] = [];

    constructor(url: string) { this.url = url; FakeSocket.sockets.push(this); }
    send(data: unknown): void {
        if (typeof data === "string") this.auth.push(data);
        else this.sends++;
    }
    close(): void {
        this.closes++;
        this.readyState = 3;
        const callback = this.onclose;
        if (callback) queueMicrotask(callback);
    }
}

async function eventually(predicate: () => boolean, message: string): Promise<void> {
    for (let attempt = 0; attempt < 200; attempt++) {
        if (predicate()) return;
        await new Promise(resolve => setTimeout(resolve, 0));
    }
    throw new Error(message);
}

test("foreground resume invalidates an apparently-connected stale session exactly once", async () => {
    const previous = {
        crypto: globalThis.crypto,
        document: globalThis.document,
        window: globalThis.window,
        WebSocket: globalThis.WebSocket,
    };
    const documentEvents = new FakeEvents();
    const windowEvents = new FakeEvents();
    let tick: (() => void) | undefined;
    FakeSocket.sockets.length = 0;
    Object.defineProperty(globalThis, "crypto", { configurable: true, value: webcrypto });
    Object.defineProperty(globalThis, "document", { configurable: true, value: documentEvents });
    Object.defineProperty(globalThis, "window", { configurable: true, value: Object.assign(windowEvents, {
        setTimeout, clearTimeout,
        setInterval(callback: () => void) { tick = callback; return 1; },
        clearInterval() { tick = undefined; },
    }) });
    Object.defineProperty(globalThis, "WebSocket", { configurable: true, value: FakeSocket });

    let mints = 0;
    let supportsStatus = false;
    const demands: boolean[] = [];
    const observedClientKeys = new Set<string>();
    const api = {
        baseUrl: "http://sync.example",
        supportsSyncStatus: () => supportsStatus,
        setActivityDemand: (requested: boolean) => demands.push(requested),
        async mintWsTicket(clientPublic: string, kemPublic: string, purpose: string) {
            assert.equal(fromBase64(clientPublic, 32).length, 32);
            assert.equal(purpose, "realtime");
            assert.ok(!observedClientKeys.has(clientPublic) && !observedClientKeys.has(kemPublic));
            observedClientKeys.add(clientPublic);
            observedClientKeys.add(kemPublic);
            mints++;
            const serverPrivate = crypto.getRandomValues(new Uint8Array(32));
            const { cipherText, sharedSecret } = ml_kem768.encapsulate(fromBase64(kemPublic, 1184));
            try {
                return { ticket: mints.toString(16).padStart(64, "0"), expires_at: Math.floor(Date.now() / 1000) + 60,
                    server_eph_pub: toBase64(x25519.getPublicKey(serverPrivate)), mlkem_ct: toBase64(cipherText) };
            } finally {
                serverPrivate.fill(0);
                sharedSecret.fill(0);
            }
        },
    };
    const observedConnected: boolean[] = [];
    const channel = new ObsetyncWsChannel(api as any, "vault", () => {}, () => {},
        () => observedConnected.push(channel.isConnected()));
    try {
        channel.start();
        await eventually(() => FakeSocket.sockets.length === 1, "initial WS did not start");
        channel.start();
        assert.equal(mints, 1, "repeated start requested a second ticket");
        assert.equal(documentEvents.count("visibilitychange"), 1);
        assert.equal(windowEvents.count("pagehide"), 1);
        assert.equal(windowEvents.count("pageshow"), 1);
        const stale = FakeSocket.sockets[0];
        stale.readyState = FakeSocket.OPEN;
        stale.onopen!();
        assert.deepEqual(JSON.parse(stale.auth[0]), { v: 3, t: "auth", ticket: "1".padStart(64, "0") });
        (channel as any).state = "connected";
        let finishSeal!: (bytes: Uint8Array) => void;
        const heldSeal = new Promise<Uint8Array>(resolve => { finishSeal = resolve; });
        let seals = 0;
        (channel as any).session.seal = () => { seals++; return heldSeal; };
        channel.sendPresence("first.md", "active");
        await eventually(() => seals === 1, "first presence did not start encryption");
        channel.sendPresence("second.md", "active");
        const sendsDone = (channel as any).txChain as Promise<void>;

        documentEvents.visibilityState = "hidden";
        documentEvents.dispatch("visibilitychange");
        documentEvents.visibilityState = "visible";
        documentEvents.dispatch("visibilitychange");
        assert.deepEqual(observedConnected, [false], "resume callback ran before stale state was invalidated");
        await eventually(() => FakeSocket.sockets.length === 2, "resume did not mint a fresh WS session");
        finishSeal(new Uint8Array([1]));
        await sendsDone;
        assert.equal(stale.sends, 0, "in-flight presence reached the retired socket");
        assert.equal(seals, 1, "queued presence was encrypted after its session retired");
        assert.equal(stale.closes, 1);
        assert.equal(channel.getState(), "connecting");
        assert.equal(channel.lastFrameAgeMs(), -1);
        assert.equal(mints, 2);

        // A duplicate visible/pageshow event from the same host transition is
        // coalesced; it must not cause a reconnect/reload loop.
        documentEvents.dispatch("visibilitychange");
        windowEvents.dispatch("pageshow");
        await new Promise(resolve => setTimeout(resolve, 0));
        assert.equal(FakeSocket.sockets.length, 2);
        assert.deepEqual(observedConnected, [false]);

        const live = FakeSocket.sockets[1];
        live.readyState = FakeSocket.OPEN;
        live.onopen!();
        assert.deepEqual(JSON.parse(live.auth[0]), { v: 3, t: "auth", ticket: "2".padStart(64, "0") });
        (channel as any).state = "connected";
        const encrypted: string[] = [];
        let releaseFirst!: () => void;
        const holdFirst = new Promise<void>(resolve => { releaseFirst = resolve; });
        (channel as any).session.seal = async (json: string) => {
            encrypted.push(JSON.parse(json).file);
            if (encrypted.length === 1) await holdFirst;
            return new Uint8Array([1]);
        };
        channel.sendPresence("initial.md", "active");
        await eventually(() => encrypted.length === 1, "presence did not start");
        for (let i = 0; i < 100; i++) channel.sendPresence(`note-${i}.md`, "active");
        releaseFirst();
        await (channel as any).txChain;
        assert.deepEqual(encrypted, ["initial.md", "note-99.md"]);
        assert.equal(live.sends, 2);

        let releasePing!: () => void;
        const heldPing = new Promise<void>(resolve => { releasePing = resolve; });
        const controls: string[] = [];
        supportsStatus = true;
        (channel as any).session.open = async () => JSON.stringify({ v: 3, t: "ready" });
        (channel as any).session.seal = async (json: string) => {
            const frame = JSON.parse(json);
            const type = frame.t;
            if (type === "sub") assert.equal(frame.sync_status, true);
            controls.push(type);
            if (type === "ping") await heldPing;
            return new Uint8Array([1]);
        };
        live.onmessage!({ data: new ArrayBuffer(0) } as MessageEvent);
        await (channel as any).rxChain;
        assert.ok(tick);
        tick();
        await eventually(() => controls.includes("ping"), "heartbeat did not start");
        live.onmessage!({ data: new ArrayBuffer(0) } as MessageEvent);
        await (channel as any).rxChain;
        for (let i = 0; i < 10; i++) tick();
        releasePing();
        await (channel as any).txChain;
        assert.deepEqual(controls, ["sub", "ping"]);
        tick();
        await (channel as any).txChain;
        assert.deepEqual(controls, ["sub", "ping", "ping"]);

        for (const frame of [
            { v: 3, t: "activity_demand", requested: false },
            { v: 3, t: "activity_demand", requested: "true" },
            { v: 2, t: "activity_demand", requested: true },
            { v: 3, t: "activity_demand", requested: true },
            { v: 3, t: "activity_demand", requested: false },
            { v: 3, t: "activity_demand", requested: true },
        ]) {
            (channel as any).session.open = async () => JSON.stringify(frame);
            live.onmessage!({ data: new ArrayBuffer(0) } as MessageEvent);
            await (channel as any).rxChain;
        }
        assert.deepEqual(demands, [false, true, false, true]);
        windowEvents.dispatch("pagehide");
        windowEvents.dispatch("pageshow");
        assert.deepEqual(demands, [false, true, false, true, false]);
        live.onmessage!({ data: new ArrayBuffer(0) } as MessageEvent);
        assert.deepEqual(demands, [false, true, false, true, false]);
        await eventually(() => FakeSocket.sockets.length === 3, "pagehide epoch did not refresh WS");
        assert.equal(FakeSocket.sockets[1].closes, 1);
        assert.deepEqual(observedConnected, [false, false]);
        assert.equal(channel.getState(), "connecting",
            "superseded socket close changed the fresh connection state");

        // A burst of tiny frames and a burst of large frames hit independent bounds.
        for (const [count, bytes] of [[256, 1], [8, 1024 * 1024]]) {
            const socket = FakeSocket.sockets.at(-1)!;
            let releaseOpen!: () => void;
            const heldOpen = new Promise<void>(resolve => { releaseOpen = resolve; });
            let opens = 0;
            (channel as any).session.open = async () => {
                opens++; await heldOpen; return JSON.stringify({ v: 3, t: "ready" });
            };
            const event = { data: new ArrayBuffer(bytes) } as MessageEvent;
            socket.onmessage!(event);
            await eventually(() => opens === 1, "receive fixture did not start decrypting");
            for (let n = 1; n < count; n++) socket.onmessage!(event);
            assert.equal(socket.closes, 0, "socket closed before reaching its receive limit");
            socket.onmessage!(event);
            socket.onmessage!(event);
            releaseOpen();
            await (channel as any).rxChain;
            assert.equal(socket.closes, 1, "receive overload must close the session once");
            assert.equal(opens, 1, "retired receive queue continued decrypting");
            assert.equal(channel.getState(), "backoff", "retired session published a late ready");
            const previousCount = FakeSocket.sockets.length;
            windowEvents.dispatch("pagehide"); windowEvents.dispatch("pageshow");
            await eventually(() => FakeSocket.sockets.length > previousCount, "fresh session did not open");
        }
    } finally {
        channel.stop();
        assert.equal(documentEvents.count("visibilitychange"), 0);
        assert.equal(windowEvents.count("pagehide"), 0);
        assert.equal(windowEvents.count("pageshow"), 0);
        Object.defineProperty(globalThis, "crypto", { configurable: true, value: previous.crypto });
        Object.defineProperty(globalThis, "document", { configurable: true, value: previous.document });
        Object.defineProperty(globalThis, "window", { configurable: true, value: previous.window });
        Object.defineProperty(globalThis, "WebSocket", { configurable: true, value: previous.WebSocket });
    }
});

test("foreground transport invalidation closes data WS and forgets stale measurements", () => {
    const api = new ObsetyncApi("http://sync.example", "", "");
    const internal = api as any;
    let closes = 0;
    let resets = 0;
    internal.wsDataLane = { close: () => { closes++; } };
    internal.transportRouter.resetMeasurements = () => { resets++; };
    api.invalidateDataTransportAfterResume();
    assert.equal(closes, 1);
    assert.equal(resets, 1);
    assert.equal(internal.wsDataLane, null);
});
