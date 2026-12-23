/**
 * Realtime channel (client): notify (Ph2) + presence (Ph3) over WebSocket,
 * sealed frames (wire v3).
 *
 * Handshake:
 *   1. generate an ephemeral hybrid key pair → sealed HTTP mint of a
 *      single-use ticket with a server ephemeral key and KEM ciphertext → derive
 *      directional AES-256-GCM session keys (secure.ObsetyncWsSession).
 *   2. connect ws:// WITHOUT the ticket in the URL; first frame is a
 *      plaintext `{"v":3,"t":"auth","ticket":...}` (single-use, burns on
 *      arrival — it never appears in access logs or proxy history).
 *   3. server answers with a SEALED `{"v":3,"t":"ready"}` — proof both sides hold
 *      the same keys — then everything both ways is sealed Binary frames
 *      with per-direction sequence counters.
 *
 * Root notifications carry hashes. The engine can still poll over sealed
 * HTTP and use the separate data socket when realtime is unavailable.
 */
import { ObsetyncApi } from "./api";
import { ObsetyncWsSession } from "./secure";

export type WsState = "off" | "connecting" | "connected" | "backoff";

export interface PresenceUpdate {
    device: string;
    name: string;
    file: string | null;
    state: "active" | "idle" | "offline";
}

// Bound encrypted frames retained while ordered decrypts await WebCrypto.
const MAX_PENDING_FRAMES = 256;
const MAX_PENDING_BYTES = 8 * 1024 * 1024;
const PING_INTERVAL_MS = 30_000;
const STALE_AFTER_MS = 3 * PING_INTERVAL_MS;
const BACKOFF_START_MS = 1_000;
const BACKOFF_CAP_MS = 60_000;

export class ObsetyncWsChannel {
    private ws: WebSocket | null = null;
    private session: ObsetyncWsSession | null = null;
    private state: WsState = "off";
    private backoffMs = BACKOFF_START_MS;
    private reconnectTimer: number | null = null;
    private pingTimer: number | null = null;
    private lastFrameMs = 0;
    private stopped = true;
    private visibilityListener: (() => void) | null = null;
    private pageHideListener: (() => void) | null = null;
    private pageShowListener: (() => void) | null = null;
    private foregroundStale = false;
    private queuedPresence?: { file: string | null; state: "active" | "idle" };
    private connectionGeneration = 0;
    private activityDemand = false;
    /** Serialize decrypts/encrypts so sequence counters match wire order. */
    private rxChain: Promise<void> = Promise.resolve();
    private txChain: Promise<void> = Promise.resolve();

    constructor(
        private api: ObsetyncApi,
        private vaultId: string,
        private onRootChanged: (root: string) => void,
        private onPresence: (p: PresenceUpdate) => void = () => {},
        private onForegroundResume: () => void = () => {},
        private readonly shouldWaitForMobilePoll: () => boolean = () => false,
    ) {}

    start(mobile = false): void {
        if (!this.stopped) return;
        this.stopped = false;
        this.backoffMs = BACKOFF_START_MS;
        this.foregroundStale = mobile && document.visibilityState !== "visible";
        // Mobile suspension and pagehide can leave a dead socket marked OPEN.
        // A minimized desktop window continues to process notifications.
        this.visibilityListener = () => {
            if (document.visibilityState === "visible") {
                if (this.isConnected() && this.lastFrameAgeMs() >= STALE_AFTER_MS) this.foregroundStale = true;
                this.resumeForeground();
            } else if (mobile) this.foregroundStale = true;
        };
        document.addEventListener("visibilitychange", this.visibilityListener);
        if (typeof window !== "undefined") {
            this.pageHideListener = () => { this.foregroundStale = true; };
            this.pageShowListener = () => this.resumeForeground();
            window.addEventListener("pagehide", this.pageHideListener);
            window.addEventListener("pageshow", this.pageShowListener);
        }
        void this.connect();
    }

    stop(): void {
        this.stopped = true;
        this.foregroundStale = false;
        if (this.reconnectTimer !== null) window.clearTimeout(this.reconnectTimer);
        if (this.pingTimer !== null) window.clearInterval(this.pingTimer);
        this.reconnectTimer = null;
        this.pingTimer = null;
        if (this.visibilityListener) {
            document.removeEventListener("visibilitychange", this.visibilityListener);
            this.visibilityListener = null;
        }
        if (this.pageHideListener) {
            window.removeEventListener("pagehide", this.pageHideListener);
            this.pageHideListener = null;
        }
        if (this.pageShowListener) {
            window.removeEventListener("pageshow", this.pageShowListener);
            this.pageShowListener = null;
        }
        this.connectionGeneration++;
        try {
            this.ws?.close();
        } catch {
            /* already dead */
        }
        this.ws = null;
        this.session = null;
        this.setState("off");
    }

    isConnected(): boolean {
        return this.state === "connected";
    }

    getState(): WsState {
        return this.state;
    }

    /** ms since the last frame (any sealed frame), -1 if never. */
    lastFrameAgeMs(): number {
        return this.lastFrameMs ? Date.now() - this.lastFrameMs : -1;
    }

    private resumeForeground(): void {
        if (this.stopped || !this.foregroundStale || document.visibilityState !== "visible") return;
        this.foregroundStale = false;

        // Invalidate synchronously before asking the engine to pull. This makes
        // isConnected() false until a fresh authenticated `ready`, so normal
        // polling cannot be suppressed by a silently dead pre-suspend socket.
        const previous = this.ws;
        this.connectionGeneration++;
        this.ws = null;
        this.session = null;
        this.lastFrameMs = 0;
        if (this.reconnectTimer !== null) window.clearTimeout(this.reconnectTimer);
        if (this.pingTimer !== null) window.clearInterval(this.pingTimer);
        this.reconnectTimer = null;
        this.pingTimer = null;
        this.backoffMs = BACKOFF_START_MS;
        this.setState("off");
        try { previous?.close(); } catch { /* stale socket is already gone */ }

        try { this.onForegroundResume(); }
        catch (error) { console.warn("[obsetync] ws: foreground recovery callback failed:", error); }
        void this.connect();
    }

    /** Share what this device is looking at (Ph3). No-op unless connected. */
    sendPresence(file: string | null, state: "active" | "idle"): void {
        if (!this.isConnected()) return;
        if (this.queuedPresence) {
            this.queuedPresence.file = file;
            this.queuedPresence.state = state;
            return;
        }
        const frame = { v: 2, t: "presence", vault: this.vaultId, file, state };
        this.queuedPresence = frame;
        this.sendSealed(frame);
    }

    private setState(s: WsState): void {
        this.state = s;
        if (s !== "connected") {
            this.queuedPresence = undefined;
            if (this.activityDemand) {
                this.activityDemand = false;
                this.api.setActivityDemand(false);
            }
        }
    }

    private wsUrl(): string {
        const base = this.api.baseUrl
            .replace(/^https:/i, "wss:")
            .replace(/^http:/i, "ws:")
            .replace(/\/+$/, "");
        return `${base}/api/v1/ws`;
    }

    /** Queue a sealed send; the chain keeps seq order == wire order. */
    private sendSealed(frame: unknown): void {
        const ws = this.ws;
        const session = this.session;
        const generation = this.connectionGeneration;
        if (!ws || !session || this.state !== "connected") return;
        const current = () => generation === this.connectionGeneration && this.ws === ws && ws.readyState === WebSocket.OPEN;
        this.txChain = this.txChain
            .then(async () => {
                if (frame === this.queuedPresence) this.queuedPresence = undefined;
                if (!current()) return;
                const sealed = await session.seal(JSON.stringify(frame));
                if (current()) {
                    ws.send(sealed.buffer as ArrayBuffer);
                }
            })
            .catch((e) => console.warn("[obsetync] ws: seal/send failed:", e));
    }

    /** A suspended reconnect has no timer. The next sync response wakes it. */
    afterMobilePoll(): void {
        if (this.state === "backoff" && this.reconnectTimer === null && !this.foregroundStale &&
            !this.shouldWaitForMobilePoll()) void this.connect();
    }

    private async connect(): Promise<void> {
        if (this.stopped) return;
        if (this.foregroundStale || this.shouldWaitForMobilePoll()) {
            this.setState("backoff");
            return;
        }
        const generation = ++this.connectionGeneration;
        this.setState("connecting");
        this.lastFrameMs = 0;

        // 1. Key exchange + ticket over the sealed HTTP channel.
        let ticket: string;
        let session: ObsetyncWsSession;
        try {
            ({ ticket, session } = await ObsetyncWsSession.mint(
                (publicKey, kemPublicKey, purpose) => this.api.mintWsTicket(publicKey, kemPublicKey, purpose), "realtime",
            ));
        } catch (e) {
            console.warn("[obsetync] ws: ticket/keys failed, backing off:", e);
            this.scheduleReconnect(generation);
            return;
        }
        if (this.stopped || this.foregroundStale || generation !== this.connectionGeneration) return;

        let ws: WebSocket;
        try {
            ws = new WebSocket(this.wsUrl());
        } catch (e) {
            console.warn("[obsetync] ws: connect failed:", e);
            this.scheduleReconnect(generation);
            return;
        }
        if (this.stopped || generation !== this.connectionGeneration) {
            try { ws.close(); } catch { /* superseded before ownership */ }
            return;
        }
        ws.binaryType = "arraybuffer";
        this.ws = ws;
        this.session = session;
        this.rxChain = Promise.resolve();
        this.txChain = Promise.resolve();
        let ready = false;
        let activityOptIn = false;
        let gone = false;
        let pendingFrames = 0, pendingBytes = 0;

        ws.onopen = () => {
            if (this.stopped || generation !== this.connectionGeneration || this.ws !== ws) return;
            // Plaintext auth frame — the single-use ticket's only trip over
            // the wire; everything after is sealed.
            ws.send(JSON.stringify({ v: 3, t: "auth", ticket }));
        };

        ws.onmessage = (ev: MessageEvent) => {
            if (this.stopped || generation !== this.connectionGeneration || this.ws !== ws) return;
            if (!(ev.data instanceof ArrayBuffer)) {
                // Plaintext is never a session result. A pre-auth bye also
                // closes the connection rather than preserving a stale ticket.
                console.warn("[obsetync] ws: unexpected plaintext or ticket refusal");
                retire();
                return;
            }
            const length = ev.data.byteLength;
            if (pendingFrames >= MAX_PENDING_FRAMES || length > MAX_PENDING_BYTES - pendingBytes) {
                // Skipping one encrypted frame would desynchronize the receive counter.
                console.warn("[obsetync] ws: receive queue full, reconnecting");
                retire();
                return;
            }
            pendingFrames++;
            pendingBytes += length;
            const data = new Uint8Array(ev.data);
            this.rxChain = this.rxChain
                .then(async () => {
                    if (this.stopped || generation !== this.connectionGeneration || this.ws !== ws) return;
                    const inner = await session.open(data);
                    if (this.stopped || generation !== this.connectionGeneration || this.ws !== ws) return;
                    this.lastFrameMs = Date.now();
                    const frame = JSON.parse(inner) as {
                        v?: number;
                        t?: string;
                        vault?: string;
                        root?: string;
                        device?: string;
                        name?: string;
                        file?: string | null;
                        state?: string;
                        requested?: unknown;
                    };
                    if (!ready && frame.t !== "ready") throw new Error("realtime session is not ready");
                    switch (frame.t) {
                        case "ready": {
                            if (frame.v !== 3) throw new Error("unsupported realtime session version");
                            if (ready) break;
                            ready = true;
                            this.setState("connected");
                            console.log("[obsetync] ws: sealed session ready");
                            activityOptIn = this.api.supportsSyncStatus?.() === true;
                            this.sendSealed({ v: 2, t: "sub", vaults: [this.vaultId],
                                ...(activityOptIn ? { sync_status: true } : {}) });
                            break;
                        }
                        case "activity_demand": {
                            if (activityOptIn && frame.v === 3 && typeof frame.requested === "boolean") {
                                this.activityDemand = frame.requested;
                                this.api.setActivityDemand(frame.requested);
                            }
                            break;
                        }
                        case "root": {
                            if (frame.vault === this.vaultId && frame.root) {
                                console.log(
                                    `[obsetync] ws: root changed → ${frame.root.slice(0, 12)}, pulling`,
                                );
                                this.onRootChanged(frame.root);
                            }
                            break;
                        }
                        case "presence": {
                            if (frame.vault === this.vaultId && frame.device && frame.name) {
                                this.onPresence({
                                    device: frame.device,
                                    name: frame.name,
                                    file: frame.file ?? null,
                                    state:
                                        frame.state === "idle"
                                            ? "idle"
                                            : frame.state === "offline"
                                              ? "offline"
                                              : "active",
                                });
                            }
                            break;
                        }
                        case "pong":
                            if (frame.v !== 3) throw new Error("unsupported realtime session version");
                            // A peer that drops immediately after ready must still back off.
                            this.backoffMs = BACKOFF_START_MS;
                            break;
                        default:
                            break;
                    }
                })
                .catch((e) => {
                    // Failed open = tamper or counter desync — reconnect fresh.
                    console.warn("[obsetync] ws: frame failed to open, reconnecting:", e);
                    retire();
                })
                .finally(() => { pendingFrames--; pendingBytes -= length; });
        };

        const onGone = () => {
            if (gone) return;
            gone = true;
            if (this.stopped || generation !== this.connectionGeneration) return;
            if (this.pingTimer !== null) {
                window.clearInterval(this.pingTimer);
                this.pingTimer = null;
            }
            if (this.ws === ws) {
                this.ws = null;
                this.session = null;
            }
            if (!ready) {
                console.warn("[obsetync] ws: closed before ready");
            }
            this.scheduleReconnect(generation);
        };
        const retire = () => {
            if (this.ws !== ws) return;
            onGone();
            try { ws.close(); } catch { /* already closed */ }
        };
        ws.onclose = onGone;
        ws.onerror = retire;
        // Use the heartbeat itself to bound a missing ready or a half-open connection.
        let pingPending = false;
        this.pingTimer = window.setInterval(() => {
            if (this.ws !== ws || this.foregroundStale) return;
            if (!ready || this.lastFrameAgeMs() >= STALE_AFTER_MS) {
                retire();
                return;
            }
            if (pingPending) return;
            pingPending = true;
            this.sendSealed({ v: 3, t: "ping" });
            void this.txChain.then(() => { pingPending = false; });
        }, PING_INTERVAL_MS);
    }

    private scheduleReconnect(generation = this.connectionGeneration): void {
        if (this.stopped || generation !== this.connectionGeneration) return;
        if (this.reconnectTimer !== null) return; // one pending attempt at a time
        this.setState("backoff");
        if (this.foregroundStale || this.shouldWaitForMobilePoll()) return;
        const delay = this.backoffMs;
        this.backoffMs = Math.min(this.backoffMs * 2, BACKOFF_CAP_MS);
        this.reconnectTimer = window.setTimeout(() => {
            if (generation !== this.connectionGeneration) return;
            this.reconnectTimer = null;
            void this.connect();
        }, delay);
    }
}
