/**
 * Secure transport — client half.
 *
 * Wraps every sync-API request in an encrypted envelope: X25519 + ML-KEM-768 +
 * HKDF-SHA256 + AES-256-GCM over HTTP or an HTTPS reverse proxy. TLS is
 * independent of this application-level envelope and its server key pin.
 *
 * HybridKeys uses Noble's X25519 and ML-KEM implementation. HKDF-SHA256 and
 * AES-256-GCM remain on SubtleCrypto across supported hosts.
 *
 * HTTP wire v3 (matches `crates/sync-server/src/secure.rs`):
 *
 *   bootstrap request: [0x03] [12B nonce] [32B client pub] [8B zero] [ciphertext]
 *   normal request:    [0x03] [12B nonce] [32B client pub] [8B server-eph fp] [92B ticket] [ciphertext]
 *   response:          [0x03] [12B nonce] [ciphertext]
 *
 * Inner request plaintext:
 *
 *   [64B bearer_token_hex_ASCII] [8B sequence BE] [actual body bytes]
 *
 * AAD (authenticated, never on the wire):
 *
 *   request:   "obsetync/v3 <METHOD> <PATH>"
 *   response:  "obsetync/v3 <METHOD> <PATH>" || nonce_req
 *
 * The response AAD binds the 12-byte nonce of the request it answers, so an
 * in-session MITM can't substitute the response of one request for another
 * with the same method + path (e.g. feeding us a stale GET /root answer).
 *
 * Bootstrap uses the pinned server key and submits an ML-KEM public key.
 * The ordinary channel combines the pinned and rotating DH secrets, the
 * KEM shared secret and a binding of the KEM public key and ciphertext.
 */

import { HybridKeys } from "./hybrid";
import { fromBase64, toBase64 } from "./wire-base64";

export const HTTP_WIRE_VERSION = 0x03;
const NONCE_LEN = 12;
const PUBKEY_LEN = 32;
const TAG_LEN = 16;
const BEARER_LEN = 64;
const FINGERPRINT_LEN = 8;
const SEQUENCE_LEN = 8;
const BOOTSTRAP_HEADER_LEN = 1 + NONCE_LEN + PUBKEY_LEN + FINGERPRINT_LEN; // 53
const MLKEM_TICKET_LEN = 92;
const REQUEST_HEADER_LEN = BOOTSTRAP_HEADER_LEN + MLKEM_TICKET_LEN; // 145
const RESPONSE_HEADER_LEN = 1 + NONCE_LEN;             // 13
const BOOTSTRAP_PATH = "/api/v1/server-eph";
const ENROLLMENT_PATH = "/api/v1/enrollment/claim";

const AAD_PREFIX = "obsetync/v3";
const INFO_C2S = "obsetync/v3/c2s";
const INFO_S2C = "obsetync/v3/s2c";
const INFO_C2S_BOOT = "obsetync/v3/c2s-boot";
const INFO_S2C_BOOT = "obsetync/v3/s2c-boot";


export class ObsetyncSecureTransportError extends Error {
    constructor(msg: string) {
        super(msg);
        this.name = "ObsetyncSecureTransportError";
    }
}

/** The unauthenticated decoy can trigger a session refresh. Only operations
 *  marked safe to repeat get an automatic retry. */
export class ObsetyncSessionStaleError extends ObsetyncSecureTransportError {
    constructor() {
        super("server could not open the transport-v3 envelope");
        this.name = "ObsetyncSessionStaleError";
    }
}

export interface DecryptedResponse {
    status: number;
    body: Uint8Array;
}

export interface HybridBundle {
    readonly wire_version: "0x03";
    readonly Es_pub: string;
    readonly valid_until: number;
    readonly mlkem_ct: string;
    readonly mlkem_ticket: string;
    readonly [key: string]: unknown;
}

function concat(...chunks: Uint8Array[]): Uint8Array {
    const len = chunks.reduce((n, c) => n + c.length, 0);
    const out = new Uint8Array(len);
    let off = 0;
    for (const c of chunks) {
        out.set(c, off);
        off += c.length;
    }
    return out;
}

function buildAad(method: string, path: string): Uint8Array {
    const text = `${AAD_PREFIX} ${method} ${path}`;
    return new TextEncoder().encode(text);
}

/** Response AAD = request AAD || nonce_req (replay binding, see header). */
function buildResponseAad(
    method: string,
    path: string,
    nonceReq: Uint8Array,
): Uint8Array {
    return concat(buildAad(method, path), nonceReq);
}

/**
 * Extract the 12-byte nonce from a sealed request envelope (bytes 1..13).
 * The caller keeps it to verify the response — wire-format knowledge stays
 * in this module.
 */
export function extractRequestNonce(wireRequest: Uint8Array): Uint8Array {
    if (wireRequest.length < BOOTSTRAP_HEADER_LEN + TAG_LEN) {
        throw new ObsetyncSecureTransportError(
            `request envelope too short to contain a nonce: ${wireRequest.length} bytes`,
        );
    }
    if (wireRequest[0] !== HTTP_WIRE_VERSION) {
        throw new ObsetyncSecureTransportError("unsupported request wire version");
    }
    return wireRequest.slice(1, 1 + NONCE_LEN);
}

/**
 * Coerce a Uint8Array into BufferSource for Web Crypto. Modern TypeScript
 * narrows `Uint8Array<ArrayBufferLike>` into something incompatible with the
 * BufferSource signature because of SharedArrayBuffer pedantry. In practice
 * every Uint8Array we construct here is ArrayBuffer-backed — the cast is safe.
 */
const bs = (u: Uint8Array): BufferSource => u as unknown as BufferSource;

function randomNonce(): Uint8Array {
    const n = new Uint8Array(NONCE_LEN);
    crypto.getRandomValues(n);
    return n;
}

/**
 * Per-session encrypted HTTP transport to the obsetync server.
 *
 * Instantiate once via `ObsetyncSecureChannel.establish(...)`. Reuse for every API
 * request during the plugin's lifetime.
 */
export class ObsetyncSecureChannel {
    private constructor(
        private readonly ephPubRaw: Uint8Array,
        private hkdfKey: CryptoKey | null,
        private readonly bearerBytes: Uint8Array | null,
        private readonly fingerprint: Uint8Array,
        private readonly ticket: Uint8Array | null,
        private readonly bootstrapPublic: Uint8Array | null,
        private readonly bundleValue?: HybridBundle,
    ) {}

    get bundle(): HybridBundle {
        if (!this.bundleValue) throw new ObsetyncSecureTransportError("bootstrap has no completed hybrid bundle");
        return this.bundleValue;
    }

    /** Bootstrap and the completed hybrid channel share one ephemeral X25519 key. */
    static async establish(
        serverBoxPub: Uint8Array,
        bearerTokenHex: string | null,
        exchange: (bootstrap: ObsetyncSecureChannel, publicKey: Uint8Array) => Promise<unknown>,
    ): Promise<ObsetyncSecureChannel> {
        if (bearerTokenHex !== null && (bearerTokenHex.length !== BEARER_LEN || !/^[0-9a-fA-F]+$/.test(bearerTokenHex))) {
            throw new ObsetyncSecureTransportError("bearer token is not 64 hex chars");
        }
        if (serverBoxPub.length !== PUBKEY_LEN) throw new ObsetyncSecureTransportError("invalid server public key");
        const pin = serverBoxPub.slice();
        const keys = await HybridKeys.generate();
        let staticShared: Uint8Array | undefined;
        let hybridShared: Uint8Array | undefined;
        let bootstrap: ObsetyncSecureChannel | undefined;
        try {
            staticShared = keys.x25519Shared(pin);
            const bootstrapKey = await crypto.subtle.importKey("raw", bs(staticShared), "HKDF", false, ["deriveBits"]);
            bootstrap = new ObsetyncSecureChannel(keys.publicKey, bootstrapKey, null,
                new Uint8Array(FINGERPRINT_LEN), null, keys.kemPublic);
            const raw = await exchange(bootstrap, keys.kemPublic.slice());
            bootstrap.hkdfKey = null;
            if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
                throw new ObsetyncSecureTransportError("invalid hybrid bootstrap bundle");
            }
            const fields = raw as Record<string, unknown>;
            const { wire_version, Es_pub, valid_until, mlkem_ct, mlkem_ticket } = fields;
            if (wire_version !== "0x03" || typeof Es_pub !== "string" || typeof mlkem_ct !== "string" ||
                typeof mlkem_ticket !== "string" || typeof valid_until !== "number" ||
                !Number.isSafeInteger(valid_until) || valid_until <= Date.now() / 1000) {
                throw new ObsetyncSecureTransportError("invalid hybrid bootstrap bundle");
            }
            const serverEph = fromBase64(Es_pub, PUBKEY_LEN);
            const ciphertext = fromBase64(mlkem_ct, 1088);
            const ticket = fromBase64(mlkem_ticket, MLKEM_TICKET_LEN);
            const fingerprint = new Uint8Array(await crypto.subtle.digest("SHA-256", bs(serverEph))).slice(0, FINGERPRINT_LEN);
            hybridShared = await keys.finish(serverEph, ciphertext);
            const keyMaterial = concat(staticShared, hybridShared);
            let hkdfKey: CryptoKey;
            try {
                hkdfKey = await crypto.subtle.importKey("raw", bs(keyMaterial), "HKDF", false, ["deriveBits"]);
            } finally { keyMaterial.fill(0); }
            const bundle: HybridBundle = Object.freeze({ ...fields, wire_version, Es_pub, valid_until, mlkem_ct, mlkem_ticket });
            return new ObsetyncSecureChannel(
                keys.publicKey, hkdfKey, bearerTokenHex === null ? null : new TextEncoder().encode(bearerTokenHex),
                fingerprint, ticket, null, bundle,
            );
        } finally {
            if (bootstrap) bootstrap.hkdfKey = null;
            staticShared?.fill(0);
            hybridShared?.fill(0);
            keys.dispose();
        }
    }

    isStale(nowSeconds = Date.now() / 1000): boolean {
        // The server retains one grace slot. Early refresh would reissue the same expiring slot on every request.
        return this.bundleValue !== undefined && nowSeconds >= this.bundleValue.valid_until;
    }

    /** Derive an AES-256-GCM key for the given direction + nonce. */
    private async deriveAesKey(
        nonce: Uint8Array,
        info: string,
        usage: KeyUsage,
    ): Promise<CryptoKey> {
        if (!this.hkdfKey) throw new ObsetyncSecureTransportError("bootstrap exchange has ended");
        const keyBytes = await crypto.subtle.deriveBits(
            {
                name: "HKDF",
                hash: "SHA-256",
                salt: bs(nonce),
                info: bs(new TextEncoder().encode(info)),
            },
            this.hkdfKey,
            256,
        );
        try {
            return await crypto.subtle.importKey(
                "raw",
                keyBytes,
                { name: "AES-GCM", length: 256 },
                false,
                [usage],
            );
        } finally {
            new Uint8Array(keyBytes).fill(0);
        }
    }

    private checkRoute(method: string, path: string): void {
        if (this.bootstrapPublic) {
            if (method !== "POST" || path !== BOOTSTRAP_PATH) {
                throw new ObsetyncSecureTransportError("bootstrap is only valid for server-eph");
            }
        } else if (this.bearerBytes === null) {
            if (method !== "POST" || path !== ENROLLMENT_PATH) {
                throw new ObsetyncSecureTransportError("unauthenticated hybrid channel is only valid for enrollment");
            }
        } else if (path === BOOTSTRAP_PATH || path === ENROLLMENT_PATH) {
            throw new ObsetyncSecureTransportError("invalid authenticated request path");
        }
    }

    /**
     * Seal a request body for POST/PUT to `path` using `method`. Returns the
     * full wire-format bytes to place in the HTTP body.
     */
    async encryptRequest(
        method: string,
        path: string,
        body: Uint8Array,
        sequence: number,
    ): Promise<Uint8Array> {
        this.checkRoute(method, path);
        if (this.bearerBytes !== null && (!Number.isSafeInteger(sequence) || sequence <= 0)) {
            throw new ObsetyncSecureTransportError("request sequence must be a positive safe integer");
        }
        if (this.bearerBytes === null && sequence !== 0) {
            throw new ObsetyncSecureTransportError("unauthenticated request sequence must be zero");
        }
        if (this.bootstrapPublic && (body.length !== this.bootstrapPublic.length ||
            body.some((byte, i) => byte !== this.bootstrapPublic![i]))) {
            throw new ObsetyncSecureTransportError("bootstrap plaintext must be the exchange ML-KEM public key");
        }
        const nonce = randomNonce();
        const aad = buildAad(method, path);
        const key = await this.deriveAesKey(
            nonce,
            this.bootstrapPublic ? INFO_C2S_BOOT : INFO_C2S,
            "encrypt",
        );

        let plaintext = this.bootstrapPublic ?? body;
        if (this.bearerBytes !== null) {
            const sequenceBytes = new Uint8Array(SEQUENCE_LEN);
            new DataView(sequenceBytes.buffer).setBigUint64(0, BigInt(sequence), false);
            plaintext = concat(this.bearerBytes, sequenceBytes, body);
        }
        let ct: Uint8Array;
        try {
            ct = new Uint8Array(
                await crypto.subtle.encrypt(
                    { name: "AES-GCM", iv: bs(nonce), additionalData: bs(aad) },
                    key,
                    bs(plaintext),
                ),
            );
        } finally {
            // Default-mode plaintext is our own bearer+sequence+body copy.
            // Do not clear the caller-owned unauthenticated body view.
            if (this.bearerBytes !== null) plaintext.fill(0);
        }

        const headerLength = this.ticket ? REQUEST_HEADER_LEN : BOOTSTRAP_HEADER_LEN;
        const out = new Uint8Array(headerLength + ct.length);
        out[0] = HTTP_WIRE_VERSION;
        out.set(nonce, 1);
        out.set(this.ephPubRaw, 1 + NONCE_LEN);
        out.set(this.fingerprint, 1 + NONCE_LEN + PUBKEY_LEN);
        if (this.ticket) out.set(this.ticket, BOOTSTRAP_HEADER_LEN);
        out.set(ct, headerLength);
        return out;
    }

    /**
     * Open a response body received for the given request line. `nonceReq`
     * is the nonce of the request this response answers (see
     * `extractRequestNonce`) — the AAD binds it, so a response minted for a
     * different request fails authentication. Throws
     * `ObsetyncSecureTransportError` if the body is malformed, tampered,
     * replayed from another request, or encrypted against a different
     * session.
     */
    async decryptResponse(
        method: string,
        path: string,
        nonceReq: Uint8Array,
        wireBody: Uint8Array,
    ): Promise<DecryptedResponse> {
        this.checkRoute(method, path);
        if (wireBody.length === 256 && wireBody.every((byte) => byte === 0)) {
            throw new ObsetyncSessionStaleError();
        }
        if (wireBody.length < RESPONSE_HEADER_LEN + TAG_LEN) {
            throw new ObsetyncSecureTransportError(
                `response too short: ${wireBody.length} bytes, need at least ${RESPONSE_HEADER_LEN + TAG_LEN}`,
            );
        }
        if (wireBody[0] !== HTTP_WIRE_VERSION) {
            throw new ObsetyncSecureTransportError(`unsupported response wire version ${wireBody[0]}`);
        }
        // slice() returns a fresh ArrayBuffer-backed view — subarray() would
        // return a view sharing wireBody's backing store, which modern TS
        // types as potentially SharedArrayBuffer and rejects for Web Crypto.
        if (nonceReq.length !== NONCE_LEN) {
            throw new ObsetyncSecureTransportError(
                `request nonce must be ${NONCE_LEN} bytes, got ${nonceReq.length}`,
            );
        }
        const nonce = wireBody.slice(1, 1 + NONCE_LEN);
        const ct = wireBody.slice(RESPONSE_HEADER_LEN);
        const aad = buildResponseAad(method, path, nonceReq);
        const key = await this.deriveAesKey(
            nonce,
            this.bootstrapPublic ? INFO_S2C_BOOT : INFO_S2C,
            "decrypt",
        );

        try {
            const plaintext = new Uint8Array(
                await crypto.subtle.decrypt(
                    { name: "AES-GCM", iv: bs(nonce), additionalData: bs(aad) },
                    key,
                    bs(ct),
                ),
            );
            if (plaintext.length < 2) {
                throw new ObsetyncSecureTransportError("response has no semantic status");
            }
            return {
                status: new DataView(
                    plaintext.buffer,
                    plaintext.byteOffset,
                    plaintext.byteLength,
                ).getUint16(0, false),
                // Share the decrypted allocation here. The API boundary makes
                // one exact ArrayBuffer only for binary consumers; JSON
                // responses avoid an otherwise unconditional extra copy.
                body: plaintext.subarray(2),
            };
        } catch {
            throw new ObsetyncSecureTransportError(
                "response decryption failed (tampered, wrong server key, mismatched AAD, " +
                "or client/server version mismatch — update server and plugin together)",
            );
        }
    }
}

// --- WebSocket sealed frames (v3) --------------------------------------------
//
// Hybrid key material is fresh per ticket. Realtime and data use distinct
// HKDF info and AAD domains, with the ASCII ticket as salt.
//
//   frame   = [12B nonce | AES-256-GCM ct || 16B tag]  (Binary ws message)
//   AAD     = "obsetync/ws/v3 <dir> " || seq_be8       (per-direction counters)
//
// Sequence counters in the AAD kill replay/reordering inside the session; a
// frame that fails to open means tampering or desync — the channel reconnects
// with a fresh ticket.

const WS_AAD_PREFIX = "obsetync/ws/v3";
const WS_DATA_AAD_PREFIX = "obsetync/ws-data/v3";

export type ObsetyncWsProtocol = "realtime" | "data";

export interface WsTicket {
    ticket: string;
    expires_at: number;
    server_eph_pub: string;
    mlkem_ct: string;
}

function wsAad(
    protocol: ObsetyncWsProtocol,
    dir: "c2s" | "s2c",
    seq: number,
): Uint8Array {
    const generation = protocol === "data" ? WS_DATA_AAD_PREFIX : WS_AAD_PREFIX;
    const prefix = new TextEncoder().encode(`${generation} ${dir} `);
    const seqBytes = new Uint8Array(8);
    new DataView(seqBytes.buffer).setBigUint64(0, BigInt(seq), false); // big-endian
    return concat(prefix, seqBytes);
}

/** Sealed-frame context for one WS session (v3). */
export class ObsetyncWsSession {
    private seqOut = 0;
    private seqIn = 0;

    private constructor(
        private readonly c2sKey: CryptoKey,
        private readonly s2cKey: CryptoKey,
        private readonly protocol: ObsetyncWsProtocol,
    ) {}

    static async mint(
        requestTicket: (publicKey: string, kemPublicKey: string, purpose: ObsetyncWsProtocol) => Promise<WsTicket>,
        protocol: ObsetyncWsProtocol,
    ): Promise<{ ticket: string; session: ObsetyncWsSession }> {
        const keys = await HybridKeys.generate();
        try {
            const { ticket, expires_at, server_eph_pub, mlkem_ct } = await requestTicket(
                toBase64(keys.publicKey), toBase64(keys.kemPublic), protocol,
            );
            if (typeof ticket !== "string" || !/^[0-9a-f]{64}$/.test(ticket) ||
                !Number.isSafeInteger(expires_at) || expires_at <= 0) {
                throw new ObsetyncSecureTransportError("invalid WS ticket");
            }
            const shared = await keys.finish(fromBase64(server_eph_pub, 32), fromBase64(mlkem_ct, 1088));
            const session = await ObsetyncWsSession.create(shared, ticket, protocol);
            return { ticket, session };
        } finally {
            keys.dispose();
        }
    }

    /** Derive both directional keys and retire the shared hybrid material. */
    private static async create(
        shared: Uint8Array,
        ticketHex: string,
        protocol: ObsetyncWsProtocol,
    ): Promise<ObsetyncWsSession> {
        let hkdfKey: CryptoKey;
        try {
            hkdfKey = await crypto.subtle.importKey("raw", bs(shared), "HKDF", false, [
                "deriveBits",
            ]);
        } finally {
            shared.fill(0);
        }
        const salt = new TextEncoder().encode(ticketHex);
        const domain = protocol === "data" ? WS_DATA_AAD_PREFIX : WS_AAD_PREFIX;
        const derive = async (info: string, usage: KeyUsage): Promise<CryptoKey> => {
            const bits = await crypto.subtle.deriveBits(
                {
                    name: "HKDF",
                    hash: "SHA-256",
                    salt: bs(salt),
                    info: bs(new TextEncoder().encode(info)),
                },
                hkdfKey,
                256,
            );
            try {
                return await crypto.subtle.importKey(
                    "raw",
                    bits,
                    { name: "AES-GCM", length: 256 },
                    false,
                    [usage],
                );
            } finally {
                new Uint8Array(bits).fill(0);
            }
        };
        return new ObsetyncWsSession(
            await derive(`${domain}/c2s`, "encrypt"),
            await derive(`${domain}/s2c`, "decrypt"),
            protocol,
        );
    }

    /** Seal an inner JSON frame for sending (c2s). */
    async seal(innerJson: string): Promise<Uint8Array> {
        return this.sealBytes(new TextEncoder().encode(innerJson));
    }

    /** Seal arbitrary binary plaintext for the data lane. The cipher, key
     *  schedule, and directional sequence rule match realtime, while a
     *  generation-specific AAD domain prevents cross-protocol replay. A data
     *  lane always has its own ticket/session, so it cannot contend with
     *  realtime. */
    async sealBytes(plaintext: Uint8Array): Promise<Uint8Array> {
        const nonce = randomNonce();
        const aad = wsAad(this.protocol, "c2s", this.seqOut);
        this.seqOut++;
        const ct = new Uint8Array(
            await crypto.subtle.encrypt(
                { name: "AES-GCM", iv: bs(nonce), additionalData: bs(aad) },
                this.c2sKey,
                bs(plaintext),
            ),
        );
        return concat(nonce, ct);
    }

    /** Open a received sealed frame (s2c). Throws on tamper/desync. */
    async open(frame: Uint8Array): Promise<string> {
        return new TextDecoder().decode(await this.openBytes(frame));
    }

    /** Open arbitrary binary plaintext from the data lane. */
    async openBytes(frame: Uint8Array): Promise<Uint8Array> {
        if (frame.length < NONCE_LEN + TAG_LEN) {
            throw new ObsetyncSecureTransportError("ws frame too short");
        }
        const nonce = frame.slice(0, NONCE_LEN);
        const ct = frame.slice(NONCE_LEN);
        const aad = wsAad(this.protocol, "s2c", this.seqIn);
        this.seqIn++;
        try {
            return new Uint8Array(
                await crypto.subtle.decrypt(
                    { name: "AES-GCM", iv: bs(nonce), additionalData: bs(aad) },
                    this.s2cKey,
                    bs(ct),
                ),
            );
        } catch {
            throw new ObsetyncSecureTransportError(
                "ws frame failed to open (tampered or sequence desync)",
            );
        }
    }
}
