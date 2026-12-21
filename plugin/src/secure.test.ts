import { strict as assert } from "node:assert";
import { mock } from "node:test";
import { x25519 } from "@noble/curves/ed25519.js";
import { ml_kem768 } from "@noble/post-quantum/ml-kem.js";
import { HybridKeys } from "./hybrid";
import {
    HTTP_WIRE_VERSION,
    ObsetyncSecureChannel,
    ObsetyncSessionStaleError,
    ObsetyncWsSession,
    extractRequestNonce,
} from "./secure";

const bs = (value: Uint8Array): BufferSource => value as unknown as BufferSource;

function concat(...parts: Uint8Array[]): Uint8Array {
    const result = new Uint8Array(parts.reduce((sum, part) => sum + part.length, 0));
    let offset = 0;
    for (const part of parts) {
        result.set(part, offset);
        offset += part.length;
    }
    return result;
}

function b64(value: Uint8Array): string {
    return Buffer.from(value).toString("base64");
}

async function aesKey(material: Uint8Array, nonce: Uint8Array, info: string): Promise<CryptoKey> {
    const hkdf = await crypto.subtle.importKey("raw", bs(material), "HKDF", false, ["deriveBits"]);
    const bits = await crypto.subtle.deriveBits(
        {
            name: "HKDF",
            hash: "SHA-256",
            salt: bs(nonce),
            info: bs(new TextEncoder().encode(info)),
        },
        hkdf,
        256,
    );
    return crypto.subtle.importKey("raw", bits, "AES-GCM", false, ["encrypt", "decrypt"]);
}

async function run(): Promise<void> {
    const disposal = mock.method(HybridKeys.prototype, "dispose");
    try {
        const offline = new Error("ticket service offline");
        await assert.rejects(ObsetyncWsSession.mint(async () => { throw offline; }, "data"),
            error => error === offline);
        await assert.rejects(ObsetyncWsSession.mint(async () => ({
            ticket: "ab".repeat(32), expires_at: 1, server_eph_pub: "!", mlkem_ct: "!",
        }), "realtime"));
        await assert.rejects(ObsetyncWsSession.mint(async () => ({
            ticket: "AB".repeat(32), expires_at: 1, server_eph_pub: "!", mlkem_ct: "!",
        }), "realtime"), /invalid WS ticket/);
        assert.ok(disposal.mock.calls.length >= 3, "failed WS exchanges did not dispose key owners");
    } finally {
        disposal.mock.restore();
    }
    const staticPrivate = crypto.getRandomValues(new Uint8Array(32));
    const ephemeralPrivate = crypto.getRandomValues(new Uint8Array(32));
    const staticPublic = x25519.getPublicKey(staticPrivate);
    const ephemeralPublic = x25519.getPublicKey(ephemeralPrivate);
    const bearer = "ab".repeat(32);
    const bootstrapPath = "/api/v1/server-eph";

    async function establish(bearerToken: string | null) {
        let bootstrapOwner!: ObsetyncSecureChannel;
        let clientPublic!: Uint8Array;
        const ticket = crypto.getRandomValues(new Uint8Array(92));
        const keyMaterial = new Uint8Array(128);
        const channel = await ObsetyncSecureChannel.establish(staticPublic, bearerToken, async (bootstrap, kemPublic) => {
            bootstrapOwner = bootstrap;
            assert.equal(kemPublic.length, 1184);
            await assert.rejects(bootstrap.encryptRequest("POST", "/other", kemPublic, 0));
            await assert.rejects(bootstrap.encryptRequest("POST", bootstrapPath, new Uint8Array(1184), 0));
            await assert.rejects(bootstrap.encryptRequest("POST", bootstrapPath, kemPublic, 1));
            const wire = await bootstrap.encryptRequest("POST", bootstrapPath, kemPublic, 0);
            assert.equal(wire[0], 3);
            assert.equal(wire.length, 53 + 1184 + 16);
            assert.deepEqual(wire.slice(45, 53), new Uint8Array(8));
            clientPublic = wire.slice(13, 45);
            const dh = x25519.getSharedSecret(staticPrivate, clientPublic);
            const rotating = x25519.getSharedSecret(ephemeralPrivate, clientPublic);
            const requestNonce = extractRequestNonce(wire);
            const aad = new TextEncoder().encode("obsetync/v3 POST /api/v1/server-eph");
            const requestKey = await aesKey(dh, requestNonce, "obsetync/v3/c2s-boot");
            const material = new Uint8Array(await crypto.subtle.decrypt(
                { name: "AES-GCM", iv: bs(requestNonce), additionalData: bs(aad) },
                requestKey, bs(wire.slice(53)),
            ));
            assert.deepEqual(material, kemPublic);
            const { cipherText, sharedSecret } = ml_kem768.encapsulate(material);
            try {
                const binding = new Uint8Array(await crypto.subtle.digest("SHA-256", bs(concat(
                    new TextEncoder().encode("obsetync/v3/ml-kem-768"), material, cipherText,
                ))));
                keyMaterial.set(dh);
                keyMaterial.set(rotating, 32);
                keyMaterial.set(sharedSecret, 64);
                keyMaterial.set(binding, 96);
                const result = {
                    wire_version: "0x03", Es_pub: b64(ephemeralPublic),
                    valid_until: Math.floor(Date.now() / 1000) + 7200,
                    mlkem_ct: b64(cipherText), mlkem_ticket: b64(ticket),
                    capabilities: ["fixture"], limits: { fixture: 77 },
                };
                const nonce = crypto.getRandomValues(new Uint8Array(12));
                const key = await aesKey(dh, nonce, "obsetync/v3/s2c-boot");
                const response = new Uint8Array(await crypto.subtle.encrypt(
                    { name: "AES-GCM", iv: bs(nonce), additionalData: bs(concat(aad, requestNonce)) },
                    key, bs(concat(Uint8Array.of(0, 200), new TextEncoder().encode(JSON.stringify(result)))),
                ));
                const opened = await bootstrap.decryptResponse("POST", bootstrapPath, requestNonce,
                    concat(Uint8Array.of(3), nonce, response));
                assert.equal(opened.status, 200);
                return JSON.parse(new TextDecoder().decode(opened.body));
            } finally {
                dh.fill(0);
                rotating.fill(0);
                sharedSecret.fill(0);
            }
        });
        await assert.rejects(bootstrapOwner.encryptRequest("POST", bootstrapPath, new Uint8Array(1184), 0));
        assert.deepEqual(channel.bundle.capabilities, ["fixture"]);
        assert.equal(channel.bundle.mlkem_ticket, b64(ticket));
        assert.equal(channel.isStale(), false);
        assert.equal(channel.isStale(channel.bundle.valid_until - 1), false);
        assert.equal(channel.isStale(channel.bundle.valid_until), true);
        return { channel, keyMaterial, clientPublic, ticket };
    }

    const { channel, keyMaterial, clientPublic, ticket } = await establish(bearer);
    const method = "PUT";
    const path = "/api/v1/content/example";
    const body = new TextEncoder().encode("payload");
    await assert.rejects(channel.encryptRequest(method, path, body, 0));
    await assert.rejects(channel.encryptRequest("POST", bootstrapPath, body, 42));
    await assert.rejects(channel.encryptRequest("POST", "/api/v1/enrollment/claim", body, 42));
    const wire = await channel.encryptRequest(method, path, body, 42);
    assert.equal(wire[0], 3);
    assert.equal(HTTP_WIRE_VERSION, 3);
    assert.equal(wire.length, 145 + 64 + 8 + body.length + 16);
    assert.deepEqual(wire.slice(13, 45), clientPublic, "ordinary channel must reuse bootstrap X25519 public key");
    const expectedFingerprint = new Uint8Array(
        await crypto.subtle.digest("SHA-256", bs(ephemeralPublic)),
    ).slice(0, 8);
    assert.deepEqual(wire.slice(45, 53), expectedFingerprint);
    assert.deepEqual(wire.slice(53, 145), ticket);
    const requestNonce = extractRequestNonce(wire);
    const requestKey = await aesKey(keyMaterial, requestNonce, "obsetync/v3/c2s");
    const requestPlaintext = new Uint8Array(
        await crypto.subtle.decrypt(
            {
                name: "AES-GCM",
                iv: bs(requestNonce),
                additionalData: bs(new TextEncoder().encode(`obsetync/v3 ${method} ${path}`)),
            },
            requestKey,
            bs(wire.slice(145)),
        ),
    );
    assert.equal(new TextDecoder().decode(requestPlaintext.slice(0, 64)), bearer);
    assert.equal(new DataView(requestPlaintext.buffer).getBigUint64(64, false), 42n);
    assert.equal(new TextDecoder().decode(requestPlaintext.slice(72)), "payload");

    const responseNonce = crypto.getRandomValues(new Uint8Array(12));
    const responseKey = await aesKey(keyMaterial, responseNonce, "obsetync/v3/s2c");
    const responsePlaintext = concat(new Uint8Array([0x01, 0x99]), new TextEncoder().encode("conflict"));
    const responseAad = concat(
        new TextEncoder().encode(`obsetync/v3 ${method} ${path}`),
        requestNonce,
    );
    const responseCiphertext = new Uint8Array(await crypto.subtle.encrypt(
        { name: "AES-GCM", iv: bs(responseNonce), additionalData: bs(responseAad) },
        responseKey,
        bs(responsePlaintext),
    ));
    const response = concat(Uint8Array.of(3), responseNonce, responseCiphertext);
    const opened = await channel.decryptResponse(method, path, requestNonce, response);
    assert.equal(opened.status, 409);
    assert.equal(new TextDecoder().decode(opened.body), "conflict");
    await assert.rejects(channel.decryptResponse(method, path, crypto.getRandomValues(new Uint8Array(12)), response));
    await assert.rejects(channel.decryptResponse(method, path, requestNonce,
        concat(Uint8Array.of(2), responseNonce, responseCiphertext)));
    await assert.rejects(channel.decryptResponse(method, path, requestNonce, new Uint8Array(256)),
        ObsetyncSessionStaleError);

    const enrollment = await establish(null);
    const claimPath = "/api/v1/enrollment/claim";
    await assert.rejects(enrollment.channel.encryptRequest("POST", "/other", body, 0));
    await assert.rejects(enrollment.channel.encryptRequest("POST", claimPath, body, 1));
    const claim = await enrollment.channel.encryptRequest("POST", claimPath, body, 0);
    assert.equal(claim.length, 145 + body.length + 16, "enrollment must contain no bearer or sequence");
    const claimNonce = extractRequestNonce(claim);
    const claimKey = await aesKey(enrollment.keyMaterial, claimNonce, "obsetync/v3/c2s");
    const claimPlaintext = new Uint8Array(await crypto.subtle.decrypt(
        { name: "AES-GCM", iv: bs(claimNonce), additionalData: bs(new TextEncoder().encode("obsetync/v3 POST " + claimPath)) },
        claimKey, bs(claim.slice(145)),
    ));
    assert.deepEqual(claimPlaintext, body);
    enrollment.keyMaterial.fill(0);

    const validBundle = channel.bundle;
    for (const bad of [
        { ...validBundle, wire_version: "0x02" },
        { ...validBundle, valid_until: 0 },
        { ...validBundle, mlkem_ct: b64(new Uint8Array(1087)) },
        { ...validBundle, mlkem_ticket: b64(new Uint8Array(91)) },
        { ...validBundle, Es_pub: "A".repeat(44) },
    ]) {
        await assert.rejects(ObsetyncSecureChannel.establish(staticPublic, bearer, async () => bad));
    }

    // The data lane and realtime have distinct hybrid HKDF and AAD domains.
    // Exercise the production client against independently constructed peer frames.
    const wsServerPrivate = crypto.getRandomValues(new Uint8Array(32));
    const wsServerPublic = x25519.getPublicKey(wsServerPrivate);
    const wsTicket = "cd".repeat(32);
    const wsShared = new Uint8Array(96);
    const { ticket: mintedWsTicket, session: wsSession } = await ObsetyncWsSession.mint(async (publicKey, kemPublicKey, purpose) => {
        assert.equal(purpose, "data");
        const clientPublic = new Uint8Array(Buffer.from(publicKey, "base64"));
        const kemPublic = new Uint8Array(Buffer.from(kemPublicKey, "base64"));
        assert.equal(clientPublic.byteLength, 32);
        assert.equal(kemPublic.byteLength, 1184);
        const dh = x25519.getSharedSecret(wsServerPrivate, clientPublic);
        const { cipherText, sharedSecret } = ml_kem768.encapsulate(kemPublic);
        try {
            const binding = new Uint8Array(await crypto.subtle.digest("SHA-256", bs(concat(
                new TextEncoder().encode("obsetync/v3/ml-kem-768"), kemPublic, cipherText,
            ))));
            wsShared.set(dh, 0);
            wsShared.set(sharedSecret, 32);
            wsShared.set(binding, 64);
            return { ticket: wsTicket, expires_at: 1, server_eph_pub: b64(wsServerPublic), mlkem_ct: b64(cipherText) };
        } finally {
            dh.fill(0);
            sharedSecret.fill(0);
        }
    }, "data");
    assert.equal(mintedWsTicket, wsTicket);
    const ticketSalt = new TextEncoder().encode(wsTicket);
    const c2sKey = await aesKey(wsShared, ticketSalt, "obsetync/ws-data/v3/c2s");
    const realtimeKey = await aesKey(wsShared, ticketSalt, "obsetync/ws/v3/c2s");
    const dataPrefix = new TextEncoder().encode("obsetync/ws-data/v3 c2s ");
    const realtimePrefix = new TextEncoder().encode("obsetync/ws/v3 c2s ");
    const sequenceZero = new Uint8Array(8);
    const sealedData = await wsSession.sealBytes(new TextEncoder().encode("OBW1 data"));
    const openedData = new Uint8Array(await crypto.subtle.decrypt(
        {
            name: "AES-GCM",
            iv: bs(sealedData.slice(0, 12)),
            additionalData: bs(concat(dataPrefix, sequenceZero)),
        },
        c2sKey,
        bs(sealedData.slice(12)),
    ));
    assert.equal(new TextDecoder().decode(openedData), "OBW1 data");
    await assert.rejects(crypto.subtle.decrypt(
        {
            name: "AES-GCM",
            iv: bs(sealedData.slice(0, 12)),
            additionalData: bs(concat(realtimePrefix, sequenceZero)),
        },
        c2sKey,
        bs(sealedData.slice(12)),
    ));
    await assert.rejects(crypto.subtle.decrypt(
        { name: "AES-GCM", iv: bs(sealedData.slice(0, 12)), additionalData: bs(concat(dataPrefix, sequenceZero)) },
        realtimeKey,
        bs(sealedData.slice(12)),
    ));

    const s2cKey = await aesKey(wsShared, ticketSalt, "obsetync/ws-data/v3/s2c");
    const wsResponseNonce = crypto.getRandomValues(new Uint8Array(12));
    const responseBytes = new TextEncoder().encode("OBW1 response");
    const wsResponseCiphertext = new Uint8Array(await crypto.subtle.encrypt(
        {
            name: "AES-GCM",
            iv: bs(wsResponseNonce),
            additionalData: bs(concat(
                new TextEncoder().encode("obsetync/ws-data/v3 s2c "),
                sequenceZero,
            )),
        },
        s2cKey,
        bs(responseBytes),
    ));
    assert.equal(
        new TextDecoder().decode(await wsSession.openBytes(
            concat(wsResponseNonce, wsResponseCiphertext),
        )),
        "OBW1 response",
    );

    staticPrivate.fill(0);
    ephemeralPrivate.fill(0);
    keyMaterial.fill(0);
    wsServerPrivate.fill(0);
    wsShared.fill(0);
    console.log("secure.test: HTTP and WebSocket transport checks passed");
}

void run();
