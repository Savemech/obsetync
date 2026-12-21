import { x25519 } from "@noble/curves/ed25519.js";
import { ml_kem768 } from "@noble/post-quantum/ml-kem.js";

const X25519_BYTES = 32;
const KEM_PUBLIC_BYTES = 1184;
const KEM_CIPHERTEXT_BYTES = 1088;
const KEM_DOMAIN = new TextEncoder().encode("obsetync/v3/ml-kem-768");

export function toBase64(bytes: Uint8Array): string {
    let binary = "";
    for (const byte of bytes) binary += String.fromCharCode(byte);
    return btoa(binary);
}

/** Decode one canonical, fixed-size public wire field before allocating. */
export function fromBase64(input: unknown, length: number): Uint8Array {
    if (typeof input !== "string" || input.length !== Math.ceil(length / 3) * 4 ||
        !/^[A-Za-z0-9+/]+={0,2}$/.test(input)) throw new Error("invalid base64 key field");
    const binary = atob(input);
    if (binary.length !== length || btoa(binary) !== input) throw new Error("invalid base64 key field");
    const bytes = new Uint8Array(length);
    for (let i = 0; i < length; i++) bytes[i] = binary.charCodeAt(i);
    return bytes;
}

/** Own the ephemeral X25519 and ML-KEM key material for exactly one exchange. */
export class HybridKeys {
    private disposed = false;

    private constructor(
        readonly publicKey: Uint8Array,
        readonly kemPublic: Uint8Array,
        private readonly xSecret: Uint8Array,
        private readonly kemSecret: Uint8Array,
    ) {}

    static async generate(): Promise<HybridKeys> {
        const xSecret = new Uint8Array(X25519_BYTES);
        const seed = new Uint8Array(64);
        let kemSecret: Uint8Array | undefined;
        try {
            crypto.getRandomValues(xSecret);
            crypto.getRandomValues(seed);
            const pair = ml_kem768.keygen(seed);
            kemSecret = pair.secretKey;
            return new HybridKeys(x25519.getPublicKey(xSecret), pair.publicKey, xSecret, kemSecret);
        } catch (error) {
            xSecret.fill(0);
            kemSecret?.fill(0);
            throw error;
        } finally { seed.fill(0); }
    }

    /** The HTTP bootstrap and ordinary channel use the same ephemeral key. */
    x25519Shared(peer: Uint8Array): Uint8Array {
        if (this.disposed || peer.length !== X25519_BYTES) throw new Error("invalid X25519 exchange");
        const shared = x25519.getSharedSecret(this.xSecret, peer);
        if (shared.every(byte => byte === 0)) {
            shared.fill(0);
            throw new Error("non-contributory X25519 key");
        }
        return shared;
    }

    async finish(peer: Uint8Array, ciphertext: Uint8Array): Promise<Uint8Array> {
        let dh: Uint8Array | undefined;
        let kem: Uint8Array | undefined;
        try {
            if (this.disposed || ciphertext.length !== KEM_CIPHERTEXT_BYTES || this.kemPublic.length !== KEM_PUBLIC_BYTES) {
                throw new Error("invalid hybrid exchange");
            }
            dh = this.x25519Shared(peer);
            kem = ml_kem768.decapsulate(ciphertext, this.kemSecret);
            const transcript = new Uint8Array(KEM_DOMAIN.length + KEM_PUBLIC_BYTES + KEM_CIPHERTEXT_BYTES);
            transcript.set(KEM_DOMAIN);
            transcript.set(this.kemPublic, KEM_DOMAIN.length);
            transcript.set(ciphertext, KEM_DOMAIN.length + KEM_PUBLIC_BYTES);
            const binding = new Uint8Array(await crypto.subtle.digest("SHA-256", transcript));
            const material = new Uint8Array(96);
            material.set(dh);
            material.set(kem, 32);
            material.set(binding, 64);
            return material;
        } finally {
            dh?.fill(0);
            kem?.fill(0);
            this.dispose();
        }
    }

    dispose(): void {
        this.disposed = true;
        this.xSecret.fill(0);
        this.kemSecret.fill(0);
    }
}
