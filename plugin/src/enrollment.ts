import { fromBase64 } from "./wire-base64";

/** Public identity and watermark only. Never copy a token into this record. */
export interface RetiredEnrollment {
    scopeHash: string;
    lastSequence: number;
    vaultId: string;
    serverBoxPub: string;
    deviceId: string;
}

export interface ConnectionReview {
    serverUrl: string;
    vaultId: string;
    deviceName: string;
    queued: number;
    journal: number;
    blocking: string | null;
    firstSyncPending: boolean;
}

export interface FirstSyncPlan {
    serverUrl: string;
    vaultId: string;
    deviceId: string;
    localFiles: number;
    remoteFiles: number;
    root: string | null;
    includeConfig: boolean;
    ignores: readonly string[];
}

export const isValidVaultId = (id: string) => /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/.test(id);

export function validateVaultId(id: string): void {
    if (!isValidVaultId(id)) throw new Error(
        "Vault ID must be 1–128 ASCII letters, digits, dots, underscores, or hyphens and must start with a letter or digit",
    );
}

/** Volatile only. A setup contains a one-use secret, never a saved preference. */
export interface EnrollmentSetup {
    readonly obsetync: 1;
    readonly server: string;
    readonly vault: string;
    readonly name: string;
    readonly code: string;
    readonly key: string;
    readonly expires: number;
}

export function checkSetup(setup: EnrollmentSetup, retired?: RetiredEnrollment): void {
    if (retired && (setup.vault !== retired.vaultId || setup.key !== retired.serverBoxPub))
        throw new Error("This setup belongs to a different vault or server key. Use a separate local vault.");
    if (setup.expires <= Math.floor(Date.now() / 1000))
        throw new Error("This setup has expired. Create a new code in Add Device.");
}

/** The clipboard and local image decoder must pass the same checks before any network access. */
export function parseEnrollmentSetup(input: string, retired?: RetiredEnrollment): EnrollmentSetup {
    const invalid = () => new Error("Invalid setup. Use Copy setup in Add Device or choose the QR image.");
    if (input.length > 1024 + 8) throw invalid();
    const raw = input.trim();
    if (new TextEncoder().encode(raw).length > 1024) throw invalid();
    let setup: EnrollmentSetup;
    try { setup = JSON.parse(raw); } catch { throw invalid(); }
    if (!setup || setup.obsetync !== 1 || Object.keys(setup).length !== 7 ||
        typeof setup.server !== "string" || !/^[\x21-\x7e]{1,512}$/.test(setup.server) ||
        !enrollmentEndpoint(setup.server) || new URL(setup.server).port === "0" ||
        typeof setup.name !== "string" || !setup.name || setup.name.trim() !== setup.name ||
        /[\x00-\x1f\x7f-\x9f\ud800-\udfff]/u.test(setup.name) || new TextEncoder().encode(setup.name).length > 128 ||
        typeof setup.vault !== "string" || typeof setup.code !== "string" || !/^[A-Z]{4}-[0-9]{4}$/.test(setup.code) ||
        !Number.isSafeInteger(setup.expires) || setup.expires > 8_640_000_000_000) throw invalid();
    const url = new URL(setup.server);
    if (url.href !== setup.server && url.origin !== setup.server) throw invalid();
    validateVaultId(setup.vault);
    try { if (!fromBase64(setup.key, 32).some(byte => byte !== 0)) throw invalid(); }
    catch { throw invalid(); }
    checkSetup(setup, retired);
    return Object.freeze(setup);
}

/** Claims go only to the configured sync origin, including its proxy path. */
export function enrollmentEndpoint(base: string): { url: string; needsConsent: boolean } | null {
    if (!/^https?:\/\/[^/]/i.test(base) || base.length > 8192 || /[\s\x00-\x1f\x7f\\?#]/.test(base) ||
        /^https?:\/\/[^/]*@/i.test(base)) return null;
    try {
        const url = new URL(base.replace(/\/$/, "") + "/api/v1/enrollment/claim");
        const local = ["127.0.0.1", "[::1]", "localhost"].includes(url.hostname);
        return { url: url.href, needsConsent: url.protocol === "http:" && !local };
    } catch { return null; }
}
