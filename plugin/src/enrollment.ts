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
