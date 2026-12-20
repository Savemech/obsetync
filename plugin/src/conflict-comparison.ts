import type { PlatformIO } from "./platform";
import { isSafeVaultPath } from "./delta-validation";
import { reserveTransientWorkset } from "./transient-memory";
import type { FileStat } from "./file-safety";

export const COMPARISON_LIMIT = 16 * 1024;

export function safeConflictPath(path: string): boolean {
    return isSafeVaultPath(path) && !path.toLowerCase().startsWith(".obsidian/");
}

export async function readComparison(io: PlatformIO, path: string, stat: FileStat, signal: AbortSignal): Promise<string> {
    if (!safeConflictPath(path) || !Number.isSafeInteger(stat.size) || stat.size < 0 ||
        stat.size > COMPARISON_LIMIT || !Number.isFinite(stat.mtime) || stat.mtime < 0) throw new Error("invalid file");
    if (io.readFileIdentityVerified) {
        const lease = await reserveTransientWorkset(stat.size * 3 + 65536, { signal: signal });
        try {
            const bytes = await io.readFileIdentityVerified(path, stat, signal);
            if (bytes !== null) {
                if (bytes.byteLength !== stat.size || bytes.buffer.byteLength > COMPARISON_LIMIT) throw new Error("invalid bounded read");
                return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
            }
        } finally { lease.release(); }
    }
    if (!stat.size || !io.openMobileRangeReader) throw new Error("bounded reader unavailable");
    const reader = await io.openMobileRangeReader(path, stat, signal);
    if (!reader) throw new Error("bounded reader unavailable");
    try {
        const part = await reader.read(0, stat.size, signal);
        try {
            if (part.bytes.byteLength !== stat.size || part.bytes.buffer.byteLength > COMPARISON_LIMIT) throw new Error("invalid bounded read");
            return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(part.bytes);
        } finally { part.release(); }
    } finally { reader.close(); }
}
