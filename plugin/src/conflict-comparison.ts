import type { PlatformIO } from "./platform";
import { isSafeVaultPath } from "./delta-validation";
import { reserveTransientWorkset } from "./transient-memory";
import { readAdmittedHashSource } from "./push";
import type { FileStat } from "./file-safety";

export const COMPARISON_LIMIT = 16 * 1024;

export function safeConflictPath(path: string): boolean {
    return isSafeVaultPath(path) && !path.toLowerCase().startsWith(".obsidian/");
}

export async function readComparison(io: PlatformIO, path: string, stat: FileStat, signal: AbortSignal): Promise<string> {
    if (!safeConflictPath(path) || !Number.isSafeInteger(stat.size) || stat.size < 0 ||
        stat.size > COMPARISON_LIMIT || !Number.isFinite(stat.mtime) || stat.mtime < 0) throw new Error("invalid file");
    const decode = (bytes: Uint8Array) => {
        if (signal.aborted || bytes.byteLength !== stat.size || bytes.buffer.byteLength > COMPARISON_LIMIT)
            throw new Error("invalid bounded read");
        return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
    };
    const reader = stat.size ? await io.openMobileRangeReader?.(path, stat, signal) : null;
    if (reader) {
        try {
            const part = await reader.read(0, stat.size, signal);
            try { return decode(part.bytes); }
            finally { part.release(); }
        } finally { reader.close(); }
    }
    const lease = await reserveTransientWorkset(stat.size * 3 + 65536, { signal });
    try {
        const bytes = await io.readFileIdentityVerified?.(path, stat, signal);
        if (bytes) return decode(bytes);
        // Some mobile adapters cannot serve ranges. Check their own stat immediately before the small read.
        if (!io.readFileAfterStat || !io.openMobileRangeReader) throw new Error("bounded reader unavailable");
        const read = await readAdmittedHashSource(io, path, stat, signal);
        if (read.mtime !== stat.mtime) throw new Error("comparison source changed");
        return decode(read.data);
    } finally { lease.release(); }
}
