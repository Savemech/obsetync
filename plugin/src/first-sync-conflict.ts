import type { FileDelta, ObsetyncApi } from "./api";
import { BulkObjectKind } from "./bulk-codec";
import { COMPARISON_LIMIT, readComparison, safeConflictPath } from "./conflict-comparison";
import { digestConflictCopyPath } from "./conflict-path";
import type { PlatformIO } from "./platform";
import type { WasmModule } from "./push";

export interface FirstSyncConflictReview {
    readonly path: string;
    readonly localText: string;
    readonly remoteText: string;
    readonly copyPath: string | null;
}

export interface FirstSyncTarget {
    path: string;
    hash: string;
    size: number;
    root: string;
}

export function canCompareFirstSync(delta: FileDelta): delta is FileDelta & { hash: string; size: number } {
    return (delta.action === "added" || delta.action === "modified") && !delta.old_path &&
        safeConflictPath(delta.path) && /\.(?:md|txt)$/i.test(delta.path) &&
        Number.isSafeInteger(delta.size) && delta.size! >= 0 && delta.size! <= COMPARISON_LIMIT &&
        typeof delta.hash === "string" && /^[0-9a-f]{64}$/.test(delta.hash);
}

export async function readFirstSyncText(io: PlatformIO, path: string, signal: AbortSignal) {
    const stat = await io.stat(path);
    if (!stat) throw new Error("Missing file");
    const text = await readComparison(io, path, stat, signal);
    const after = await io.stat(path);
    if (!after || after.size !== stat.size || after.mtime !== stat.mtime || text.includes("\0"))
        throw new Error("File changed or unsupported text");
    return { text, stat };
}

export async function compareFirstSync(target: FirstSyncTarget, io: PlatformIO, api: ObsetyncApi,
    wasm: WasmModule, signal: AbortSignal): Promise<FirstSyncConflictReview> {
    const { path, hash, size } = target;
    const { text: localText } = await readFirstSyncText(io, path, signal);
    const lease = await api.getObjectsOwned(BulkObjectKind.Content, [hash], undefined, signal);
    let remoteText: string;
    try {
        const bytes = lease.objects.get(hash);
        if (!bytes || bytes.byteLength !== size || wasm.wasm_hash(bytes) !== hash || bytes.includes(0))
            throw new Error("Version could not be verified");
        remoteText = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
    } finally { lease.release(); }
    const copyPath = localText === remoteText ? null :
        digestConflictCopyPath(path, wasm.wasm_hash(crypto.getRandomValues(new Uint8Array(16))).slice(0, 20));
    return Object.freeze({ path, localText, remoteText, copyPath });
}
