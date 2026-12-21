import type { TFolder } from "obsidian";
import type { DiffPage, FileDelta, OwnedObjects } from "./api";
import { isSafeVaultPath, pathAliasKey } from "./delta-validation";
import { yieldWork } from "./work-scheduler";
import type { PlatformIO } from "./platform";

/** Text is untrusted: the host must display it as plain text, never as Markdown or HTML. */
export interface FirstNotePreview { path: string; text: string; root: string }

export interface FirstNotePreviewHook {
    readonly signal: AbortSignal;
    /** Must become false on stop, hiding, local changes, filter or target-root changes. */
    isCurrent(path: string, root: string): boolean;
    /** Own and retire the asynchronous work with the plugin lifecycle. */
    run(work: () => Promise<void>): void;
    onPreview(preview: FirstNotePreview): void;
}

const MAX_PREVIEW_BYTES = 64 * 1024;
const MAX_PATH_DEPTH = 64;
const MAX_TRACKED_PATH = 4096;
const ZERO_ROOT = "0".repeat(64);

function overlaps(a: string, b: string): boolean {
    return a === b || a.startsWith(b + "/") || b.startsWith(a + "/");
}

/** Inspect only matching directories in the live vault index, never copy a full vault listing. */
export function previewPathClear(folder: TFolder, path: string): boolean {
    const target = pathAliasKey(path);
    let remaining = 512;
    const clear = (parent: TFolder): boolean => {
        for (const child of parent.children) {
            if (--remaining < 0 || child.path.length > MAX_TRACKED_PATH) return false;
            const key = pathAliasKey(child.path);
            if (!overlaps(key, target)) continue;
            if (!target.startsWith(key + "/") || !("children" in child) || !clear(child as TFolder)) return false;
        }
        return true;
    };
    return clear(folder);
}

/** One approved snapshot. Work never gates normal sync, but a retiring
 * engine must still join the real native request before freeing WASM. */
export class FirstNotePreviewSession implements FirstNotePreviewHook {
    private readonly controller = new AbortController();
    readonly signal = this.controller.signal;
    private target = "";
    private shown = false;
    work?: Promise<void>;

    constructor(private readonly root: string, private readonly current: (path: string) => boolean,
        private readonly show: (note: FirstNotePreview | null) => void) {}

    run(task: () => Promise<void>): void {
        if (!this.signal.aborted && !this.work) this.work = Promise.resolve().then(task).catch(() => {});
    }

    isCurrent(path: string, root: string): boolean {
        if (root !== this.root || this.signal.aborted || !this.current(path)) return false;
        this.target = pathAliasKey(path);
        return true;
    }

    onPreview(note: FirstNotePreview): void {
        if (!this.isCurrent(note.path, note.root)) return;
        this.shown = true;
        this.show(note);
    }

    changed(path: string): void {
        if (this.target && overlaps(this.target, pathAliasKey(path))) this.close();
    }

    close = (): void => {
        if (this.signal.aborted) return;
        this.controller.abort();
        this.target = "";
        if (this.shown) {
            try { this.show(null); } catch { /* A closed view cannot block sync. */ }
        }
    };
}

/** Fixed-size conservative set. Collisions may suppress previews but cannot make
 * an observed normalized path disappear. */
class PathFilter {
    static readonly bytes = 128 * 1024;
    private readonly bits = new Uint8Array(PathFilter.bytes);

    private bit(hash: number, write: boolean): boolean {
        const offset = (hash >>> 3) & (PathFilter.bytes - 1), mask = 1 << (hash & 7);
        const prior = this.bits[offset];
        if (write) this.bits[offset] = prior | mask;
        return !!(prior & mask);
    }
    add(a: number, b: number): void {
        this.bit(a, true); this.bit(b, true); this.bit(a + Math.imul(b, 3), true);
    }
    has(a: number, b: number): boolean {
        return this.bit(a, false) && this.bit(b, false) && this.bit(a + Math.imul(b, 3), false);
    }
}

/** Reuse the hash pair for every row. Each slash gives us a parent key
 * without allocating substrings or retaining a path list. */
class PathKey {
    a = 0;
    b = 0;
    parentConflict = false;

    read(path: string, files?: PathFilter, directories?: PathFilter): boolean {
        if (path.length > MAX_TRACKED_PATH) return false;
        let a = 2166136261, b = 0x9e3779b9, depth = 0, parentConflict = false;
        for (let i = 0; i < path.length; i++) {
            const code = path.charCodeAt(i);
            if (code === 47) {
                if (++depth > MAX_PATH_DEPTH) return false;
                if (files) parentConflict ||= files.has(a, b);
                directories?.add(a, b);
            }
            a = Math.imul(a ^ code, 16777619);
            b = Math.imul(b ^ code, 2246822519);
        }
        this.a = a;
        this.b = b;
        this.parentConflict = parentConflict;
        return true;
    }
}

/** Only for rows observed in one complete snapshot. A positive may be a
 * false alarm and needs exact resolution. The filter cannot prove presence. */
export class PathConflicts {
    static readonly bytes = 2 * PathFilter.bytes;
    private readonly files = new PathFilter();
    private readonly ambiguous = new PathFilter();
    private readonly key = new PathKey();

    observe(alias: string): boolean {
        if (!this.key.read(alias, undefined, this.ambiguous)) return false;
        const { a, b } = this.key;
        // A directory or a second canonical spelling disqualifies this exact key.
        if (this.files.has(a, b)) this.ambiguous.add(a, b);
        this.files.add(a, b);
        return true;
    }

    possible(alias: string): boolean {
        return !this.key.read(alias, this.files) || this.key.parentConflict ||
            this.ambiguous.has(this.key.a, this.key.b);
    }
}

/** Retains one candidate while the existing preflight reads the complete list. */
export class FirstNotePreviewScan {
    static readonly bytes = 2 * PathFilter.bytes;
    private readonly paths = new PathFilter();
    private readonly directories = new PathFilter();
    private readonly key = new PathKey();
    private seen = 0;
    private invalid = false;
    private candidate: FileDelta | null = null;
    private candidatePath = "";
    private candidateConflicts = false;
    private finished = false;

    constructor(private readonly root: string, private readonly count: number,
        private readonly ignored?: (path: string) => boolean) {}

    async observe(page: DiffPage, signal?: AbortSignal): Promise<void> {
        if (this.invalid || this.finished) { this.invalid = true; return; }
        if (page.fromRoot !== ZERO_ROOT || page.toRoot !== this.root || !page.deltas.length) { this.invalid = true; return; }
        let slice = performance.now();
        // Date-prefixed notes often sort oldest first. Walk this page backwards,
        // preferring its earlier row on ties but never replacing an equal winner from a prior page.
        const previousTime = this.candidate?.mtime_ms ?? -1;
        for (let index = page.deltas.length - 1; index >= 0; index--) {
            const delta = page.deltas[index];
            if (this.seen % 64 === 0 && performance.now() - slice >= 4) {
                await yieldWork({ signal });
                slice = performance.now();
            }
            if (++this.seen > this.count || delta.action !== "added" || !isSafeVaultPath(delta.path)) {
                this.invalid = true; return;
            }
            const path = pathAliasKey(delta.path);
            if (!this.key.read(path, this.paths, this.directories)) { this.invalid = true; return; }
            const { a, b, parentConflict } = this.key;
            if (this.candidate && overlaps(this.candidatePath, path)) this.candidateConflicts = true;
            const time = delta.mtime_ms ?? -1;
            const eligible = Number.isSafeInteger(time) && time > previousTime &&
                time >= (this.candidate?.mtime_ms ?? -1) && /\.md$/i.test(delta.path) &&
                typeof delta.hash === "string" && /^[0-9a-f]{64}$/.test(delta.hash) &&
                Number.isSafeInteger(delta.size) && delta.size! >= 0 && delta.size! <= MAX_PREVIEW_BYTES;
            if (eligible) {
                let ignored: boolean;
                try { ignored = this.ignored?.(delta.path) ?? false; } catch { this.invalid = true; return; }
                if (!ignored) {
                    this.candidate = { ...delta };
                    this.candidatePath = path;
                    this.candidateConflicts = parentConflict || this.paths.has(a, b) || this.directories.has(a, b);
                }
            }
            this.paths.add(a, b);
        }
        if (page.nextCursor ? this.seen >= this.count : this.seen !== this.count) this.invalid = true;
        if (!page.nextCursor) this.finished = true;
    }

    result(): FileDelta | null {
        return !this.invalid && this.finished && !this.candidateConflicts ? this.candidate : null;
    }
}

interface PreviewApi {
    getPreviewContentOwned(hash: string, size: number, signal: AbortSignal): Promise<OwnedObjects | null>;
    previewHeadMatches(vaultId: string, root: string, signal: AbortSignal): Promise<boolean>;
}

/** Fire-and-forget only through the lifecycle owner. Never writes or advances a cursor. */
export function scheduleFirstNotePreview(options: {
    hook: FirstNotePreviewHook; candidate: FileDelta | null; root: string; vaultId: string;
    api: PreviewApi; io: PlatformIO; hash(bytes: Uint8Array): string;
    isIgnored?: (path: string) => boolean; hasLocal(path: string): boolean;
}): void {
    const { hook, candidate, root, vaultId, api, io } = options;
    if (!candidate || candidate.action !== "added" || typeof candidate.path !== "string" ||
        !isSafeVaultPath(candidate.path) || !/\.md$/i.test(candidate.path) ||
        typeof candidate.hash !== "string" || !/^[0-9a-f]{64}$/.test(candidate.hash) ||
        !Number.isSafeInteger(candidate.size) || candidate.size! < 0 || candidate.size! > MAX_PREVIEW_BYTES ||
        !/^[0-9a-f]{64}$/.test(root)) return;
    const path = candidate.path, hash = candidate.hash, size = candidate.size!;
    const current = () => !hook.signal.aborted && hook.isCurrent(path, root) &&
        !options.hasLocal(path) && !(options.isIgnored?.(path) ?? false);
    try {
        hook.run(async () => {
            try {
                if (!current()) return;
                if (await io.stat(path) || !current()) return;
                const owned = await api.getPreviewContentOwned(hash, size, hook.signal);
                if (!owned) return;
                try {
                    if (!current()) return;
                    const data = owned.objects.get(hash);
                    if (!data || data.byteLength !== size || options.hash(data).toLowerCase() !== hash) return;
                    let text: string;
                    try { text = new TextDecoder("utf-8", { fatal: true }).decode(data); }
                    catch { return; }
                    if (/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/.test(text) || !current()) return;
                    const currentHead = await api.previewHeadMatches(vaultId, root, hook.signal);
                    if (!current() || !currentHead) return;
                    if (await io.stat(path) || !current()) return;
                    hook.onPreview({ path, text, root });
                } finally { owned.release(); }
            } catch { /* Optional preview cannot fail the pull. */ }
        });
    } catch { /* A stopped lifecycle may reject new work synchronously. */ }
}
