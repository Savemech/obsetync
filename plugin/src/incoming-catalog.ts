import type { FileDelta, ObsetyncApi } from "./api";
import { isSafeVaultPath, pathAliasKey } from "./delta-validation";
import { PathConflicts } from "./first-note-preview";
import type { ResourceReservation } from "./resource-budget";
import { assertRootTreeEntryCount } from "./root-tree-repair";
import { reserveTransientWorkset } from "./transient-memory";
import { throwIfWorkAborted, yieldWork } from "./work-scheduler";

const ZERO_ROOT = "0".repeat(64);
const HASH = /^[0-9a-f]{64}$/;
const PAGE_ROWS = 40;
// Never expose hidden components, control characters or bidi overrides as selectable names.
const HIDDEN = /(?:^|\/)\.|[\u0080-\u009f\u202a-\u202e\u2066-\u2069]/;

export function isIncomingPath(path: string): boolean {
    return isSafeVaultPath(path) && !HIDDEN.test(path);
}

declare const cursorBrand: unique symbol;
export interface IncomingCursor { readonly [cursorBrand]: true }
export interface IncomingPage {
    rows: { path: string; size: number }[];
    next: IncomingCursor | null;
}

/** Re-read at most one partially consumed wire page. Never retain its deltas. */
interface Position {
    cursor: Uint8Array | null;
    before: number;
    offset: number;
}

/** Read-only server catalogue for one approved snapshot. Independent of the
 * pull checkpoint, local sync base and Obsidian's index of real files. */
export class IncomingCatalog {
    private readonly positions = new WeakMap<IncomingCursor, Position & { query: string }>();
    private verifiedRows: FileDelta[] = [];

    constructor(
        private readonly api: Pick<ObsetyncApi, "withBoundedDiffPage">,
        private readonly vaultId: string,
        private readonly root: string,
        private readonly count: number,
        private readonly excluded: (path: string) => boolean,
    ) {
        assertRootTreeEntryCount(count, "Incoming snapshot");
        if (!HASH.test(root) || root === ZERO_ROOT) throw new Error("Missing approved server version");
    }

    async page(query: string, cursor: IncomingCursor | null, signal: AbortSignal): Promise<IncomingPage> {
        throwIfWorkAborted(signal);
        if (query.length > 4096) throw new Error("Search text is too long");
        const needle = pathAliasKey(query.trim());
        const start = cursor === null ? undefined : this.positions.get(cursor);
        if (cursor !== null && start?.query !== needle) throw new Error("Restart the search for this version");
        this.verifiedRows = [];
        const rows: IncomingPage["rows"] = [], candidates: FileDelta[] = [];
        // A narrow search already walks the whole snapshot. Try the optional
        // filter only after admitting the wire page, never at its expense.
        const proof: { lease?: ResourceReservation; index?: PathConflicts } = {};
        const begin = !start && needle ? async () => {
            try { proof.lease = await reserveTransientWorkset(PathConflicts.bytes, { wait: false, signal }); }
            catch { throwIfWorkAborted(signal); return; }
            proof.index = new PathConflicts();
        } : undefined;
        let more: Position | null;
        try {
            more = await this.scan(start, signal, delta => {
                const key = needle && pathAliasKey(delta.path);
                if (proof.index && !proof.index.observe(key)) proof.index = undefined;
                if (HIDDEN.test(delta.path) || this.excluded(delta.path) || (needle && !key.includes(needle))) return true;
                if (rows.length === PAGE_ROWS) return false;
                rows.push({ path: delta.path, size: delta.size! });
                if (proof.index) candidates.push({ ...delta });
                return true;
            }, begin);
            throwIfWorkAborted(signal);
            const index = proof.index;
            if (!more && index) this.verifiedRows = candidates.filter(row => !index.possible(pathAliasKey(row.path)));
        } finally { proof.lease?.release(); }
        if (!more) return { rows, next: null };
        const next = Object.freeze({}) as IncomingCursor;
        this.positions.set(next, { ...more, query: needle });
        return { rows, next };
    }

    /** The caller supplies only a name. Reuse an exact, unambiguous row from
     * a complete search or verify the entire snapshot, including hidden rows. */
    async resolve(path: string, signal: AbortSignal): Promise<FileDelta | null> {
        throwIfWorkAborted(signal);
        if (!isIncomingPath(path) || this.excluded(path)) return null;
        const verified = this.verifiedRows.find(row => row.path === path);
        if (verified) return { ...verified };
        const key = pathAliasKey(path);
        let found: FileDelta | null = null;
        const conflict = await this.scan(undefined, signal, delta => {
            if (delta.path === path && !found) {
                found = { ...delta };
                return true;
            }
            const other = pathAliasKey(delta.path);
            return other !== key && !other.startsWith(key + "/") && !key.startsWith(other + "/");
        });
        throwIfWorkAborted(signal);
        return conflict || this.excluded(path) ? null : found;
    }

    /** The codec verifies wire bounds, strict UTF-8 path order and cursor
     * continuity. Also enforce the approved count and a full, additions-only diff. */
    private async scan(
        start: Position | undefined, signal: AbortSignal, visit: (delta: FileDelta) => boolean,
        begin?: () => Promise<void>,
    ): Promise<Position | null> {
        if (!this.count) return null;
        let { cursor, before, offset } = start ?? { cursor: null, before: 0, offset: 0 };
        let slice = performance.now();
        do {
            throwIfWorkAborted(signal);
            let stopped: Position | null = null;
            const available = await this.api.withBoundedDiffPage(
                this.vaultId, ZERO_ROOT, this.root, cursor, signal, async page => {
                    const end = before + page.deltas.length;
                    if (page.fromRoot !== ZERO_ROOT || page.toRoot !== this.root || offset >= page.deltas.length ||
                        (page.nextCursor ? end >= this.count : end !== this.count))
                        throw new Error("Incoming snapshot changed or is incomplete");
                    if (!before && begin) await begin();
                    for (let i = offset; i < page.deltas.length; i++) {
                        if (i % 64 === 0 && performance.now() - slice >= 4) {
                            await yieldWork({ lane: "urgent-file", signal });
                            slice = performance.now();
                        }
                        throwIfWorkAborted(signal);
                        const delta = page.deltas[i];
                        if (delta.action !== "added" || delta.old_path !== undefined || !isSafeVaultPath(delta.path) ||
                            !delta.hash || !HASH.test(delta.hash) || !Number.isSafeInteger(delta.size) || delta.size! < 0 ||
                            !Number.isSafeInteger(delta.mtime_ms) || delta.mtime_ms! < 0)
                            throw new Error("Invalid incoming snapshot entry");
                        if (!visit(delta)) {
                            stopped = { cursor, before, offset: i };
                            return;
                        }
                    }
                    before = end;
                    cursor = page.nextCursor;
                    offset = 0;
                });
            throwIfWorkAborted(signal);
            if (!available) throw new Error("Server snapshot unavailable");
            if (stopped) return stopped;
        } while (cursor);
        return null;
    }
}
