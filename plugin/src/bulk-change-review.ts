import type { DirtyPathCapture } from "./dirty-set";
import type { MetadataScanPlan, MetadataStat } from "./scan-planner";

export type BulkReviewAction = "created" | "modified" | "deleted";
export interface BulkReviewComponent {
    readonly path: string;
    readonly action: BulkReviewAction;
    readonly mtime?: number;
    readonly size?: number;
}
export interface FullScanReview {
    /** Candidates, before content hashing. A metadata-only candidate may disappear. */
    readonly components: readonly BulkReviewComponent[];
    readonly created: number;
    readonly modified: number;
    readonly deleted: number;
}
interface Row { readonly component: BulkReviewComponent; readonly baseHash: string | null }
export interface BulkReviewSnapshot { readonly review: FullScanReview; readonly rows: ReadonlyMap<string, Row> }

/** Compact path metadata only: no file contents and no second display array. */
export function captureBulkReview(plan: MetadataScanPlan, stats: ReadonlyMap<string, MetadataStat>,
    dirty: DirtyPathCapture, getBase: (path: string) => { hash: string } | null,
    excluded: (path: string) => boolean): BulkReviewSnapshot {
    const rows = new Map<string, Row>();
    const add = (path: string, stat: MetadataStat | undefined) => {
        if (excluded(path)) return;
        const base = getBase(path);
        const component: BulkReviewComponent = Object.freeze(stat
            ? { path, action: base ? "modified" : "created", mtime: stat.mtime, size: stat.size }
            : { path, action: "deleted" });
        rows.set(path, { component, baseHash: base?.hash ?? null });
    };
    for (const { path, stat } of plan.toHash) add(path, stat);
    for (const path of plan.deleted) add(path, undefined);
    for (const hint of dirty.iterate()) add(hint.path, stats.get(hint.path));
    // Keep deletion candidates on the first pages without a second list or a full sort.
    const components: BulkReviewComponent[] = new Array(rows.size);
    let created = 0, modified = 0, deleted = 0;
    for (const { component } of rows.values()) {
        if (component.action === "deleted") components[deleted++] = component;
        else {
            components[rows.size - 1 - created - modified] = component;
            if (component.action === "created") created++;
            else modified++;
        }
    }
    return { rows, review: Object.freeze({ components: Object.freeze(components), created, modified, deleted }) };
}

/** Recheck against the displayed owner without cloning a second row array. */
export function bulkReviewMatches(snapshot: BulkReviewSnapshot, plan: MetadataScanPlan,
    stats: ReadonlyMap<string, MetadataStat>, dirty: DirtyPathCapture,
    getBase: (path: string) => { hash: string } | null, excluded: (path: string) => boolean): boolean {
    const seen = new Set<string>();
    const matches = (path: string, stat: MetadataStat | undefined): boolean => {
        if (excluded(path)) return true;
        const row = snapshot.rows.get(path), base = getBase(path);
        const action = stat ? (base ? "modified" : "created") : "deleted";
        if (!row || row.baseHash !== (base?.hash ?? null) || row.component.action !== action ||
            row.component.mtime !== stat?.mtime || row.component.size !== stat?.size) return false;
        seen.add(path);
        return true;
    };
    for (const { path, stat } of plan.toHash) if (!matches(path, stat)) return false;
    for (const path of plan.deleted) if (!matches(path, undefined)) return false;
    for (const hint of dirty.iterate()) if (!matches(hint.path, stats.get(hint.path))) return false;
    return seen.size === snapshot.rows.size;
}

/** Authorizes only the displayed path/action/metadata; no content snapshot. */
export function bulkReviewCovers(snapshot: BulkReviewSnapshot,
    changes: readonly { path: string; action: string; mtime?: number; size?: number }[]): boolean {
    return changes.every(change => {
        const expected = snapshot.rows.get(change.path)?.component;
        return !!expected && expected.action === change.action &&
            (expected.action === "deleted" || (expected.mtime === change.mtime && expected.size === change.size));
    });
}
