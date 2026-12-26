import { ObsetyncApi, FileDelta, type DiffPage, type FileManifest } from "./api";
import { isSafeVaultPath, pathAliasKey } from "./delta-validation";
import { FirstNotePreviewScan, scheduleFirstNotePreview, type FirstNotePreviewHook } from "./first-note-preview";
import { PlatformIO } from "./platform";
import { ObsetyncSyncBase, type DiffPageCheckpoint } from "./sync-base";
import { hashFileStreaming, readAdmittedHashSource, type WasmModule, type WasmTree } from "./push";
import type { PullWriteExpectation } from "./pull-echo";
import { conflictCopyPath } from "./conflict-path";
import type { PerfOperation } from "./perf-trace";
import type { LiveActivityRun } from "./live-activity";
import { BulkObjectKind } from "./bulk-codec";
import { getHashTuning, type HashTuning } from "./hash-runtime";
import { estimateHashSourceWorkset } from "./hash-source-budget";
import { ROOT_TREE_REPAIR_LIMITS, RootTreeRepairError, assertRootTreeEntryCount, estimatePagedRootTreeRepairWorkset, treeInputRowBytes } from "./root-tree-repair";
import { adaptiveBatches } from "./adaptive-batches";
import { IOS_NORMAL_FILES, IOS_TINY_FILES, IosVerificationProbe, type IosPullPacer } from "./ios-pull-pacer";
import { diffCursorFromHex, diffCursorToHex, HARD_MAX_PATH_BYTES } from "./diff-page-codec";
import { reserveTransientScope, reserveTransientWorkset, transientMemorySnapshot,
    type TransientReservationBudget, type TransientWorkScope } from "./transient-memory";
import { throwIfWorkAborted, yieldWork } from "./work-scheduler";
import {
    abortTreeCandidateAfterReachabilityRetirement,
    beginTreeCandidate,
    drainTreeReachabilityRetirement,
} from "./tree-candidate-job";
import {
    abortTreeCandidateAfterMutationRetirement,
    applyTreeCandidateMutation,
    drainTreeCandidateMutationRetirement,
    hasPendingTreeCandidateMutationRetirement,
} from "./tree-candidate-mutation-job";
import { admitCandidateMutationOutput } from "./candidate-mutation-output-admission";
import { admitCandidateOpenRoot } from "./candidate-open-root-admission";
import type { RootTreeResidentAdmission } from "./root-tree-resident-admission";
import { settleTreeCandidateOutputWithAdmission } from "./tree-output-settlement";

const CHUNK_THRESHOLD = 1_048_576; // 1MB
const MAX_CONTENT_CHUNK = 4 * 1_048_576;
const DESKTOP_BULK_DOWNLOAD_BYTES = 8 * 1_048_576;
const MOBILE_BULK_DOWNLOAD_BYTES = 2 * 1_048_576;
const BULK_DOWNLOAD_FILES = 256;
const IOS_ECHO_PROGRESS_MS = 250;
// Even 128 of these fit the conservative profile's 1 MiB payload limit.
export const IOS_TINY_BYTES = 1_048_576 / IOS_TINY_FILES;

function tinyAddition(delta: FileDelta): boolean {
    return delta.action === "added" && !!delta.hash && delta.size !== undefined &&
        Number.isSafeInteger(delta.size) && delta.size >= 0 && delta.size <= IOS_TINY_BYTES;
}

function downloadBatchLimits(desktop: boolean, bulk = true) {
    const tuning = getHashTuning();
    return {
        maxFiles: bulk ? Math.min(BULK_DOWNLOAD_FILES, tuning.maxBatchFiles) : 1,
        maxBytes: Math.min(desktop ? DESKTOP_BULK_DOWNLOAD_BYTES : MOBILE_BULK_DOWNLOAD_BYTES, tuning.maxBatchBytes),
        maxSingleBytes: CHUNK_THRESHOLD - 1,
    };
}
const TRANSFER_DIR = ".obsidian/plugins/obsetync/transfers";
const STAGING_CHECKPOINT_MAX_BYTES = 16 * 1024;

/** Local preference only; the diff cursor and server snapshot stay unchanged. */
export type DownloadPriority = "server" | "newest";

/** Reorder only a page with no destructive operations or overlapping paths.
 * Case/Unicode aliases and ancestor paths are conservatively dependent. */
function independentUpsertPage(deltas: readonly FileDelta[]): boolean {
    const paths = new Set<string>();
    for (const delta of deltas) {
        if (delta.action !== "added" && delta.action !== "modified") return false;
        const path = pathAliasKey(delta.path);
        if (paths.has(path)) return false;
        paths.add(path);
    }
    for (const path of paths) {
        for (let slash = path.indexOf("/"); slash !== -1; slash = path.indexOf("/", slash + 1)) {
            if (paths.has(path.slice(0, slash))) return false;
        }
    }
    return true;
}

function newestFirst(batch: Array<{ delta: FileDelta }>): void {
    const time = (delta: FileDelta) => typeof delta.mtime_ms === "number" &&
        Number.isFinite(delta.mtime_ms) && delta.mtime_ms >= 0 ? delta.mtime_ms : -1;
    // ES stable sort preserves server-derived order for equal/unknown times.
    batch.sort((a, b) => time(b.delta) - time(a.delta));
}
const STAGING_QUOTA_BYTES = 4 * 1024 * 1024 * 1024;
const STAGING_QUOTA_FILES = 128;
const STAGING_QUOTA_WAITERS = 16;

export const LARGE_TRANSFER_STAGING_LIMITS = {
    bytes: STAGING_QUOTA_BYTES,
    files: STAGING_QUOTA_FILES,
    checkpointBytes: STAGING_CHECKPOINT_MAX_BYTES,
} as const;

export class LargeTransferStagingQuotaError extends Error {
    readonly code = "LARGE_TRANSFER_STAGING_QUOTA";
    constructor(message: string) {
        super(message);
        this.name = "LargeTransferStagingQuotaError";
    }
}

export async function allSettledBounded<T, R>(
    items: readonly T[],
    concurrency: number,
    mapper: (item: T, index: number) => Promise<R>,
): Promise<Array<PromiseSettledResult<R>>> {
    if (!Number.isInteger(concurrency) || concurrency <= 0) {
        throw new RangeError("bounded apply concurrency must be positive");
    }
    const results = new Array<PromiseSettledResult<R>>(items.length);
    let next = 0;
    const worker = async () => {
        for (;;) {
            const index = next++;
            if (index >= items.length) return;
            try {
                results[index] = { status: "fulfilled", value: await mapper(items[index], index) };
            } catch (reason) {
                results[index] = { status: "rejected", reason };
            }
        }
    };
    await Promise.all(
        Array.from({ length: Math.min(concurrency, items.length) }, () => worker()),
    );
    return results;
}

/** Sentinel device-root that tells the server "I'm fresh, give me every
 *  file as an addition." Matches the all-zero branch in `post_diff`. */
const ZERO_ROOT = "0".repeat(64);

/** Count only this bounded delta set, never scan the existing base. */
function checkBaseGrowth(syncBase: ObsetyncSyncBase, first: readonly FileDelta[], second: readonly FileDelta[] = []): void {
    const length = first.length + second.length;
    if (!length) return;
    if (typeof syncBase.entryCount !== "function") throw new Error("Cannot verify local base capacity");
    const count = syncBase.entryCount(), limit = ROOT_TREE_REPAIR_LIMITS.entries;
    if (!Number.isSafeInteger(count) || count < 0) throw new Error("Cannot verify local base capacity");
    if (count + length <= limit) return;
    const added = new Set<string>();
    for (const group of [first, second]) for (const delta of group) {
        if (!syncBase.getEntry(delta.path)) added.add(delta.path);
        if (count + added.size > limit)
            throw new RootTreeRepairError("LIMIT", `Local base would exceed ${limit} files while applying this snapshot.`);
    }
}

/** Measure a fresh snapshot before writing any file. The paged codec rejects
 * control characters, so JSON escaping at most doubles the UTF-8 path. The
 * other fields and separator take <160 bytes even at MAX_SAFE_INTEGER. */
function firstSnapshotInput(count: number, v2: boolean) {
    const capacity = transientMemorySnapshot().capacityBytes;
    const fits = (size: number) => size <= ROOT_TREE_REPAIR_LIMITS.pagedSerializedBytes &&
        estimatePagedRootTreeRepairWorkset(size, count, v2) <= capacity;
    let measured = 0, bytes = 2;
    return {
        fitsRemaining: () => fits(bytes + (count - measured) * (2 * HARD_MAX_PATH_BYTES + 160)),
        async measure(rows: readonly FileDelta[], perf?: PerfOperation) {
            for (const { path, hash, size, mtime_ms } of rows) {
                if (hash === undefined || size === undefined || mtime_ms === undefined || ++measured > count)
                    throw new Error("Cannot verify the first snapshot entries");
                bytes += treeInputRowBytes({ path, hash, size, mtime_ms }) + (measured > 1 ? 1 : 0);
                if (measured % ROOT_TREE_REPAIR_LIMITS.yieldEvery === 0) await yieldWork({ perf });
            }
            if (!fits(bytes)) throw new RootTreeRepairError("LIMIT", "First snapshot exceeds the local index input budget");
            return measured;
        },
    };
}

export interface PullResult {
    /** Server's current root hash after this pull (from getRoot). */
    newRootHash: string | null;
    newRootBytes: Uint8Array | null;
    applied: number;
    /** True when the rebased local tree reproduces `newRootHash` exactly,
     *  false when it doesn't, null when no comparison was possible (no tree,
     *  tree not yet bootstrapped, or no server root). The caller must only
     *  advance its treeBaseRoot on `true` — never past content it hasn't
     *  verifiably applied (that's how the 2026-07-13 revert started). */
    treeParity: boolean | null;
    /** True when every applied upsert delta carried the server-side
     *  mtime_ms (server ≥ 1.4.0). Without it exact parity is unreachable
     *  because leaf hashes cover mtime. */
    deltasHadMtime: boolean;
    /** Server deltas deliberately or involuntarily deferred: fetch failures
     *  plus paths with an unsynced local edit. They stay out of BOTH disk and
     *  the tree rebase, so treeBaseRoot remains the older honest merge base. */
    deferredCount: number;
    /** Subset of deferredCount caused by unsynced local edits. */
    localDeferredCount: number;
    /** Subset of deferredCount whose local state could not be verified safely. */
    unverifiedCount: number;
    /** Remote upserts intentionally omitted by local policy (currently ignore
     *  rules). They are not local deletions and therefore also prevent base
     *  adoption/cursor completion until a preservation model exists. */
    remoteOmissionCount: number;
    /** Number of files this pull actually fetched from the server. Zero
     *  means every applied delta verified against local disk — the content is
     *  provably identical to the server, so a tree-hash mismatch is metadata
     *  (mtime) only, not a real divergence, and is safe to adopt rather than
     *  pause. */
    downloaded: number;
    /** A completed paged-diff checkpoint can survive a renderer restart while
     *  the volatile/cached tree still represents an earlier page. No deltas
     *  remain to replay into that tree, so the engine must rebuild it from the
     *  recovered sync-base before evaluating parity or adopting the root. */
    requiresTreeRebuild?: boolean;
}

/** Pull already changed disk and/or sync-base, but its matching in-memory
 * tree transaction failed. The caller must preserve the previous merge base
 * and reconstruct the volatile tree before doing any more ordinary work. */
export class PullTreeRebaseError extends Error {
    readonly code = "PULL_TREE_REBASE_FAILED";

    constructor(readonly rebaseCause: unknown) {
        super("pull tree rebase failed; volatile tree repair required");
        this.name = "PullTreeRebaseError";
    }
}

/** Set-like live guard. A real Set is accepted, while the sync engine can
 *  provide a dynamic view that also sees editor events arriving mid-pull. */
export interface PullPathGuard {
    /** Present only on the mobile owner of a pinned initial snapshot. */
    incoming?: {
        begin(root: string, count: number): void;
        pending?(): boolean;
        take(root: string): { delta: FileDelta; current(): boolean; finish(saved: boolean): void } | undefined;
    };
    has(path: string): boolean;
    editing?(): boolean;
    /** Reuse a changed head observed by a read-only poll exactly once. */
    takeFirstPage?(): DiffPage | undefined;
    /** Live outstanding write callbacks. Undefined outside an eligible iOS first pull. */
    iosPullEchoes?(): ReadonlySet<Promise<void>> | undefined;
    iosEchoArrived?(path: string): boolean;
    iosPacer?: IosPullPacer;
    iosCanPairVerification?(): boolean;
    /** Hold a matched create/modify hint only across the final disk check. */
    claimEchoCreate?(path: string, hash: string): ((published: boolean) => Promise<void>) | undefined;
    /** Present only while no common tree root has been established. */
    firstSyncCandidate?(delta: FileDelta): void;
    /** Optional lifecycle-owned, read-only view of a verified first-snapshot note. */
    preview?: FirstNotePreviewHook;
}

export type PullLocalDivergence = (path: string, hash: string,
    stat: { mtime: number; size: number }) => Promise<void>;

interface PullLargeTransferScope {
    /** Vault and remote diff generation which selected this file. */
    vaultId: string;
    rootScope: string;
    /** A user-selected file must never replace a newly discovered local file. */
    createOnly?: boolean;
}

/** Engine-owned asynchronous mutation boundary. Direct structural callers
 * may omit it and retain the synchronous V1 compatibility path. Production
 * supplies a resident ledger, exact wrapper/scope checks, cancellable host
 * turns for new work, and uncancellable turns for mandatory retirement. */
export interface PullTreeMutationContext {
    readonly signal?: AbortSignal;
    readonly residentAdmission: RootTreeResidentAdmission;
    cooperate(): Promise<void>;
    cooperateRetirement(): Promise<void>;
    assertCurrent(): void;
}

function assertPullTreeMutationCurrent(mutation?: PullTreeMutationContext): void {
    if (!mutation) return;
    throwIfWorkAborted(mutation.signal);
    mutation.assertCurrent();
    // A scope callback can synchronously stop its own operation.
    throwIfWorkAborted(mutation.signal);
}

/**
 * Pull path: fetch server-computed deltas, apply to the local vault, and
 * REBASE the in-memory Merkle tree with the same deltas. The tree must
 * advance in lockstep with disk + sync-base: a tree left behind on pull is
 * exactly the stale tree that, pushed later with a freshly-observed parent,
 * fast-forwards the server back in time (incident 2026-07-13).
 */
type PullArguments = Parameters<typeof pullWithActivity> extends [unknown, ...infer Args] ? Args : never;

export async function pull(...args: PullArguments): Promise<PullResult> {
    const activity = args[0].beginLiveActivity?.(args[3], "pull");
    try { return await pullWithActivity(activity, ...args); }
    catch (error) { activity?.cancel(); throw error; }
    finally { activity?.finish(); }
}

async function pullWithActivity(
    activity: LiveActivityRun | undefined,
    api: ObsetyncApi,
    io: PlatformIO,
    syncBase: ObsetyncSyncBase,
    vaultId: string,
    localRootHash: string | null,
    wasm: WasmModule | null,
    tree: WasmTree | null,
    onProgress?: (msg: string) => void,
    /** Called immediately before each disk mutation, after ignored and
     *  locally-edited paths have been removed. Upserts carry their expected
     *  content hash so delayed vault-event echoes can be authenticated. */
    onWritesKnown?: (writes: PullWriteExpectation[]) => void,
    /** Paths with UNSYNCED local edits (pending queue / journal). Their disk
     *  state is newer than anything the server can send — applying the
     *  server's version would overwrite bytes that exist nowhere else (the
     *  startup order is pull → journal recovery, so a journaled edit from
     *  last session would be clobbered before recovery ever reads it).
     *  These paths are skipped on disk AND in the tree. Keeping the previous
     *  treeBaseRoot forces a real server-side three-way merge. */
    skipPaths?: PullPathGuard,
    /** Slice 2 ignore predicate. Ignored UPSERTS are omitted locally and keep
     *  the previous verified merge base; they are never misrepresented as
     *  deletions by adopting a root the local tree cannot reproduce. Ignored
     *  DELETES untrack the path (sync-base + tree) WITHOUT deleting disk. */
    isIgnored?: (path: string) => boolean,
    perf?: PerfOperation,
    beforeHeavyBatch?: () => Promise<void>,
    treeMutation?: PullTreeMutationContext,
    /** Yield/check cancellation between writes without draining the whole
     * echo journal. The bounded batch still drains before its checkpoint. */
    afterApplyWindow?: () => Promise<void>,
    onLocalDivergence?: PullLocalDivergence,
    downloadPriority: DownloadPriority = "server",
): Promise<PullResult> {
    if (treeMutation) {
        if (!tree) throw new TypeError("pull tree mutation context requires a tree owner");
        // Direct engine calls and future callers share the same boundary:
        // retained native owners are retired before even a capability probe.
        // Cleanup keeps its originally captured uncancellable cooperation;
        // only new work observes the current operation signal/scope.
        await drainTreeCandidateMutationRetirement(tree);
        await drainTreeReachabilityRetirement(tree);
        assertPullTreeMutationCurrent(treeMutation);
    }
    // New servers stream a fixed snapshot through bounded binary pages. Keep
    // the legacy JSON path below intact for compatibility with 1.10.x and for
    // narrowly-scoped tests/mocks that intentionally expose only getDiff().
    const paged = await pullPagedIfSupported(
        api,
        io,
        syncBase,
        vaultId,
        localRootHash,
        wasm,
        tree,
        onProgress,
        onWritesKnown,
        skipPaths,
        isIgnored,
        perf,
        beforeHeavyBatch,
        treeMutation,
        afterApplyWindow,
        onLocalDivergence,
        downloadPriority,
        activity,
    );
    assertPullTreeMutationCurrent(treeMutation);
    if (paged !== undefined) return paged;

    // Legacy diffs have no pinned head. Bound both the preflight and the
    // observed result. A failed read cannot serve as a successful empty poll.
    const readLegacyHead = async (allowEmpty = false) => {
        const newRootBytes = await api.getRoot(vaultId, perf);
        if (!newRootBytes) {
            if (!allowEmpty) throw new Error("Cannot verify the snapshot root");
            return { newRootHash: null, newRootBytes: null, count: undefined };
        }
        let count: number | undefined;
        if (wasm?.wasm_root_count_from_bytes) {
            if (!localRootHash && syncBase.setVerifiedBaseRequired(true)) await syncBase.checkpoint();
            count = wasm.wasm_root_count_from_bytes(newRootBytes);
            assertRootTreeEntryCount(count, "Server snapshot");
        }
        const newRootHash = wasm?.wasm_root_hash_from_bytes(newRootBytes) ?? null;
        if (wasm && !newRootHash) throw new Error("Cannot verify the snapshot root");
        return { newRootHash, newRootBytes, count };
    };

    // --- First-time client: bulk-seed from the server ------------------
    //
    // The server's `post_diff` treats an all-zeros device_root as "empty
    // tree" and returns every file as an addition. We apply those, pull
    // down the current root bytes, derive the hash via WASM, and save it
    // as our local root. Subsequent syncs hit the normal incremental path.
    if (!localRootHash) {
        onProgress?.("first sync: downloading all files from server...");
        const endCheck = perf?.phase("check");
        let deltas: FileDelta[] | null;
        try {
            deltas = await api.getDiff(vaultId, ZERO_ROOT, perf);
        } finally {
            endCheck?.();
        }
        setDeltaWorkload(perf, deltas ?? []);
        if (!deltas || deltas.length === 0) {
            perf?.setWorkload({ filesNeeded: 0, bytesNeeded: 0 });
            // An existing server can legitimately have a committed empty
            // root. Fetch and reproduce it instead of treating [] as "no
            // server": otherwise the first later local edit would push with
            // an empty parent and be rejected because a current root exists.
            const endTree = perf?.phase("tree_update");
            const deltasHadMtime = await rebaseTree(tree, syncBase, [], treeMutation);
            assertPullTreeMutationCurrent(treeMutation);
            endTree?.();
            const { newRootHash, newRootBytes, count } = await readLegacyHead(true);
            if (count !== undefined && count !== 0) throw new Error("First snapshot file count mismatch");
            syncBase.setLastSyncTimestamp(Date.now());
            const endCheckpoint = perf?.phase("checkpoint");
            try {
                await syncBase.save();
            } finally {
                endCheckpoint?.();
            }
            onProgress?.("first sync: applied 0 files");
            return {
                newRootHash,
                newRootBytes,
                applied: 0,
                treeParity: parity(tree, newRootHash),
                deltasHadMtime,
                deferredCount: 0,
                localDeferredCount: 0,
                unverifiedCount: 0,
                remoteOmissionCount: 0,
                downloaded: 0,
            };
        }
        // The diff already proved that this is not a genuinely empty remote.
        // Publish that fact before any file work so a renderer kill cannot
        // turn an incomplete bootstrap into an empty-parent first push.
        if (syncBase.setVerifiedBaseRequired(true)) await syncBase.checkpoint();
        assertRootTreeEntryCount(deltas.length, "Server snapshot");
        // The legacy response is already materialized and has no path-byte cap.
        if (wasm?.wasm_root_count_from_bytes) {
            const { count } = await readLegacyHead();
            if (count !== deltas.length) throw new Error("First snapshot file count mismatch");
            await firstSnapshotInput(deltas.length, true).measure(deltas, perf);
        }
        const { kept, ignoredDeletes, ignoredUpserts } = splitIgnored(deltas, isIgnored);
        for (const d of ignoredDeletes) syncBase.removeEntry(d.path);
        if (ignoredUpserts > 0 || ignoredDeletes.length > 0) {
            console.log(
                `[obsetync] pull: skipped ${ignoredUpserts} ignored addition(s), ` +
                `untracked ${ignoredDeletes.length} ignored deletion(s)`,
            );
        }
        const endApply = perf?.phase("apply");
        let applyResult: Awaited<ReturnType<typeof applyDeltas>>;
        try {
            applyResult = await applyDeltas(
                api,
                io,
                syncBase,
                wasm,
                kept,
                onProgress,
                skipPaths,
                onWritesKnown,
                perf,
                beforeHeavyBatch,
                { vaultId, rootScope: ZERO_ROOT },
                afterApplyWindow,
                onLocalDivergence,
                false,
                undefined,
                activity,
                true,
            );
        } finally {
            endApply?.();
        }
        const { deferred, downloaded, localDeferredCount, unverifiedCount, bytesDownloaded } = applyResult;
        perf?.setWorkload({
            filesNeeded: downloaded,
            bytesNeeded: bytesDownloaded,
        });

        // Rebase: sync-base was just seeded with the full server state, so a
        // fresh bootstrap from it materializes the server's tree locally.
        // Deferred files never got a sync-base entry, so the bootstrap already
        // excludes them; filter the delta list too for the incremental branch.
        const appliedDeltas = excludeDeltas(kept, deferred).concat(ignoredDeletes);
        const endTree = perf?.phase("tree_update");
        const deltasHadMtime = await rebaseTree(tree, syncBase, appliedDeltas, treeMutation);
        assertPullTreeMutationCurrent(treeMutation);
        endTree?.();
        if (applyResult.capacityError) throw applyResult.capacityError;

        // Establish newRootHash + raw root bytes from the server's current
        // root. Caller persists the bytes to cached-root.bin so restart
        // doesn't force another full re-seed.
        const { newRootHash, newRootBytes } = await readLegacyHead();

        if (!deferred.length && !ignoredUpserts && newRootBytes) syncBase.setLastSyncTimestamp(Date.now());
        const endCheckpoint = perf?.phase("checkpoint");
        try {
            await syncBase.save();
        } finally {
            endCheckpoint?.();
        }
        onProgress?.(`first sync: applied ${kept.length - deferred.length} files`);
        return {
            newRootHash,
            newRootBytes,
            applied: kept.length - deferred.length,
            treeParity: parity(tree, newRootHash),
            deltasHadMtime,
            deferredCount: deferred.length,
            localDeferredCount,
            unverifiedCount,
            remoteOmissionCount: ignoredUpserts,
            downloaded,
        };
    }

    onProgress?.("checking for remote changes...");
    const endCheck = perf?.phase("check");
    let deltas: FileDelta[] | null;
    try {
        deltas = await api.getDiff(vaultId, localRootHash, perf);
    } finally {
        endCheck?.();
    }
    setDeltaWorkload(perf, deltas ?? []);

    if (!deltas || deltas.length === 0) {
        perf?.setWorkload({ filesNeeded: 0, bytesNeeded: 0 });
        // Empty delta list can mean one of two things:
        //
        //   (a) Same root on both sides — the encrypted semantic status is
        //       304 and the API wrapper returns null.
        //   (b) Different roots but identical content (only mtime/size
        //       differ between server and client trees). Server computed
        //       deltas and got [].
        //
        // We still refresh the server root for observability, but the
        // CALLER must not advance its treeBaseRoot past a root whose
        // content it hasn't verifiably applied — signalled via treeParity.
        // (An earlier version advanced unconditionally here; combined with
        // the tree-less pull path it let sync state outrun reality.)
        const { newRootHash, newRootBytes } = await readLegacyHead();
        syncBase.setLastSyncTimestamp(Date.now());
        const endCheckpoint = perf?.phase("checkpoint");
        try {
            await syncBase.checkpoint();
        } finally {
            endCheckpoint?.();
        }

        onProgress?.("checking server version");
        return {
            newRootHash,
            newRootBytes,
            applied: 0,
            treeParity: parity(tree, newRootHash),
            deltasHadMtime: false,
            deferredCount: 0,
            localDeferredCount: 0,
            unverifiedCount: 0,
            remoteOmissionCount: 0,
            downloaded: 0,
        };
    }

    if (wasm?.wasm_root_count_from_bytes) await readLegacyHead();
    onProgress?.(`${deltas.length} changes to apply`);
    const { kept, ignoredDeletes, ignoredUpserts } = splitIgnored(deltas, isIgnored);
    // Untrack ignored paths the server dropped (a purge) WITHOUT touching disk.
    for (const d of ignoredDeletes) syncBase.removeEntry(d.path);
    if (ignoredUpserts > 0 || ignoredDeletes.length > 0) {
        console.log(
            `[obsetync] pull: skipped ${ignoredUpserts} ignored upsert(s), ` +
            `untracked ${ignoredDeletes.length} ignored deletion(s)`,
        );
    }
    const endApply = perf?.phase("apply");
    let applyResult: Awaited<ReturnType<typeof applyDeltas>>;
    try {
        applyResult = await applyDeltas(
            api,
            io,
            syncBase,
            wasm,
            kept,
            onProgress,
            skipPaths,
            onWritesKnown,
            perf,
            beforeHeavyBatch,
            { vaultId, rootScope: localRootHash.toLowerCase() },
            afterApplyWindow,
            onLocalDivergence,
            false,
            undefined,
            activity,
            true,
        );
    } finally {
        endApply?.();
    }
    const { deferred, downloaded, localDeferredCount, unverifiedCount, bytesDownloaded } = applyResult;
    perf?.setWorkload({
        filesNeeded: downloaded,
        bytesNeeded: bytesDownloaded,
    });

    // Rebase the Merkle tree with the exact deltas just applied to disk +
    // sync-base. THE key invariant of the pull path: tree, sync-base, and
    // disk advance together or not at all — so DEFERRED (unfetched) files are
    // excluded here, or the tree would claim content that never hit disk.
    // Ignored deletions ARE included: they drop the leaf so the tree converges
    // with a server that purged them.
    const appliedDeltas = excludeDeltas(kept, deferred).concat(ignoredDeletes);
    const endTree = perf?.phase("tree_update");
    const deltasHadMtime = await rebaseTree(tree, syncBase, appliedDeltas, treeMutation);
    assertPullTreeMutationCurrent(treeMutation);
    endTree?.();
    if (applyResult.capacityError) throw applyResult.capacityError;

    // Extract the new root hash from the server's current root bytes so
    // subsequent incremental syncs know what to diff against.
    const { newRootHash, newRootBytes } = await readLegacyHead();

    if (!deferred.length && !ignoredUpserts && newRootBytes) syncBase.setLastSyncTimestamp(Date.now());
    const endCheckpoint = perf?.phase("checkpoint");
    try {
        await syncBase.save();
    } finally {
        endCheckpoint?.();
    }

    return {
        newRootHash,
        newRootBytes,
        applied: kept.length - deferred.length,
        treeParity: parity(tree, newRootHash),
        deltasHadMtime,
        deferredCount: deferred.length,
        localDeferredCount,
        unverifiedCount,
        remoteOmissionCount: ignoredUpserts,
        downloaded,
    };
}

interface PagedDiffApi {
    supportsPagedDiff(perf?: PerfOperation): Promise<boolean>;
    getDiffPage(
        vaultId: string,
        fromRootHash: string,
        toRootHash: string | null,
        cursor: Uint8Array | null,
        perf?: PerfOperation,
    ): Promise<DiffPage | null | undefined>;
    getRootAt(vaultId: string, rootHash: string, perf?: PerfOperation): Promise<Uint8Array | null>;
}

/**
 * Apply a snapshot one bounded page at a time. Entry mutations and the next
 * cursor enter the same sync-base WAL append, in that order. A torn append can
 * therefore lose the cursor (causing a safe idempotent replay), but can never
 * preserve a cursor that skips uncommitted local state.
 */
async function pullPagedIfSupported(
    api: ObsetyncApi,
    io: PlatformIO,
    syncBase: ObsetyncSyncBase,
    vaultId: string,
    localRootHash: string | null,
    wasm: WasmModule | null,
    tree: WasmTree | null,
    onProgress?: (msg: string) => void,
    onWritesKnown?: (writes: PullWriteExpectation[]) => void,
    skipPaths?: PullPathGuard,
    isIgnored?: (path: string) => boolean,
    perf?: PerfOperation,
    beforeHeavyBatch?: () => Promise<void>,
    treeMutation?: PullTreeMutationContext,
    afterApplyWindow?: () => Promise<void>,
    onLocalDivergence?: PullLocalDivergence,
    downloadPriority: DownloadPriority = "server",
    activity?: LiveActivityRun,
): Promise<PullResult | undefined> {
    const candidate = api as unknown as Partial<PagedDiffApi>;
    if (
        typeof candidate.supportsPagedDiff !== "function" ||
        typeof candidate.getDiffPage !== "function" ||
        typeof candidate.getRootAt !== "function"
    ) {
        return undefined;
    }

    const endCapabilityCheck = perf?.phase("check");
    let supported: boolean;
    try {
        supported = await candidate.supportsPagedDiff.call(api, perf);
    } finally {
        endCapabilityCheck?.();
    }
    if (!supported) {
        if (syncBase.clearDiffPageCheckpoint()) await syncBase.checkpoint();
        return undefined;
    }

    const fromRoot = (localRootHash ?? ZERO_ROOT).toLowerCase();
    let checkpoint = syncBase.diffPageCheckpoint;
    if (checkpoint && (checkpoint.vaultId !== vaultId || checkpoint.fromRoot !== fromRoot)) {
        syncBase.clearDiffPageCheckpoint();
        await syncBase.checkpoint();
        checkpoint = null;
    }
    if (checkpoint) perf?.increment({ resumedPages: 1 });

    let toRoot: string | null = checkpoint?.toRoot ?? null;
    let cursor = checkpoint ? diffCursorFromHex(checkpoint.nextCursorHex) : null;
    let complete = checkpoint?.complete ?? false;
    let recordsSeen = checkpoint?.recordsSeen ?? 0;
    let filesApplied = checkpoint?.filesApplied ?? 0;
    let bytesTotal = checkpoint?.bytesTotal ?? 0;
    let downloaded = checkpoint?.downloaded ?? 0;
    let bytesDownloaded = checkpoint?.bytesDownloaded ?? 0;
    let deltasHadMtime = checkpoint?.deltasHadMtime ?? true;
    let deferredCount = 0;
    let localDeferredCount = 0;
    let unverifiedCount = 0;
    let remoteOmissionCount = 0;
    let durableCursorAllowed = true;
    let capacityError: RootTreeRepairError | undefined;
    // Any checkpoint recovered at entry may cover pages which this volatile
    // tree never observed in this renderer. Even when later pages are processed
    // now, only a base-derived replacement proves the full resumed prefix.
    const requiresTreeRebuild = checkpoint !== null;
    let snapshotCount: number | undefined;
    let serveIncoming: (() => Promise<void>) | undefined;

    if (localRootHash === null) {
        onProgress?.("first sync: downloading paged snapshot...");
    }

    while (!complete) {
        await beforeHeavyBatch?.();
        const endCheck = perf?.phase("check");
        let page: DiffPage | null | undefined;
        try {
            if (toRoot === null && !cursor) page = skipPaths?.takeFirstPage?.();
            if (page && page.fromRoot !== fromRoot) throw new Error("poll source changed before apply");
            page ??= await candidate.getDiffPage.call(api, vaultId, fromRoot, toRoot, cursor, perf);
        } finally {
            endCheck?.();
        }
        // A capability-aware server returns null only when the vault has no
        // current root. Let the legacy empty-vault path preserve its existing
        // return semantics; undefined also covers a rolled-back server.
        if (page === null || page === undefined) {
            if (syncBase.clearDiffPageCheckpoint()) await syncBase.checkpoint();
            if (snapshotCount !== undefined) throw new Error("Paged snapshot expired before completion");
            return undefined;
        }
        if (toRoot === null) toRoot = page.toRoot;
        if (page.toRoot !== toRoot) throw new Error("paged diff target changed mid-snapshot");
        if (localRootHash === null && syncBase.setVerifiedBaseRequired(true)) {
            // Persist the remote-state fence before applying the first page.
            // Its eventual verified adoption clears the fence atomically with
            // treeBaseRoot; interruption leaves publication fail-closed.
            await syncBase.checkpoint();
        }

        const unchangedPoll = localRootHash !== null && !checkpoint && toRoot === fromRoot &&
            !page.nextCursor && page.deltas.length === 0;
        if (!unchangedPoll && snapshotCount === undefined && wasm?.wasm_root_count_from_bytes) {
            // Verify the exact pinned target before file work, including a
            // resumed snapshot and incremental pulls from a nonzero base.
            const rootError = fromRoot === ZERO_ROOT ? "Cannot verify the first snapshot root" : "Cannot verify the snapshot root";
            if (!wasm.wasm_root_hash_from_bytes) throw new Error(rootError);
            const bytes = await candidate.getRootAt.call(api, vaultId, toRoot, perf);
            if (!bytes || wasm.wasm_root_hash_from_bytes(bytes) !== toRoot)
                throw new Error(rootError);
            snapshotCount = wasm.wasm_root_count_from_bytes(bytes);
            assertRootTreeEntryCount(snapshotCount, "Server snapshot");
            if (fromRoot === ZERO_ROOT) {
                const count = snapshotCount;
                activity?.setTotal(Math.max(0, count - (checkpoint?.recordsSeen ?? 0)));
                const input = firstSnapshotInput(count, wasm.wasm_root_version_from_bytes?.(bytes) !== 1);
                let hook = !checkpoint && !cursor && getHashTuning().runtime === "mobile" &&
                    typeof api.getPreviewContentOwned === "function" ? skipPaths?.preview : undefined;
                let scan: FirstNotePreviewScan | undefined;
                let reservation: Awaited<ReturnType<typeof reserveTransientWorkset>> | undefined;
                const observe = async (part: DiffPage) => {
                    if (!hook || hook.signal.aborted || !wasm || !toRoot) return;
                    try {
                        if (!scan) {
                            reservation = await reserveTransientWorkset(FirstNotePreviewScan.bytes,
                                { wait: false, signal: hook.signal });
                            scan = new FirstNotePreviewScan(toRoot, count, isIgnored);
                        }
                        await scan.observe(part, hook.signal);
                        if (!part.nextCursor) scheduleFirstNotePreview({
                            hook, candidate: scan.result(), root: toRoot, vaultId, api, io,
                            hash: data => wasm.wasm_hash(data), isIgnored, hasLocal: path => skipPaths?.has(path) ?? true,
                        });
                    } catch { hook = undefined; }
                };
                try {
                    if (!input.fitsRemaining()) {
                        // Resume rechecks the entire input, including the prefix already applied.
                        // Keep at most one decoded page and never advance the durable cursor here.
                        let metadataCursor: Uint8Array | null = null;
                        let measured = 0;
                        if (cursor) page = undefined;
                        for (;;) {
                            if (!page) {
                                await beforeHeavyBatch?.();
                                page = await candidate.getDiffPage.call(api, vaultId, fromRoot, toRoot, metadataCursor, perf);
                            }
                            if (!page || page.toRoot !== toRoot || !page.deltas.length)
                                throw new Error("Cannot verify the first snapshot metadata");
                            measured = await input.measure(page.deltas, perf);
                            onProgress?.(`first sync: checking capacity · ${measured}/${count}`);
                            if (page.nextCursor ? measured >= count : measured !== count)
                                throw new Error("First snapshot file count mismatch");
                            const fits = input.fitsRemaining();
                            // A capacity check ending on a prefix cannot select the newest note.
                            if (hook && (!fits || !page.nextCursor)) await observe(page);
                            if (fits) break;
                            metadataCursor = page.nextCursor;
                            page = undefined;
                        }
                        if (cursor || metadataCursor) continue;
                    } else if (hook && !page.nextCursor) {
                        await observe(page);
                    }
                } finally { reservation?.release(); }
            }
        }
        if (fromRoot === ZERO_ROOT) {
            assertRootTreeEntryCount(recordsSeen + page.deltas.length, "Server snapshot");
            if (snapshotCount !== undefined && (page.nextCursor
                ? recordsSeen + page.deltas.length >= snapshotCount
                : recordsSeen + page.deltas.length !== snapshotCount))
                throw new Error("First snapshot file count mismatch");
        }

        const incoming = skipPaths?.incoming;
        if (!serveIncoming && incoming && fromRoot === ZERO_ROOT && snapshotCount !== undefined &&
            syncBase.verifiedBaseRequired && beforeHeavyBatch && afterApplyWindow && getHashTuning().runtime === "mobile") {
            const root = toRoot;
            incoming.begin(root, snapshotCount);
            // Yield only between complete batches. Never advance the page cursor
            // or rebase a tree for this single out-of-order file.
            serveIncoming = async () => {
                const request = incoming.take(root);
                if (!request) return;
                const { delta } = request;
                let saved = false;
                try {
                    const path = delta.path;
                    const blocked = () => !request.current() || !!isIgnored?.(path) || skipPaths.has(path);
                    if (delta.action !== "added" || delta.old_path !== undefined || !isSafeVaultPath(path) ||
                        !delta.hash || !Number.isSafeInteger(delta.size) || delta.size! < 0 || blocked()) return;
                    // The preceding batch may have installed the selection while
                    // its catalogue lookup was still running.
                    const base = syncBase.getEntry(path);
                    if (base) {
                        if (base.hash === delta.hash && base.size === delta.size && !blocked()) {
                            const actual = await verifiedDiskHash(io, wasm, path, undefined, undefined, base);
                            saved = actual?.hash === delta.hash && !blocked();
                        }
                        return;
                    }
                    const result = await applyDeltas(api, io, syncBase, wasm, [delta], undefined,
                        { has: blocked, claimEchoCreate: skipPaths.claimEchoCreate }, onWritesKnown, undefined,
                        beforeHeavyBatch, { vaultId, rootScope: root, createOnly: true },
                        afterApplyWindow, onLocalDivergence);
                    if (result.capacityError) throw result.capacityError;
                    if (result.deferred.length) return;
                    downloaded += result.downloaded;
                    bytesDownloaded += result.bytesDownloaded;
                    perf?.increment({ bytesTransferred: result.bytesDownloaded });
                    saved = !blocked() && syncBase.getHash(path) === delta.hash;
                } finally { request.finish(saved); }
            };
        }

        const pageBytesTotal = page.deltas.reduce(
            (sum, delta) => sum + (delta.action === "deleted" ? 0 : delta.size ?? 0),
            0,
        );
        recordsSeen += page.deltas.length;
        bytesTotal += pageBytesTotal;
        // A pinned first snapshot gives the whole count. An incremental root
        // gives the vault size, so its change count is unknown until the last page.
        const total = fromRoot === ZERO_ROOT && snapshotCount !== undefined
            ? snapshotCount : page.nextCursor ? undefined : recordsSeen;
        perf?.setWorkload({
            filesTotal: total === undefined ? undefined : total - (checkpoint?.recordsSeen ?? 0),
            bytesTotal: bytesTotal - (checkpoint?.bytesTotal ?? 0),
        });
        if (localRootHash !== null && page.deltas.length > 0) {
            onProgress?.(`${recordsSeen} changes to apply (paged)`);
        }

        const { kept, ignoredDeletes, ignoredUpserts } = splitIgnored(page.deltas, isIgnored);
        remoteOmissionCount += ignoredUpserts;
        for (const delta of ignoredDeletes) syncBase.removeEntry(delta.path);
        if (ignoredUpserts > 0 || ignoredDeletes.length > 0) {
            console.log(
                `[obsetync] paged pull: skipped ${ignoredUpserts} ignored upsert(s), ` +
                `untracked ${ignoredDeletes.length} ignored deletion(s)`,
            );
        }

        const endApply = perf?.phase("apply");
        let applyResult: Awaited<ReturnType<typeof applyDeltas>>;
        try {
            applyResult = await applyDeltas(
                api,
                io,
                syncBase,
                wasm,
                kept,
                onProgress,
                skipPaths,
                onWritesKnown,
                perf,
                beforeHeavyBatch,
                { vaultId, rootScope: toRoot!.toLowerCase() },
                afterApplyWindow,
                onLocalDivergence,
                downloadPriority === "newest" && independentUpsertPage(page.deltas),
                serveIncoming,
                activity,
            );
            if (serveIncoming) await serveIncoming();
        } finally {
            endApply?.();
        }
        if (skipPaths?.firstSyncCandidate && applyResult.localDeferredCount) {
            for (const delta of applyResult.deferred) skipPaths.firstSyncCandidate(delta);
        }
        const pageDeferred = applyResult.deferred.length;
        deferredCount += pageDeferred;
        localDeferredCount += applyResult.localDeferredCount;
        unverifiedCount += applyResult.unverifiedCount;
        downloaded += applyResult.downloaded;
        bytesDownloaded += applyResult.bytesDownloaded;
        const pageApplied = kept.length - pageDeferred;
        filesApplied += pageApplied;

        const appliedDeltas = excludeDeltas(kept, applyResult.deferred).concat(ignoredDeletes);
        const endTree = perf?.phase("tree_update");
        try {
            deltasHadMtime = await rebaseTree(tree, syncBase, appliedDeltas, treeMutation) && deltasHadMtime;
            assertPullTreeMutationCurrent(treeMutation);
        } finally {
            endTree?.();
        }
        if (applyResult.capacityError) {
            const error = applyResult.capacityError;
            if (!(error instanceof RootTreeRepairError) || error.code !== "LIMIT") throw error;
            // Later pages can contain the deletions needed for this addition.
            // Keep the durable cursor behind the gap even if the transfer stops.
            capacityError ??= error;
            syncBase.setVerifiedBaseRequired(true);
            durableCursorAllowed = false;
        }

        // Once any path is deferred, no later cursor is safe to persist: a
        // crash must replay from before that page. The current run may still
        // apply later pages to maximize useful progress.
        if (pageDeferred > 0 || ignoredUpserts > 0) durableCursorAllowed = false;
        cursor = page.nextCursor;
        complete = cursor === null;
        // An empty poll of the verified head has no applied prefix to recover.
        const unchanged = complete && recordsSeen === 0 && !checkpoint &&
            toRoot === fromRoot && syncBase.treeBaseRoot === toRoot;
        if (durableCursorAllowed && !unchanged) {
            const next: DiffPageCheckpoint = {
                version: 1,
                vaultId,
                fromRoot,
                toRoot,
                nextCursorHex: diffCursorToHex(cursor),
                complete,
                recordsSeen,
                filesApplied,
                bytesTotal,
                downloaded,
                bytesDownloaded,
                deltasHadMtime,
            };
            syncBase.setDiffPageCheckpoint(next);
        }
        // This append follows all page entry mutations. It is the durable
        // page boundary used by mobile renderer-kill recovery.
        const endCheckpoint = perf?.phase("checkpoint");
        try {
            await syncBase.checkpoint();
        } finally {
            endCheckpoint?.();
        }
    }

    if (capacityError) throw capacityError;
    if (!toRoot) throw new Error("completed paged diff has no target root");
    const rootBytes = await candidate.getRootAt.call(api, vaultId, toRoot, perf);
    if (!rootBytes) throw new Error("paged diff snapshot root expired before completion");
    if (wasm) {
        const actualRoot = wasm.wasm_root_hash_from_bytes(rootBytes);
        if (actualRoot !== toRoot) {
            throw new Error("paged diff snapshot root bytes failed hash verification");
        }
        if (wasm.wasm_root_count_from_bytes) {
            const count = wasm.wasm_root_count_from_bytes(rootBytes);
            assertRootTreeEntryCount(count, "Server snapshot");
            if (fromRoot === ZERO_ROOT && recordsSeen !== count) throw new Error("First snapshot file count mismatch");
        }
    }

    if (!deferredCount && !remoteOmissionCount) syncBase.setLastSyncTimestamp(Date.now());
    perf?.setWorkload({
        filesTotal: recordsSeen - (checkpoint?.recordsSeen ?? 0),
        bytesTotal: bytesTotal - (checkpoint?.bytesTotal ?? 0),
        filesNeeded: downloaded - (checkpoint?.downloaded ?? 0),
        bytesNeeded: bytesDownloaded - (checkpoint?.bytesDownloaded ?? 0),
    });
    if (deferredCount > 0 || remoteOmissionCount > 0) {
        // Do not strand a completed cursor past files that were never applied
        // or were intentionally omitted from the local authority scope.
        // Already-written paths remain useful cache hits on the safe replay.
        syncBase.clearDiffPageCheckpoint();
    }
    // On success the completed marker remains until adoption clears it in
    // the same durable cut as treeBaseRoot and the first-pull fence.
    await syncBase.checkpoint();
    onProgress?.(
        localRootHash === null
            ? `first sync: applied ${filesApplied} files`
            : `${filesApplied} files applied from paged snapshot`,
    );

    return {
        newRootHash: toRoot,
        newRootBytes: rootBytes,
        applied: filesApplied,
        treeParity: requiresTreeRebuild ? null : parity(tree, toRoot),
        deltasHadMtime,
        deferredCount,
        localDeferredCount,
        unverifiedCount,
        remoteOmissionCount,
        downloaded,
        requiresTreeRebuild,
    };
}

function setDeltaWorkload(perf: PerfOperation | undefined, deltas: FileDelta[]): void {
    perf?.setWorkload({
        filesTotal: deltas.length,
        bytesTotal: deltas.reduce(
            (sum, delta) => sum + (delta.action === "deleted" ? 0 : delta.size ?? 0),
            0,
        ),
    });
}

async function tracedHashFile(
    path: string,
    io: PlatformIO,
    wasm: WasmModule,
    perf?: PerfOperation,
    expectedStat?: { size: number; mtime: number },
    signal?: AbortSignal,
    mobileBudget?: TransientReservationBudget,
): Promise<string> {
    const endHash = perf?.phase("hash");
    try {
        return await hashFileStreaming(path, io, wasm, undefined, 1, signal, undefined, expectedStat, mobileBudget);
    } finally {
        endHash?.();
    }
}

async function hashMobileRanges(io: PlatformIO, wasm: WasmModule, path: string,
    stat: { size: number; mtime: number }, memory: TransientWorkScope, signal?: AbortSignal) {
    const reader = await io.openMobileRangeReader?.(path, stat, signal, memory);
    if (!reader) return null;
    let hasher: InstanceType<WasmModule["Hasher"]> | undefined;
    try {
        hasher = new wasm.Hasher();
        for (let offset = 0; offset < stat.size;) {
            const length = Math.min(64 * 1024, stat.size - offset);
            throwIfWorkAborted(signal);
            const bytes = await reader.readBorrowed(offset, length, memory, signal);
            if (bytes.length !== length) throw new Error("short verification read");
            hasher.update(bytes);
            offset += length;
        }
        await reader.verify();
        return hasher.finalize();
    } finally { hasher?.free(); reader.close(); }
}

function smallVerificationBytes(size: number): number {
    return 2 * size + 64 * 1024;
}

/** Hash only a stable observed version; unavailable bounded reads fail closed. */
export async function verifiedDiskHash(
    io: PlatformIO, wasm: WasmModule | null, path: string, perf?: PerfOperation,
    memory?: TransientWorkScope,
    expectedStat?: { size: number; mtime: number },
    options?: { signal: AbortSignal; waitForMemory?: boolean },
): Promise<{ hash: string; stat: { size: number; mtime: number } } | null> {
    if (!wasm) return null;
    const signal = options?.signal;
    const stat = expectedStat ?? await io.stat(path);
    if (!stat) return null;
    try {
        let hash: string;
        const large = stat.size >= CHUNK_THRESHOLD;
        const absolute = large ? io.getAbsolutePath(path) : null;
        if (large && !absolute) {
            // Charge the one-byte capability probe too. An echo can run while pull owns the pool.
            const wait = options?.waitForMemory === true;
            const workBytes = 4 * 64 * 1024;
            const owner = memory ?? await reserveTransientScope({ ownerBytes: 0, workBytes }, { signal, wait });
            let ranged: string | null;
            try {
                ranged = await owner.run(workBytes, () => hashMobileRanges(io, wasm, path, stat, owner, signal), { signal });
            } finally { if (!memory) owner.close(); }
            if (ranged !== null) hash = ranged;
            else {
                // A failed range read throws. Only an absent reader may use a bounded whole read.
                // Never wait on a retained batch or charge already owned bytes a second time.
                const budget: TransientReservationBudget | undefined = memory || !wait ? {
                    reserve: (bytes, options) => memory
                        ? memory.reserve(bytes, { ...options, wait: false })
                        : reserveTransientWorkset(bytes, { ...options, wait: false }),
                } : undefined;
                hash = await tracedHashFile(path, io, wasm, perf, stat, signal, budget);
            }
        } else if (memory) {
            if (absolute) {
                const nodeRequire = typeof require === "function" ? require : (globalThis as any).require;
                const fs = typeof nodeRequire === "function" ? nodeRequire("node:fs") as typeof import("node:fs") : null;
                if (!fs?.createReadStream) return null;
                hash = await memory.run(3 * 64 * 1024, async () => {
                    const hasher = new wasm.Hasher();
                    let stream: import("node:fs").ReadStream | undefined;
                    let closed: Promise<void> | undefined;
                    try {
                        stream = fs.createReadStream(absolute, { highWaterMark: 64 * 1024 });
                        closed = new Promise<void>(resolve => stream!.once("close", resolve));
                        for await (const bytes of stream) {
                            hasher.update(bytes as Uint8Array);
                            await yieldWork({ perf });
                        }
                        return hasher.finalize();
                    } finally { stream?.destroy(); await closed; hasher.free(); }
                });
            } else {
                hash = await memory.run(smallVerificationBytes(stat.size), async () => {
                    // A small write can be replaced while its echo settles. Recheck at the mobile adapter boundary.
                    const bytes = io.readFileAfterStat
                        ? (await readAdmittedHashSource(io, path, stat, signal)).data
                        : await io.readFile(path);
                    if (bytes.length !== stat.size) throw new Error("verification size changed");
                    return wasm.wasm_hash(bytes);
                });
            }
        } else {
            hash = await tracedHashFile(path, io, wasm, perf, stat, signal);
        }
        const after = await io.stat(path);
        if (!after || after.size !== stat.size || after.mtime !== stat.mtime) return null;
        return { hash: hash.toLowerCase(), stat: after };
    } catch { return null; }
}

/** Drop the deferred (unfetched) deltas from a set before rebasing the tree,
 *  so the tree never advances past content that isn't on disk. Identity match
 *  — `failed` holds the very objects from `deltas`. */
function excludeDeltas(deltas: FileDelta[], failed: FileDelta[]): FileDelta[] {
    if (failed.length === 0) return deltas;
    const drop = new Set(failed);
    return deltas.filter((d) => !drop.has(d));
}

/** Partition a delta set by the ignore predicate (Slice 2):
 *   - `kept`           — normal deltas to apply to disk.
 *   - `ignoredDeletes` — ignored paths the server dropped: untrack them (tree +
 *                        sync-base) but keep the local file on disk.
 *  Ignored UPSERTS are discarded outright (never fetched, never tracked). */
function splitIgnored(
    deltas: FileDelta[],
    isIgnored?: (path: string) => boolean,
): { kept: FileDelta[]; ignoredDeletes: FileDelta[]; ignoredUpserts: number } {
    if (!isIgnored) return { kept: deltas, ignoredDeletes: [], ignoredUpserts: 0 };
    const kept: FileDelta[] = [];
    const ignoredDeletes: FileDelta[] = [];
    let ignoredUpserts = 0;
    for (const d of deltas) {
        if (d.action === "renamed" && d.old_path) {
            const oldIgnored = isIgnored(d.old_path);
            const targetIgnored = isIgnored(d.path);
            if (oldIgnored && !targetIgnored) {
                // Crossing into sync scope is an addition. Never rename the
                // user's ignored local source out from under them.
                kept.push({
                    action: "added",
                    path: d.path,
                    hash: d.hash,
                    size: d.size,
                    mtime_ms: d.mtime_ms,
                });
                continue;
            }
            if (targetIgnored) {
                // Crossing out of sync scope removes the formerly tracked
                // source but deliberately leaves all ignored disk paths alone.
                ignoredDeletes.push({ action: "deleted", path: d.old_path });
                ignoredUpserts++;
                continue;
            }
        }
        if (isIgnored(d.path)) {
            if (d.action === "deleted") ignoredDeletes.push(d);
            else ignoredUpserts++;
            continue;
        }
        kept.push(d);
    }
    return { kept, ignoredDeletes, ignoredUpserts };
}

/** Compare the tree's actual root to the server's. Null when either side
 *  is unavailable (no tree yet, or the root fetch failed). */
function parity(tree: WasmTree | null, serverRootHash: string | null): boolean | null {
    if (!tree || !serverRootHash) return null;
    let local: string | null = null;
    try {
        local = tree.root_hash_hex() ?? null;
    } catch {
        return null;
    }
    if (!local) return null;
    return local === serverRootHash;
}

/**
 * Mirror a just-applied delta set into the WASM Merkle tree (D1 fix).
 *
 * - Tree not bootstrapped yet → build it from sync-base, which at this
 *   point already reflects the deltas. One O(n log n) build.
 * - Tree live → apply deletions and upserts to one candidate, then atomically
 *   commit it. A failure aborts the candidate and preserves the committed
 *   root, so pull can never strand a half-rebased tree.
 *
 * Entry mtimes come from the server's delta (`mtime_ms`) so leaf metadata
 * — and therefore the root hash — can match the server byte-for-byte.
 * Falls back to sync-base's recorded tree-mtime when a delta lacks it
 * (server < 1.4.0); returns whether every upsert carried a server mtime.
 */
async function rebaseTree(
    tree: WasmTree | null,
    syncBase: ObsetyncSyncBase,
    deltas: FileDelta[],
    mutation?: PullTreeMutationContext,
): Promise<boolean> {
    let allHadMtime = true;
    for (const d of deltas) {
        if (d.action !== "deleted" && d.mtime_ms === undefined) allHadMtime = false;
    }
    if (!tree) return allHadMtime;

    try {
        if (!tree.root_hash_hex()) {
            if (mutation) {
                throw new Error("admitted pull rebase requires a populated committed tree");
            }
            // Bootstrap from sync-base (already delta-updated). Mirrors the
            // first-push bootstrap in push.ts.
            const paths = syncBase.allPaths();
            const entries = paths.map((p) => {
                const e = syncBase.getEntry(p)!;
                return {
                    path: p,
                    hash: e.hash,
                    mtime_ms: syncBase.getTreeMtime(p) ?? e.mtime,
                    size: e.size,
                };
            });
            tree.build_from_entries(JSON.stringify(entries));
            return allHadMtime;
        }

        const deletePaths: string[] = [];
        const upserts: { path: string; hash: string; mtime_ms: number; size: number }[] = [];
        for (const d of deltas) {
            if (d.action === "deleted") {
                deletePaths.push(d.path);
                continue;
            }
            if (d.action === "renamed" && d.old_path) deletePaths.push(d.old_path);
            if (d.hash) {
                upserts.push({
                    path: d.path,
                    hash: d.hash,
                    mtime_ms: d.mtime_ms ?? syncBase.getTreeMtime(d.path) ?? Date.now(),
                    size: d.size ?? syncBase.getEntry(d.path)?.size ?? 0,
                });
            }
        }
        if (deletePaths.length === 0 && upserts.length === 0) return allHadMtime;

        if (mutation) {
            await rebaseTreeWithAdmittedMutation(tree, deletePaths, upserts, mutation);
        } else {
            try {
                tree.begin_candidate();
                if (deletePaths.length > 0) {
                    tree.candidate_delete_batch(JSON.stringify(deletePaths));
                }
                if (upserts.length > 0) {
                    tree.candidate_update_batch(JSON.stringify(upserts));
                }
                tree.commit_candidate();
            } catch (error) {
                // Direct structural/V1 callers have no host turn between
                // candidate ownership and this synchronous compatibility
                // abort, so no newer candidate can have replaced it.
                if (tree.has_candidate()) {
                    try {
                        tree.abort_candidate();
                    } catch (abortError) {
                        console.error("[obsetync] failed to abort pull tree candidate:", abortError);
                    }
                }
                throw error;
            }
        }
    } catch (e) {
        // Disk/sync-base may already contain the applied remote state. Parity
        // is not a safe substitute for this error: metadata-only fallback can
        // legitimately adopt a mismatching root. Force the engine through its
        // admitted base-derived repair before any root/base advancement.
        console.error("[obsetync] tree rebase after pull failed:", e);
        throw new PullTreeRebaseError(e);
    }
    return allHadMtime;
}

async function rebaseTreeWithAdmittedMutation(
    tree: WasmTree,
    deletePaths: string[],
    upserts: Array<{ path: string; hash: string; mtime_ms: number; size: number }>,
    mutation: PullTreeMutationContext,
): Promise<void> {
    const revisionReader = tree.candidate_revision;
    if (typeof revisionReader !== "function") {
        throw new TypeError("admitted pull rebase requires an exact candidate revision witness");
    }
    const readRevision = (): number => {
        const revision = revisionReader.call(tree);
        if (!Number.isSafeInteger(revision) || revision < 0) {
            throw new TypeError("pull candidate revision witness is invalid");
        }
        return revision;
    };
    let candidateOpen = false;
    let candidateOwnedRevision: number | undefined;
    const recordOwnedCandidateRevision = (): void => {
        const revision = readRevision();
        candidateOwnedRevision = revision;
        try {
            const committed = tree.committed_revision?.();
            if (!Number.isSafeInteger(committed) || committed! < 0 ||
                !mutation.residentAdmission.advanceV2CandidateRevision(tree, committed!, revision)) {
                mutation.residentAdmission.invalidateV2Graph(tree);
            }
        } catch {
            try { mutation.residentAdmission.invalidateV2Graph(tree); } catch { /* optional provenance */ }
        }
    };
    const assertCandidateCurrent = (): void => {
        mutation.assertCurrent();
        if (!candidateOpen || tree.has_candidate() !== true ||
            candidateOwnedRevision === undefined || readRevision() !== candidateOwnedRevision) {
            throw new Error("pull candidate ownership changed during rebase");
        }
    };
    const assertSettlementOwner = (): void => {
        if (!candidateOpen || tree.has_candidate() !== true ||
            candidateOwnedRevision === undefined || readRevision() !== candidateOwnedRevision) {
            throw new Error("pull candidate ownership changed before settlement");
        }
    };
    const abortCandidate = () => settleTreeCandidateOutputWithAdmission(
        tree,
        "abort",
        mutation.residentAdmission,
        assertSettlementOwner,
    );
    try {
        const candidateOpenMemoryAvailable =
            typeof tree.candidate_open_memory_plan_v1_job === "function" &&
            typeof tree.resume_candidate_open_memory_v1_job === "function";
        await beginTreeCandidate(tree, {
            signal: mutation.signal,
            cooperate: mutation.cooperate,
            cooperateRetirement: mutation.cooperateRetirement,
            assertCurrent: mutation.assertCurrent,
            onOpenMemoryPlan: candidateOpenMemoryAvailable
                ? plan => admitCandidateOpenRoot(mutation.residentAdmission, tree, plan)
                : undefined,
            abortCandidateOpened: candidateOpenMemoryAvailable
                ? expectedRevision => settleTreeCandidateOutputWithAdmission(
                    tree,
                    "abort",
                    mutation.residentAdmission,
                    () => {
                        if (tree.has_candidate() !== true || readRevision() !== expectedRevision) {
                            throw new Error("pull candidate ownership changed before begin cleanup");
                        }
                    },
                )
                : undefined,
            onCandidateOpened: () => {
                // The callback is synchronous with native publication. Record
                // the exact visible revision before any later host turn.
                recordOwnedCandidateRevision();
                candidateOpen = true;
            },
            requireIncremental: true,
        });
        if (deletePaths.length > 0) {
            const payload = JSON.stringify(deletePaths);
            await applyTreeCandidateMutation(tree, "delete", payload, {
                signal: mutation.signal,
                cooperate: mutation.cooperate,
                cooperateRetirement: mutation.cooperateRetirement,
                assertCurrent: assertCandidateCurrent,
                legacy: () => tree.candidate_delete_batch(payload),
                onCandidateMutated: recordOwnedCandidateRevision,
                onOutputMemoryPlan: plan =>
                    admitCandidateMutationOutput(mutation.residentAdmission, tree, plan),
                requireIncremental: true,
            });
        }
        if (upserts.length > 0) {
            const payload = JSON.stringify(upserts);
            await applyTreeCandidateMutation(tree, "update", payload, {
                signal: mutation.signal,
                cooperate: mutation.cooperate,
                cooperateRetirement: mutation.cooperateRetirement,
                assertCurrent: assertCandidateCurrent,
                legacy: () => tree.candidate_update_batch(payload),
                onCandidateMutated: recordOwnedCandidateRevision,
                onOutputMemoryPlan: plan =>
                    admitCandidateMutationOutput(mutation.residentAdmission, tree, plan),
                requireIncremental: true,
            });
        }
        throwIfWorkAborted(mutation.signal);
        assertCandidateCurrent();
        // `assertCurrent` and the native ownership getters are synchronous
        // user/host boundaries. They may stop the engine while validating
        // the final witness, so sample cancellation again with no await left
        // before the atomic commit.
        throwIfWorkAborted(mutation.signal);
        // No await separates the final ownership witness from atomic native
        // commit. A live editor change affects the queued local overlay, not
        // this remote sync-base candidate, so disk is deliberately not read.
        settleTreeCandidateOutputWithAdmission(tree, "commit", mutation.residentAdmission, () => {
            // Final observable boundary before the pinned atomic native call.
            // Unlike cleanup abort, a pull commit remains cancellable here.
            throwIfWorkAborted(mutation.signal);
            assertCandidateCurrent();
            throwIfWorkAborted(mutation.signal);
        });
        candidateOpen = false;
    } catch (error) {
        if (candidateOpen && candidateOwnedRevision !== undefined) {
            try {
                const aborted = hasPendingTreeCandidateMutationRetirement(tree)
                    ? await abortTreeCandidateAfterMutationRetirement(tree, candidateOwnedRevision, abortCandidate)
                    : await abortTreeCandidateAfterReachabilityRetirement(tree, candidateOwnedRevision, abortCandidate);
                if (!aborted) {
                    console.warn("[obsetync] skipped abort of a newer pull candidate tree");
                }
            } catch (abortError) {
                console.error("[obsetync] failed to retire/abort pull tree candidate:", abortError);
                if ((typeof error === "object" && error !== null) || typeof error === "function") {
                    try {
                        Object.defineProperty(error, "treeCandidateCleanupErrors", {
                            configurable: true,
                            value: [abortError],
                        });
                    } catch { /* Preserve a frozen/foreign primary error. */ }
                }
            }
        }
        throw error;
    }
}

/** Counters for the three-tier resolution of a content delta. Summed
 *  across the whole apply loop and logged at the end, so we can tell
 *  at a glance whether a 3000-file delta was actually 3000 downloads
 *  or mostly free cache hits. */
interface ApplyStats {
    activity?: LiveActivityRun;
    /** sync-base already records `delta.hash` at the target path + disk
     *  metadata matches; no hash, no network, no disk write. */
    /** sync-base disagreed (or was absent) but hashing the on-disk file
     *  locally matched `delta.hash`; sync-base repaired, no network. */
    localHit: number;
    /** Had to fetch from the server. Actual bandwidth used. */
    downloaded: number;
    /** Sum of bytes we avoided sending over the wire. */
    bytesSkipped: number;
    /** Sum of bytes we actually pulled from the server. */
    bytesDownloaded: number;
}

/** Apply a delta stream: renames, deletions, then file content (parallel). */
async function applyDeltas(
    api: ObsetyncApi,
    io: PlatformIO,
    syncBase: ObsetyncSyncBase,
    wasm: WasmModule | null,
    deltas: FileDelta[],
    onProgress?: (msg: string) => void,
    skipPaths?: PullPathGuard,
    onWritesKnown?: (writes: PullWriteExpectation[]) => void,
    perf?: PerfOperation,
    beforeHeavyBatch?: () => Promise<void>,
    largeTransferScope?: PullLargeTransferScope,
    afterApplyWindow?: () => Promise<void>,
    onLocalDivergence?: PullLocalDivergence,
    prioritizeNewest = false,
    serveIncoming?: () => Promise<void>,
    activity?: LiveActivityRun,
    activityTotalKnown = false,
): Promise<{
    deferred: FileDelta[];
    downloaded: number;
    localDeferredCount: number;
    unverifiedCount: number;
    bytesDownloaded: number;
    capacityError?: Error;
}> {
    const renames: FileDelta[] = [];
    const deletions: FileDelta[] = [];
    const modifications: FileDelta[] = [];
    const additions: FileDelta[] = [];
    const locallyDeferred: FileDelta[] = [];
    const locallyDeferredSet = new Set<FileDelta>();
    const localChanges = new Set<FileDelta>();
    const divergentPaths = new Set<string>();
    let capacityError: Error | undefined;
    const reportDivergence = async (path: string, value: { hash: string; stat: { mtime: number; size: number } }) => {
        const base = syncBase.getEntry(path);
        if (!base || base.hash.toLowerCase() !== value.hash) {
            divergentPaths.add(path);
            await onLocalDivergence?.(path, value.hash, value.stat);
        }
    };
    const shouldSkip = (delta: FileDelta): boolean =>
        !!skipPaths && (
            skipPaths.has(delta.path) ||
            (delta.old_path !== undefined && skipPaths.has(delta.old_path))
        );
    const deferLocal = (delta: FileDelta): void => {
        if (locallyDeferredSet.has(delta)) return;
        locallyDeferredSet.add(delta);
        locallyDeferred.push(delta);
        if (shouldSkip(delta) || divergentPaths.has(delta.path) ||
            (delta.old_path !== undefined && divergentPaths.has(delta.old_path))) localChanges.add(delta);
    };
    for (const d of deltas) {
        // Locally-edited paths keep their disk bytes; the pending push +
        // server merge reconcile them. (Renames are included when either
        // end touches an edited path.)
        if (shouldSkip(d)) {
            deferLocal(d);
            continue;
        }
        if (d.action === "renamed") renames.push(d);
        else if (d.action === "deleted") deletions.push(d);
        else if (d.action === "modified") modifications.push(d);
        else additions.push(d);
    }
    if (activityTotalKnown) activity?.setTotal(modifications.length + additions.length);
    if (locallyDeferred.length > 0) {
        console.log(
            `[obsetync] pull deferred ${locallyDeferred.length} guarded file(s): ` +
            `${locallyDeferred.slice(0, 3).map((d) => d.path).join(", ")}` +
            `${locallyDeferred.length > 3 ? ", …" : ""} — ` +
            `honest base retained for server-side merge`,
        );
    }

    // Start the echo TTL at the actual disk mutation. A fresh-vault pull can
    // take minutes; registering the entire diff here expired unwritten files.
    const registerExpectation = (writes: PullWriteExpectation[]): (() => void) | undefined => {
        // The public callback remains void-compatible with existing observers
        // (including callbacks returning Array.push's number).
        const result: unknown = onWritesKnown?.(writes);
        return typeof result === "function" ? result as () => void : undefined;
    };
    const registerWrite = (delta: FileDelta, action: "upsert" | "delete" = "upsert"): (() => void) | undefined => {
        if (action === "delete") return registerExpectation([{ path: delta.path, action }]);
        if (delta.hash) return registerExpectation([{ path: delta.path, action, hash: delta.hash }]);
        return undefined;
    };

    const retireExpected = async (delta: FileDelta, path: string, expected: string): Promise<boolean> => {
        if (!io.retireFile || shouldSkip(delta)) return false;
        const cancel = registerExpectation([{ path, action: "delete" }]);
        let retired = false;
        try {
            retired = await io.retireFile(path, async staged => {
                const held = await verifiedDiskHash(io, wasm, staged, perf);
                return held?.hash === expected && !shouldSkip(delta);
            });
        } finally { if (!retired) cancel?.(); }
        if (!retired) {
            const restored = await verifiedDiskHash(io, wasm, path, perf);
            if (restored) await reportDivergence(path, restored);
        }
        return retired;
    };

    for (const delta of renames) {
        await beforeHeavyBatch?.();
        const oldPath = delta.old_path, expected = delta.hash?.toLowerCase();
        if (!oldPath || !expected || shouldSkip(delta)) { deferLocal(delta); continue; }
        // A successful rename removes the tracked source before installing its
        // target. If the source is untracked, the target can increase count.
        if (!syncBase.getEntry(oldPath)) {
            try { checkBaseGrowth(syncBase, [delta]); }
            catch (error) {
                capacityError ??= error instanceof Error ? error : new Error(String(error));
                deferLocal(delta);
                continue;
            }
        }
        const markerPath = renameCheckpointPath(wasm, oldPath, delta.path, expected);
        if (!markerPath) { deferLocal(delta); continue; }
        let verifiedTarget: Awaited<ReturnType<typeof verifiedDiskHash>>;
        let boundaryFailure: { error: unknown } | undefined;
        const checkBoundary = async (): Promise<void> => {
            try { await beforeHeavyBatch?.(); }
            catch (error) { boundaryFailure = { error }; throw error; }
        };
        try {
            const markerExists = await io.exists(markerPath);
            let marker = markerExists ? await readRenameCheckpoint(io, markerPath) : null;
            if (markerExists && (!marker || marker.oldPath !== oldPath || marker.targetPath !== delta.path ||
                marker.fileHash !== expected || (delta.size !== undefined && marker.size !== delta.size))) {
                deferLocal(delta); continue;
            }
            const sourceExists = await io.exists(oldPath), targetExists = await io.exists(delta.path);
            if (sourceExists && targetExists) {
                // A marker written before copy cannot prove who created the
                // target. Preserve both, even if their bytes happen to match.
                const target = await verifiedDiskHash(io, wasm, delta.path, perf);
                if (target) await reportDivergence(delta.path, target);
                deferLocal(delta); continue;
            }
            if (sourceExists) {
                const source = await verifiedDiskHash(io, wasm, oldPath, perf);
                if (!source || source.hash !== expected || (delta.size !== undefined && source.stat.size !== delta.size) || shouldSkip(delta)) {
                    if (source && source.hash !== expected) await reportDivergence(oldPath, source);
                    deferLocal(delta); continue;
                }
                if (!io.copyFileExclusive || !io.retireFile || !io.createFileExclusive) {
                    deferLocal(delta); continue;
                }
                if (!marker) {
                    marker = { version: 1, oldPath, targetPath: delta.path, fileHash: expected, size: source.stat.size };
                    await writeRenameCheckpoint(io, markerPath, marker);
                }
                let cancelCopy: (() => void) | undefined;
                try {
                    await io.copyFileExclusive(oldPath, delta.path, async () => {
                        await checkBoundary();
                        const current = await verifiedDiskHash(io, wasm, oldPath, perf);
                        if (!current || current.hash !== expected || current.stat.size !== marker!.size ||
                            await io.exists(delta.path) || shouldSkip(delta)) {
                            if (current && current.hash !== expected) await reportDivergence(oldPath, current);
                            throw new LocalEditDuringPull();
                        }
                        cancelCopy = registerExpectation([{ path: delta.path, action: "upsert", hash: expected }]);
                    });
                } catch {
                    cancelCopy?.();
                    if (boundaryFailure) throw boundaryFailure.error;
                    // Copy may have completed before an error, or another
                    // process may have created the target. Neither is ours to remove.
                    const target = await verifiedDiskHash(io, wasm, delta.path, perf);
                    if (target) await reportDivergence(delta.path, target);
                    deferLocal(delta); continue;
                }
                await checkBoundary();
                const copied = await verifiedDiskHash(io, wasm, delta.path, perf);
                const current = await verifiedDiskHash(io, wasm, oldPath, perf);
                if (!copied || copied.hash !== expected || !current || current.hash !== expected ||
                    current.stat.size !== marker.size || shouldSkip(delta)) {
                    if (copied && copied.hash !== expected) await reportDivergence(delta.path, copied);
                    if (current && current.hash !== expected) await reportDivergence(oldPath, current);
                    deferLocal(delta); continue;
                }
                if (!await retireExpected(delta, oldPath, expected)) {
                    const target = await verifiedDiskHash(io, wasm, delta.path, perf);
                    if (target) await reportDivergence(delta.path, target);
                    deferLocal(delta); continue;
                }
            } else if (!marker || !targetExists) {
                // The old name is gone: only a valid prior intent can justify
                // treating the independently verified target as a replay.
                if (targetExists) {
                    const target = await verifiedDiskHash(io, wasm, delta.path, perf);
                    if (target) await reportDivergence(delta.path, target);
                }
                deferLocal(delta); continue;
            }
            await checkBoundary();
            verifiedTarget = await verifiedDiskHash(io, wasm, delta.path, perf);
            if (!verifiedTarget || verifiedTarget.hash !== expected ||
                (delta.size !== undefined && verifiedTarget.stat.size !== delta.size) || await io.exists(oldPath) || shouldSkip(delta)) {
                if (verifiedTarget && verifiedTarget.hash !== expected) await reportDivergence(delta.path, verifiedTarget);
                deferLocal(delta); continue;
            }
        } catch (error) {
            if (boundaryFailure) throw boundaryFailure.error;
            if (io.hasInterruptedRemoval?.()) throw error;
            // Native operations can complete before reporting an error. Leave
            // all surviving files and the marker available for a later replay.
            deferLocal(delta); continue;
        }
        syncBase.removeEntry(oldPath);
        syncBase.setEntry(delta.path, expected, verifiedTarget.stat.mtime, verifiedTarget.stat.size, delta.mtime_ms);
        const endCheckpoint = perf?.phase("checkpoint");
        try { await syncBase.checkpoint(); }
        finally { endCheckpoint?.(); }
        // A failed cleanup only leaves recovery evidence behind.
        try {
            const retained = await readRenameCheckpoint(io, markerPath);
            if (retained && retained.oldPath === oldPath && retained.targetPath === delta.path && retained.fileHash === expected)
                await io.trashLocal?.(markerPath);
        } catch { /* preserve recoverable state */ }
        perf?.increment({ filesCompleted: 1 });
    }

    let appliedDeletions = 0;
    for (const delta of deletions) {
        if (shouldSkip(delta)) {
            deferLocal(delta);
            continue;
        }
        // Startup pull runs before the metadata audit. An edit made while the
        // plugin was unloaded therefore has no journal row yet; compare disk
        // with the honest sync base before honoring a remote delete. The
        // later metadata audit will queue a deferred local version for merge.
        const initial = await io.stat(delta.path);
        const base = syncBase.getEntry(delta.path);
        const verified = initial ? await verifiedDiskHash(io, wasm, delta.path, perf, undefined, initial) : null;
        if (initial && (!base || !verified || verified.hash !== base.hash.toLowerCase())) {
            if (verified) await reportDivergence(delta.path, verified);
            console.warn(
                `[obsetync] deferred remote delete: local state differs or could not be verified for ${delta.path}`,
            );
            deferLocal(delta);
            continue;
        }
        if (shouldSkip(delta)) {
            deferLocal(delta);
            continue;
        }
        if (verified && !await retireExpected(delta, delta.path, verified.hash)) {
            deferLocal(delta);
            continue;
        }
        if (await io.stat(delta.path)) {
            const appeared = await verifiedDiskHash(io, wasm, delta.path, perf);
            if (appeared) await reportDivergence(delta.path, appeared);
            deferLocal(delta);
            continue;
        }
        if (shouldSkip(delta)) {
            deferLocal(delta);
            continue;
        }
        syncBase.removeEntry(delta.path);
        appliedDeletions++;
        perf?.increment({ filesCompleted: 1 });
    }
    if (appliedDeletions > 0) {
        const endCheckpoint = perf?.phase("checkpoint");
        try {
            await syncBase.checkpoint();
        } finally {
            endCheckpoint?.();
        }
    }

    // Deletions above may have freed slots; deferred ones do not. Count only
    // possible new targets before downloading or concurrently applying them.
    try { checkBaseGrowth(syncBase, modifications, additions); }
    catch (error) {
        capacityError ??= error instanceof Error ? error : new Error(String(error));
        for (const delta of modifications) deferLocal(delta);
        for (const delta of additions) deferLocal(delta);
        modifications.length = 0;
        additions.length = 0;
    }

    const stats: ApplyStats = {
        activity,
        localHit: 0,
        downloaded: 0,
        bytesSkipped: 0,
        bytesDownloaded: 0,
    };

    const contentCount = modifications.length + additions.length;
    // Files that threw while applying (a dropped connection, a large-file
    // manifest fetch that timed out under memory pressure on mobile). A single
    // one of these MUST NOT abort the whole pull: a 68k-delta catch-up on a
    // stale device would then restart from zero forever (incident 2026-07-15).
    // We collect them, retry once, and defer whatever still fails.
    const failed: FileDelta[] = [];
    const startedAt = Date.now();
    const deferredBeforeContent = locallyDeferred.length;
    let processed = 0;
    const report = (pendingFailures: number): void => {
        const deferred = locallyDeferred.length - deferredBeforeContent + pendingFailures;
        const completed = processed - deferred;
        const verified = stats.localHit;
        const elapsed = (Date.now() - startedAt) / 1000;
        const rate = elapsed > 0 ? ` · ${(completed / elapsed).toFixed(0)} f/s` : "";
        const failMsg = deferred > 0 ? ` · ✗${deferred} deferred` : "";
        onProgress?.(
            `${completed}/${contentCount} files applied · ` +
            `✓${verified} verified · ↓${stats.downloaded} (${fmtBytes(stats.bytesDownloaded)})${failMsg}${rate}`
        );
    };

    const checkpointAndReport = async (batchLength: number): Promise<void> => {
        // Persist every completed batch as a tiny WAL append. A process kill
        // resumes from here without re-hashing all already-applied files.
        const endCheckpoint = perf?.phase("checkpoint");
        try {
            await syncBase.checkpoint();
        } finally {
            endCheckpoint?.();
        }
        processed += batchLength;
        report(failed.length);
    };

    const applyOne = (delta: FileDelta) => applyContentDelta(
        api, io, syncBase, wasm, delta, stats, () => shouldSkip(delta),
        perf, beforeHeavyBatch, largeTransferScope, action => registerWrite(delta, action), reportDivergence,
    );

    // Grow only a run of new, tiny files after proving a full ordinary batch
    // through the echo fence and checkpoint. Never widen chunk downloads.
    let widenNext: HashTuning | undefined;
    let wideningStopped = false;
    const echoArrived = skipPaths?.iosEchoArrived;
    const pacer = skipPaths?.iosPacer;
    const verificationProbe = skipPaths?.iosCanPairVerification &&
        new IosVerificationProbe(skipPaths.iosCanPairVerification);
    const iosQueue = (tuning: HashTuning, previous: HashTuning = tuning) => {
        if (wideningStopped || !echoArrived || !skipPaths?.iosPullEchoes || !beforeHeavyBatch || !afterApplyWindow ||
            desktop || tuning.runtime !== "mobile" || tuning.profile === "recovery" ||
            tuning.maxBatchFiles !== IOS_NORMAL_FILES || tuning.applyConcurrency <= 1 ||
            tuning.networkConcurrency <= 1 || tuning.applyConcurrency < previous.applyConcurrency ||
            tuning.networkConcurrency < previous.networkConcurrency || tuning.readConcurrency < previous.readConcurrency ||
            tuning.maxBatchBytes < previous.maxBatchBytes || skipPaths.editing?.() || transientMemorySnapshot().queuedRequests) return;
        return skipPaths.iosPullEchoes();
    };

    let interruptedByTap = false;
    const applySmallBatch = async (batch: FileDelta[], interruptible = false): Promise<FileDelta[] | undefined> => {
        const activeTuning = getHashTuning();
        const widened = !!widenNext && batch.length > IOS_NORMAL_FILES;
        let healthy = batch.length >= IOS_NORMAL_FILES && iosQueue(activeTuning, widenNext)?.size === 0 &&
            batch.every(tinyAddition);
        widenNext = undefined;
        // Keep the original write boundary for case aliases and parent paths.
        if (widened && (!healthy || (!prioritizeNewest && !independentUpsertPage(batch)))) {
            pacer?.reset();
            return batch;
        }
        const measure = healthy ? pacer : undefined;
        if (measure) {
            const bytes = batch.reduce((sum, item) => sum + item.size!, 0);
            measure.begin(batch.length, bytes);
            verificationProbe?.begin(batch.length, bytes);
        }
        const begin = measure ? performance.now() : 0;
        const preparations = await allSettledBounded(
            batch,
            activeTuning.readConcurrency,
            (delta) => prepareContentDelta(
                io,
                syncBase,
                wasm,
                delta,
                stats,
                () => shouldSkip(delta),
                perf,
                reportDivergence,
                largeTransferScope?.createOnly,
            ),
        );
        const pending: Array<{ delta: FileDelta; preparation: PendingContentDownload }> = [];
        preparations.forEach((result, index) => {
            const delta = batch[index];
            if (result.status === "rejected") {
                failed.push(delta);
            } else if (result.value.kind === "deferred") {
                deferLocal(delta);
            } else if (result.value.kind === "download") {
                pending.push({ delta, preparation: result.value });
            }
        });
        // A conflict preservation copy can choose another incoming path. Keep
        // the existing order whenever any prepared write may create one.
        if (prioritizeNewest && pending.every(item => !item.preparation.preserveExisting)) newestFirst(pending);

        // Preparation can span UI turns and discover existing local files.
        // Replan untouched paths before asking for a larger network response.
        healthy &&= pending.length === batch.length && pending.every(item => !item.preparation.targetState.present) &&
            iosQueue(getHashTuning(), activeTuning)?.size === 0;
        // A tap may interrupt a batch of new files once. Release its owner before servicing
        // the selection so priority work can never wait on memory held by its caller.
        const shouldYieldToTap = (offset: number) => interruptible && pending.length - offset > 1 &&
            skipPaths?.incoming?.pending?.() && pending.every(item =>
                !item.preparation.targetState.present && item.delta.action === "added");
        interruptedByTap = !!shouldYieldToTap(0);
        if (interruptedByTap || (widened && !healthy)) {
            pacer?.reset();
            if (pending.length < batch.length) await checkpointAndReport(batch.length - pending.length);
            return pending.map(item => item.delta);
        }
        const prepared = measure ? performance.now() : 0;
        let fetched = 0, written = 0, echoed = 0, distinct = 0;
        let verificationStart = 0, paired = false;
        const applyLimit = healthy && pacer ? pacer.applyLimit(activeTuning.applyConcurrency) : Infinity;
        let remaining: FileDelta[] | undefined;
        let downloaded: PullObjects | undefined;
        try {
            if (pending.length > 0) {
                const verificationBytes = pending.reduce((peak, item) => Math.max(peak, item.preparation.verificationBytes), 0);
                try {
                    const endDownload = perf?.phase("download");
                    try {
                        downloaded = await getSmallContentBatch(
                            api,
                            pending.map(({ delta }) => delta.hash!),
                            perf, verificationBytes,
                        );
                    } finally {
                        endDownload?.();
                    }
                } catch {
                    // A page is the retry unit. Keep every path honest and let the
                    // existing one-pass recovery retry them independently below.
                    pacer?.reset();
                    failed.push(...pending.map(({ delta }) => delta));
                    await checkpointAndReport(batch.length);
                    return;
                }
                if (measure) fetched = performance.now();
                const afterEchoes: Array<{ delta: FileDelta; publish: (memory?: TransientWorkScope) => Promise<boolean> }> = [];
                const countedHashes = new Set<string>();
                // Finish in-flight writes, then yield after each new one while the mobile editor is busy.
                const editing = () => getHashTuning().runtime === "mobile" && skipPaths?.editing?.();
                let timely = true;
                for (let offset = 0; offset < pending.length;) {
                    // Re-read between windows so lag reductions and healthy
                    // probes take effect during this batch. Only admitted
                    // small-file buffers grant apply demand to the governor.
                    let tuning = getHashTuning();
                    let queue = healthy ? iosQueue(tuning, activeTuning) : undefined;
                    if (widened && timely && queue?.size === IOS_NORMAL_FILES) {
                        // The normal queue can fill before its first journal ack.
                        // Wait for a window of existing callbacks, never the full
                        // fence: an echo may need this download's memory.
                        let timer: ReturnType<typeof setTimeout>;
                        healthy = await Promise.race([
                            Promise.allSettled([...queue].slice(0, tuning.applyConcurrency)).then(() => true),
                            new Promise<boolean>(resolve => { timer = setTimeout(() => resolve(false), IOS_ECHO_PROGRESS_MS); }),
                        ]).finally(() => clearTimeout(timer));
                        tuning = getHashTuning();
                        queue = iosQueue(tuning, activeTuning);
                    }
                    const room = queue ? IOS_NORMAL_FILES - queue.size : 0;
                    const available = timely ? room : Math.min(room, IOS_NORMAL_FILES - offset);
                    healthy &&= available > 0;
                    interruptedByTap = !!shouldYieldToTap(offset);
                    if (interruptedByTap || (widened && !healthy)) {
                        healthy = false;
                        // Release before the real fence and retry only untouched paths.
                        remaining = pending.slice(offset).map(item => item.delta);
                        break;
                    }
                    const serial = verificationBytes || editing();
                    const left = pending.length - offset;
                    const demand = serial ? 1 : widened ? Math.min(left, available) : left;
                    const concurrency = Math.min(demand, tuning.applyConcurrency, applyLimit);
                    const window = pending.slice(offset, offset + concurrency);
                    perf?.setDemand({ apply: downloaded.memory ? demand : 0 });
                    const applied = await allSettledBounded(
                        window,
                        concurrency,
                        ({ delta, preparation }) => {
                            const canonicalHash = delta.hash!.toLowerCase();
                            const countTransferredBytes = !countedHashes.has(canonicalHash);
                            countedHashes.add(canonicalHash);
                            return finishContentDownload(
                                api,
                                io,
                                syncBase,
                                wasm,
                                delta,
                                stats,
                                preparation,
                                () => shouldSkip(delta),
                                perf,
                                downloaded!.objects.get(canonicalHash),
                                countTransferredBytes,
                                beforeHeavyBatch,
                                downloaded,
                                largeTransferScope,
                                action => registerWrite(delta, action),
                                publish => afterEchoes.push({ delta, publish }),
                                reportDivergence,
                            );
                        },
                    );
                    applied.forEach((result, index) => {
                        if (result.status === "rejected") {
                            if (io.hasInterruptedRemoval?.()) throw result.reason;
                            failed.push(window[index].delta);
                        } else if (!result.value) deferLocal(window[index].delta);
                    });
                    await (afterApplyWindow ?? beforeHeavyBatch)?.();
                    offset += window.length;
                    // A late host event is invisible in the live queue. Fall back
                    // at the ordinary boundary on missing or duplicate events.
                    if (healthy && queue && echoArrived) {
                        timely &&= queue.size <= IOS_NORMAL_FILES - room + window.length &&
                            window.every(item => echoArrived(item.delta.path));
                    }
                }
                healthy &&= timely;
                const observedEchoes = healthy;
                distinct = countedHashes.size;
                // Every native write has settled. Drop downloaded buffers and
                // their global reservation before draining all echoes: echo
                // verification needs its own reservation from that same pool.
                // The post-fence reads below reacquire their own bounded owner.
                perf?.setDemand({ apply: 0 });
                downloaded.release();
                downloaded = undefined;
                let lastProgress = healthy ? performance.now() : 0;
                written = lastProgress;
                const markProgress = () => {
                    const now = performance.now();
                    healthy &&= now - lastProgress <= IOS_ECHO_PROGRESS_MS;
                    lastProgress = now;
                };
                if (healthy) {
                    // A serial adapter can take several windows to drain 64 callbacks.
                    let n = 0;
                    for (const work of iosQueue(getHashTuning(), activeTuning) ?? []) {
                        if (++n % activeTuning.applyConcurrency === 0) void work.then(markProgress, markProgress);
                    }
                }
                if (afterApplyWindow) await beforeHeavyBatch?.();
                if (healthy) markProgress();
                echoed = lastProgress;
                const independentCreates = afterEchoes.length > 1 &&
                    (getHashTuning().readConcurrency > 1 || (verificationProbe && measure && observedEchoes)) &&
                    pending.every(item => !item.preparation.targetState.present) &&
                    (prioritizeNewest || widened || independentUpsertPage(batch));
                // Only an empty fence and independent tiny creates qualify. A
                // slow echo drain still vetoes larger batches as before.
                if (verificationProbe && measure && independentCreates && observedEchoes && !remaining &&
                    !failed.length && !locallyDeferred.length && !skipPaths?.incoming?.pending?.() &&
                    distinct === batch.length && afterEchoes.length === batch.length &&
                    activeTuning.readConcurrency === 1 && iosQueue(getHashTuning(), activeTuning)?.size === 0) {
                    verificationStart = performance.now();
                    paired = verificationProbe.canPair(batch.length);
                }
                for (let index = 0; index < afterEchoes.length;) {
                    // Bound post-fence verification turns as well as writes.
                    if (index > 0 && (editing() || index % Math.max(1, getHashTuning().applyConcurrency) === 0)) {
                        await afterApplyWindow?.();
                    }
                    const { delta } = afterEchoes[index];
                    const workBytes = Math.max(256 * 1024, smallVerificationBytes(delta.size ?? 0));
                    if (paired && (!verificationProbe?.canPair(batch.length) || failed.length || locallyDeferred.length ||
                        skipPaths?.incoming?.pending?.() || iosQueue(getHashTuning(), activeTuning)?.size !== 0)) {
                        paired = false;
                        verificationStart = 0;
                    }
                    // Overlap independent reads within one ordinary reservation. Stop at
                    // the next cooperation boundary, including after a governor reduction.
                    let end = index + 1;
                    if (independentCreates && !editing() && tinyAddition(delta)) {
                        const { readConcurrency, applyConcurrency } = getHashTuning();
                        const slots = Math.min(paired ? 2 : readConcurrency, applyLimit, applyConcurrency - index % applyConcurrency,
                            Math.floor(workBytes / smallVerificationBytes(IOS_TINY_BYTES)));
                        while (end < afterEchoes.length && end - index < slots && tinyAddition(afterEchoes[end].delta)) end++;
                    }
                    const window = afterEchoes.slice(index, end);
                    index = end;
                    // Fail closed rather than wait indefinitely if another
                    // task occupies the pool after the echo fence. All batch
                    // inputs here are smaller than CHUNK_THRESHOLD.
                    let verification: TransientWorkScope;
                    try {
                        verification = await reserveTransientScope({ ownerBytes: 0, workBytes }, { wait: false });
                    } catch { window.forEach(item => deferLocal(item.delta)); continue; }
                    const claims: Array<((published: boolean) => Promise<void>) | undefined> = [];
                    let results: PromiseSettledResult<boolean>[];
                    try {
                        results = await Promise.allSettled(window.map(async ({ delta, publish }, i) => {
                            if (skipPaths?.claimEchoCreate && tinyAddition(delta)) {
                                const settle = skipPaths.claimEchoCreate(delta.path, delta.hash!);
                                if (settle) claims[i] = settle;
                            }
                            return publish(verification);
                        }));
                    } finally { verification.close(); }
                    // Drain every claim, even if a sibling's settlement fails. Callbacks
                    // can need the same pool, so run them only after closing the owner.
                    if (claims.length) {
                        const settled = await Promise.allSettled(claims.map(async (settle, i) => {
                            const result = results[i];
                            await settle?.(result.status === "fulfilled" && result.value);
                        }));
                        for (const result of settled) if (result.status === "rejected") throw result.reason;
                    }
                    results.forEach((result, i) => {
                        if (result.status === "rejected") failed.push(window[i].delta);
                        else if (!result.value) deferLocal(window[i].delta);
                    });
                }
                // A late event may have started during post-write verification.
                if (!timely || wideningStopped) await beforeHeavyBatch?.();
            }
            const settled = batch.length - (remaining?.length ?? 0);
            const verified = measure ? performance.now() : 0;
            if (settled) await checkpointAndReport(settled);
            if (verificationStart && !failed.length && !locallyDeferred.length &&
                !skipPaths?.incoming?.pending?.() && iosQueue(getHashTuning(), activeTuning)?.size === 0) {
                verificationProbe?.observe(settled, paired, verified - verificationStart, performance.now() - begin);
            } else verificationProbe?.reset();
            if (healthy && !remaining && !failed.length && !locallyDeferred.length &&
                iosQueue(getHashTuning(), activeTuning)?.size === 0) {
                if (pacer) {
                    // A deduplicated download or a priority tap changes the comparison.
                    if (distinct !== settled || skipPaths?.incoming?.pending?.()) pacer.reset();
                    else pacer.observe(settled, activeTuning.applyConcurrency, {
                        prepare: prepared - begin, download: fetched - prepared, write: written - fetched,
                        echo: echoed - written, verify: verified - echoed, checkpoint: performance.now() - verified,
                    });
                }
                if (!pacer || pacer.allowWide) widenNext = activeTuning;
            } else pacer?.reset();
            return remaining;
        } finally {
            perf?.setDemand({ apply: 0 });
            // allSettledBounded drains every native sibling before this owner
            // is closed, including when one apply fails or a local edit wins.
            downloaded?.release();
        }
    };

    // Small files retain bounded parallelism. Large files run strictly one at
    // a time: six simultaneous encrypted/chunked transfers were enough to
    // exceed the practical Jetsam limit on older 2 GB iPads.
    const smallDownloads: FileDelta[] = [];
    const largeDownloads: FileDelta[] = [];
    for (const group of [modifications, additions]) {
        for (const delta of group) {
            ((delta.size ?? 0) < CHUNK_THRESHOLD ? smallDownloads : largeDownloads).push(delta);
        }
    }
    const desktop = smallDownloads.length > 0 &&
        io.getAbsolutePath(smallDownloads[0].path) !== null;
    const sizeOf = (delta: FileDelta) => delta.size ?? 0;
    const smallBatches = adaptiveBatches(
        smallDownloads,
        sizeOf,
        () => {
            const limits = downloadBatchLimits(desktop);
            if (widenNext && iosQueue(getHashTuning(), widenNext)?.size === 0 &&
                smallDownloads.length - processed > IOS_NORMAL_FILES &&
                smallDownloads.slice(processed, processed + IOS_TINY_FILES).every(tinyAddition)) {
                limits.maxFiles = IOS_TINY_FILES;
            } else {
                widenNext = undefined;
            }
            return limits;
        },
    );
    for (const batch of smallBatches) {
        await beforeHeavyBatch?.();
        if (serveIncoming) await serveIncoming();
        const remaining = await applySmallBatch(batch, !!serveIncoming);
        if (remaining) {
            // A user interruption doesn't signal resource pressure. Never
            // interrupt the retried suffix again before making progress.
            if (!interruptedByTap) wideningStopped = true;
            for (const tail of adaptiveBatches(remaining, sizeOf, () => downloadBatchLimits(desktop))) {
                await beforeHeavyBatch?.();
                if (serveIncoming) await serveIncoming();
                await applySmallBatch(tail);
            }
        }
    }
    for (const delta of largeDownloads) {
        await beforeHeavyBatch?.();
        if (serveIncoming) await serveIncoming();
        let applied: boolean | undefined;
        try { applied = await applyOne(delta); }
        catch (error) {
            if (io.hasInterruptedRemoval?.()) throw error;
            failed.push(delta);
        }
        if (applied === false) deferLocal(delta);
        await checkpointAndReport(1);
    }

    // One retry pass — most failures are transient. A file that STILL fails is
    // deferred and excluded from rebase. Native writes can fail after modifying
    // disk. Recheck the target on retry and respect unfinished move records.
    const unfetched: FileDelta[] = [];
    if (failed.length > 0) {
        console.warn(`[obsetync] pull: ${failed.length} file(s) failed first pass — retrying once`);
        for (const delta of failed) {
            try {
                await beforeHeavyBatch?.();
                const applied = await applyOne(delta);
                if (!applied) {
                    deferLocal(delta);
                    continue;
                }
                const endCheckpoint = perf?.phase("checkpoint");
                try {
                    await syncBase.checkpoint();
                } finally {
                    endCheckpoint?.();
                }
            } catch (e) {
                if (io.hasInterruptedRemoval?.()) throw e;
                unfetched.push(delta);
                console.warn(`[obsetync] pull: deferring ${delta.path}: ${String((e as any)?.message ?? e)}`);
            }
        }
        report(unfetched.length);
        if (unfetched.length > 0) {
            console.error(
                `[obsetync] pull: ${unfetched.length} file(s) could not be fetched — deferred to ` +
                `next pull: ${unfetched.slice(0, 5).map((d) => d.path).join(", ")}` +
                `${unfetched.length > 5 ? ", …" : ""}`
            );
        }
    }

    if (contentCount > 0) {
        const deferredTotal = locallyDeferred.length + unfetched.length;
        console.log(
            `[obsetync] applyDeltas: ${stats.localHit} local-hash-hit, ${stats.downloaded} downloaded, ` +
            `${deferredTotal} deferred — ` +
            `${fmtBytes(stats.bytesSkipped)} saved, ${fmtBytes(stats.bytesDownloaded)} transferred`
        );
    }
    return {
        deferred: locallyDeferred.concat(unfetched),
        downloaded: stats.downloaded,
    localDeferredCount: localChanges.size,
    unverifiedCount: locallyDeferred.length - localChanges.size,
        bytesDownloaded: stats.bytesDownloaded,
        capacityError,
    };
}

/** Human-readable byte count for progress messages. */
function fmtBytes(n: number): string {
    if (n >= 1_048_576) return `${(n / 1_048_576).toFixed(1)} MB`;
    if (n >= 1024) return `${(n / 1024).toFixed(0)} KB`;
    return `${n} B`;
}

type ContentPreparation =
    | { kind: "applied" }
    | { kind: "deferred" }
    | PendingContentDownload;

interface PendingContentDownload {
    kind: "download";
    verificationBytes: number;
    size: number;
    preserveExisting: boolean;
    targetState: LargeTransferTargetState;
    targetHash: string | null;
}

export interface LargeTransferTargetState {
    present: boolean;
    size: number;
    mtime: number;
}

function targetState(stat: Awaited<ReturnType<PlatformIO["stat"]>>): LargeTransferTargetState {
    return stat
        ? { present: true, size: stat.size, mtime: stat.mtime }
        : { present: false, size: 0, mtime: 0 };
}

function largeTransferFileGeneration(wasm: WasmModule, delta: FileDelta): string {
    return wasm.wasm_hash(new TextEncoder().encode(JSON.stringify({
        action: delta.action,
        hash: delta.hash?.toLowerCase() ?? null,
        size: delta.size ?? 0,
        mtime: delta.mtime_ms ?? null,
    }))).toLowerCase();
}

/** Resolve the two zero-network tiers first. This separation lets a large
 *  delta set collect only genuine misses into bounded bulk download pages. */
async function prepareContentDelta(
    io: PlatformIO,
    syncBase: ObsetyncSyncBase,
    wasm: WasmModule | null,
    delta: FileDelta,
    stats: ApplyStats,
    shouldDefer?: () => boolean,
    perf?: PerfOperation,
    reportDivergence?: (path: string, value: { hash: string; stat: { mtime: number; size: number } }) => Promise<void>,
    createOnly = false,
): Promise<ContentPreparation> {
    if (!delta.hash) {
        perf?.increment({ filesCompleted: 1 });
        return { kind: "applied" };
    }
    if (shouldDefer?.()) return { kind: "deferred" };

    const size = delta.size ?? 0;
    const stat = await io.stat(delta.path);
    if (stat && createOnly) return { kind: "deferred" };
    let targetHash: string | null = null;
    let preserveExisting = false;
    if (stat) {
        const verified = await verifiedDiskHash(io, wasm, delta.path, perf, undefined, stat);
        if (!verified || !sameTargetState(targetState(stat), targetState(verified.stat))) {
            if (verified) await reportDivergence?.(delta.path, verified);
            return { kind: "deferred" };
        }
        if (shouldDefer?.()) return { kind: "deferred" };
        targetHash = verified.hash;
        const base = syncBase.getEntry(delta.path);
        if (targetHash === delta.hash.toLowerCase()) {
            if (!base || base.hash.toLowerCase() !== targetHash || base.mtime !== verified.stat.mtime ||
                base.size !== verified.stat.size ||
                (delta.mtime_ms !== undefined && syncBase.getTreeMtime(delta.path) !== delta.mtime_ms)) {
                syncBase.setEntry(delta.path, delta.hash, verified.stat.mtime, verified.stat.size, delta.mtime_ms);
            }
            stats.localHit++;
            stats.bytesSkipped += size || verified.stat.size;
            perf?.increment({ filesCompleted: 1 });
            stats.activity?.advance(0, delta.path);
            return { kind: "applied" };
        }
        preserveExisting = !base || targetHash !== base.hash.toLowerCase();
    }
    if (shouldDefer?.()) return { kind: "deferred" };
    // A small replacement can require a second, whole-file read of a large mobile original.
    const verificationBytes = size < CHUNK_THRESHOLD && stat && stat.size >= CHUNK_THRESHOLD &&
        !io.getAbsolutePath(delta.path) && io.mobileRangeCapability?.().state !== "qualified"
        ? estimateHashSourceWorkset(stat.size, getHashTuning().maxFeedBytes) : 0;
    return { kind: "download", verificationBytes, size, preserveExisting, targetState: targetState(stat), targetHash };
}

async function finishContentDownload(
    api: ObsetyncApi,
    io: PlatformIO,
    syncBase: ObsetyncSyncBase,
    wasm: WasmModule | null,
    delta: FileDelta,
    stats: ApplyStats,
    preparation: PendingContentDownload,
    shouldDefer?: () => boolean,
    perf?: PerfOperation,
    prefetchedSmallData?: Uint8Array,
    countTransferredBytes = true,
    beforeHeavyBatch?: () => Promise<void>,
    prefetchedObjects?: PullObjects,
    largeTransferScope?: PullLargeTransferScope,
    beforeWrite?: (action?: "upsert" | "delete") => void,
    publishAfterEchoes?: (publish: (memory?: TransientWorkScope) => Promise<boolean>) => void,
    reportDivergence?: (path: string, value: { hash: string; stat: { mtime: number; size: number } }) => Promise<void>,
): Promise<boolean> {
    if (!delta.hash) return true;
    const { size, preserveExisting } = preparation;
    const targetMatches = async (staged?: string): Promise<boolean> => {
        if (staged !== undefined) {
            // A move may change timestamps. Check the bytes the host actually moved.
            const held = await verifiedDiskHash(io, wasm, staged, perf, prefetchedObjects?.memory);
            return !!held && held.hash === preparation.targetHash && !shouldDefer?.();
        }
        const stat = await io.stat(delta.path);
        if (!sameTargetState(targetState(stat), preparation.targetState)) {
            if (stat) {
                const changed = await verifiedDiskHash(io, wasm, delta.path, perf, prefetchedObjects?.memory, stat);
                if (changed) await reportDivergence?.(delta.path, changed);
            }
            return false;
        }
        if (!stat) return !shouldDefer?.();
        const verified = await verifiedDiskHash(io, wasm, delta.path, perf, prefetchedObjects?.memory, stat);
        if (verified && verified.hash !== preparation.targetHash) await reportDivergence?.(delta.path, verified);
        return !!verified && verified.hash === preparation.targetHash && !shouldDefer?.();
    };

    // --- Tier 3: actual download from server -----------------------------
    if (shouldDefer?.()) return false;
    if (size < CHUNK_THRESHOLD && !prefetchedObjects) {
        // Preparation/local hashing has already settled before admission. Do
        // not start a second global reservation beneath an owned download.
        const endDownload = perf?.phase("download");
        let owned: PullObjects;
        try { owned = await getSmallContentBatch(api, [delta.hash], perf, preparation.verificationBytes); }
        finally { endDownload?.(); }
        try {
            const applied = await finishContentDownload(
                api, io, syncBase, wasm, delta, stats, preparation, shouldDefer,
                perf, owned.objects.get(delta.hash.toLowerCase()), countTransferredBytes,
                beforeHeavyBatch, owned, largeTransferScope,
                beforeWrite, undefined, reportDivergence,
            );
            if (applied) {
                const endCheckpoint = perf?.phase("checkpoint");
                try { await syncBase.checkpoint(); }
                finally { endCheckpoint?.(); }
            }
            return applied;
        } finally { owned.release(); }
    }
    if (size >= CHUNK_THRESHOLD) {
        try {
            await applyLargeFile(
                api,
                io,
                delta.path,
                delta.hash,
                size,
                wasm,
                shouldDefer,
                preserveExisting,
                perf,
                beforeHeavyBatch,
                largeTransferScope && {
                    ...largeTransferScope,
                    fileGeneration: largeTransferFileGeneration(wasm!, delta),
                    targetState: preparation.targetState,
                },
                beforeWrite,
                targetMatches,
                stats.activity,
            );
        } catch (error) {
            if (!(error instanceof LocalEditDuringPull)) throw error;
            if (!shouldDefer?.()) await targetMatches();
            return false;
        }
    } else {
        const data = prefetchedSmallData;
        if (!data) throw new Error("small-file content missing from download batch");
        if (!await targetMatches()) return false;
        const old = preparation.targetState;
        // Only ask the host to read text when both sides fit in a bounded window.
        const text = old.present && !preserveExisting && io.processText &&
            /\.(md|txt|canvas|json|css)$/i.test(delta.path) && old.size <= 65536 && data.length <= 65536;
        const workBytes = text ? 6 * old.size + 4 * data.length : 3 * data.length;
        const applied = await runPullWork(prefetchedObjects?.memory, workBytes + 64 * 1024, async () => {
            const endHash = perf?.phase("hash");
            let actualHash: string | null = null;
            try {
                actualHash = wasm ? wasm.wasm_hash(data).toLowerCase() : null;
            } finally {
                endHash?.();
            }
            if (!actualHash || actualHash !== delta.hash!.toLowerCase()) {
                throw new Error(`small-file content hash mismatch for ${delta.path}`);
            }
            if (shouldDefer?.()) return false;
            if (text) {
                let next: string | undefined;
                try { next = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(data); }
                catch { /* Binary data with a text extension uses the recoverable path. */ }
                if (next !== undefined) {
                    let cancelWrite: (() => void) | undefined;
                    try {
                        await io.processText!(delta.path, current => {
                            if (shouldDefer?.() || current.length > old.size) throw new LocalEditDuringPull();
                            const bytes = new TextEncoder().encode(current);
                            if (bytes.length !== old.size || wasm!.wasm_hash(bytes).toLowerCase() !== preparation.targetHash) {
                                throw new LocalEditDuringPull();
                            }
                            cancelWrite = callBeforeWrite(beforeWrite);
                            return next;
                        }, perf);
                    } catch (error) { cancelWrite?.(); throw error; }
                    return true;
                }
            }
            return "exclusive" as const;
        }).then(async decision => {
            if (decision !== "exclusive") return decision;
            if (!io.createFileExclusive) return false;
            // Verification of the isolated original needs its own work lease.
            await publishExclusive(io, delta.path, old.present, preserveExisting, shouldDefer, beforeWrite,
                guard => runPullWork(prefetchedObjects?.memory, 3 * data.length + 64 * 1024,
                    () => io.createFileExclusive!(delta.path, data, perf, guard)), targetMatches);
            return true;
        }).catch(async error => {
            if (!(error instanceof LocalEditDuringPull)) throw error;
            // Rechecking under the previous work lease could wait on itself.
            if (!shouldDefer?.()) await targetMatches();
            return false;
        });
        if (!applied) return false;
    }
    const postStat = await io.stat(delta.path);
    if (!postStat || (delta.size != null && postStat.size !== delta.size)) return false;
    if (countTransferredBytes) {
        stats.bytesDownloaded += size;
        if (size < CHUNK_THRESHOLD) perf?.increment({ bytesTransferred: size });
    }
    const hash = delta.hash;
    const publish = async (memory?: TransientWorkScope): Promise<boolean> => {
        if (shouldDefer?.()) return false;
        const verified = await verifiedDiskHash(io, wasm, delta.path, perf, memory, postStat);
        if (shouldDefer?.()) return false;
        if (verified && (verified.hash !== hash.toLowerCase() ||
            !sameTargetState(targetState(verified.stat), targetState(postStat)))) {
            if (verified.hash !== hash.toLowerCase()) await reportDivergence?.(delta.path, verified);
            return false;
        }
        if (!verified) return false;
        syncBase.setEntry(
            delta.path,
            hash,
            postStat.mtime,
            postStat.size,
            delta.mtime_ms,
        );
        stats.downloaded++;
        perf?.increment({ filesCompleted: 1 });
        stats.activity?.advance(countTransferredBytes ? size : 0, delta.path);
        return true;
    };
    // The adapter may deliver a local edit or an echo after stat returns.
    // Check every batched write after the shared fence, just before checkpoint.
    if (publishAfterEchoes && beforeHeavyBatch) {
        publishAfterEchoes(publish);
        // The deferred closure must not retain downloaded plaintext or its
        // scope after the batch releases them at the echo fence.
        prefetchedSmallData = undefined;
        prefetchedObjects = undefined;
        return true;
    }
    if (shouldDefer?.()) await beforeHeavyBatch?.();
    return publish(prefetchedObjects?.memory);
}

async function applyContentDelta(
    api: ObsetyncApi,
    io: PlatformIO,
    syncBase: ObsetyncSyncBase,
    wasm: WasmModule | null,
    delta: FileDelta,
    stats: ApplyStats,
    shouldDefer?: () => boolean,
    perf?: PerfOperation,
    beforeHeavyBatch?: () => Promise<void>,
    largeTransferScope?: PullLargeTransferScope,
    beforeWrite?: (action?: "upsert" | "delete") => void,
    reportDivergence?: (path: string, value: { hash: string; stat: { mtime: number; size: number } }) => Promise<void>,
): Promise<boolean> {
    const preparation = await prepareContentDelta(
        io,
        syncBase,
        wasm,
        delta,
        stats,
        shouldDefer,
        perf,
        reportDivergence,
        largeTransferScope?.createOnly,
    );
    if (preparation.kind === "applied") return true;
    if (preparation.kind === "deferred") return false;
    return finishContentDownload(
        api,
        io,
        syncBase,
        wasm,
        delta,
        stats,
        preparation,
        shouldDefer,
        perf,
        undefined,
        true,
        beforeHeavyBatch,
        undefined,
        largeTransferScope,
        beforeWrite,
        undefined,
        reportDivergence,
    );
}

async function getSmallContentBatch(
    api: ObsetyncApi,
    hashes: readonly string[],
    perf: PerfOperation | undefined,
    verificationBytes: number,
): Promise<PullObjects> {
    return getPullObjects(api, BulkObjectKind.Content, hashes, (hash) => api.getContent(hash, perf), perf, verificationBytes);
}

interface PullObjects {
    objects: Map<string, Uint8Array>;
    /** Missing only on explicit old embedding/pure mock compatibility paths. */
    memory?: TransientWorkScope;
    release(): void;
}

async function runPullWork<T>(memory: TransientWorkScope | undefined, bytes: number,
    work: () => T | Promise<T>): Promise<T> {
    return memory ? memory.run(bytes, work) : work();
}

async function getPullObjects(
    api: ObsetyncApi,
    kind: BulkObjectKind,
    hashes: readonly string[],
    legacySingle: (hash: string) => Promise<Uint8Array>,
    perf?: PerfOperation,
    verificationBytes = 0,
): Promise<PullObjects> {
    if (typeof api.getObjectsOwned === "function") return api.getObjectsOwned(kind, hashes, perf, undefined, verificationBytes);
    // Production always takes the owned API above. Old embeddings and pure
    // fixtures have no reservation: do not invent one after their allocation.
    if (typeof api.getObjects === "function") {
        const objects = await api.getObjects(kind, hashes, perf);
        return { objects, release() { objects.clear(); } };
    }
    const objects = new Map<string, Uint8Array>();
    // Compatibility still drains every native read on failure.
    const results = await allSettledBounded([...new Set(hashes.map((hash) => hash.toLowerCase()))],
        getHashTuning().networkConcurrency, async (hash) => { objects.set(hash, await legacySingle(hash)); });
    const rejected = results.find((result) => result.status === "rejected");
    if (rejected?.status === "rejected") throw rejected.reason;
    return { objects, release() { objects.clear(); } };
}

class LocalEditDuringPull extends Error {}

interface RenameTransferCheckpoint {
    version: 1;
    oldPath: string;
    targetPath: string;
    fileHash: string;
    size: number;
}

function renameCheckpointPath(
    wasm: WasmModule | null,
    oldPath: string,
    targetPath: string,
    fileHash: string,
): string | null {
    if (!wasm) return null;
    try {
        const identity = new TextEncoder().encode(`${oldPath}\0${targetPath}`);
        const pathHash = wasm.wasm_hash(identity).slice(0, 16).toLowerCase();
        if (!/^[0-9a-f]{16}$/.test(pathHash)) return null;
        const address = /^[0-9a-f]{64}$/i.test(fileHash)
            ? fileHash.slice(0, 16).toLowerCase()
            : wasm.wasm_hash(new TextEncoder().encode(fileHash)).slice(0, 16).toLowerCase();
        if (!/^[0-9a-f]{16}$/.test(address)) return null;
        return `${TRANSFER_DIR}/${address}-${pathHash}.rename.json`;
    } catch {
        return null;
    }
}

async function writeRenameCheckpoint(
    io: PlatformIO,
    path: string,
    checkpoint: RenameTransferCheckpoint,
): Promise<void> {
    if (!io.createFileExclusive) throw new Error("exclusive rename checkpoint creation unavailable");
    const bytes = new TextEncoder().encode(JSON.stringify(checkpoint));
    if (bytes.length > STAGING_CHECKPOINT_MAX_BYTES) throw new Error("rename checkpoint exceeds limit");
    await io.createFileExclusive(path, bytes);
}

async function readRenameCheckpoint(io: PlatformIO, path: string): Promise<RenameTransferCheckpoint | null> {
    try {
        const stat = await io.stat(path);
        if (!stat || stat.size < 1 || stat.size > STAGING_CHECKPOINT_MAX_BYTES) return null;
        const bytes = await io.readFile(path);
        if (bytes.byteLength !== stat.size) return null;
        const value: unknown = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
        if (!value || typeof value !== "object" || Array.isArray(value)) return null;
        const row = value as Record<string, unknown>;
        if (Object.keys(row).sort().join() !== "fileHash,oldPath,size,targetPath,version" || row.version !== 1 ||
            typeof row.oldPath !== "string" || typeof row.targetPath !== "string" ||
            typeof row.fileHash !== "string" || !/^[0-9a-f]{64}$/.test(row.fileHash) ||
            !Number.isSafeInteger(row.size) || (row.size as number) < 0) return null;
        return row as unknown as RenameTransferCheckpoint;
    } catch { return null; }
}

export interface LargeTransferResumeScope extends PullLargeTransferScope {
    /** Remote per-file generation derived from action/hash/size/mtime. */
    fileGeneration: string;
    /** Local target generation captured before network work began. */
    targetState: LargeTransferTargetState;
}

interface LargeTransferCheckpoint extends LargeTransferResumeScope {
    version: 2;
    targetPath: string;
    fileHash: string;
    manifestGeneration: string;
    totalSize: number;
    nextChunk: number;
    bytesWritten: number;
    /** Written only after every chunk was verified and, for a fresh transfer,
     * the independently assembled whole-file hash also matched. */
    completedHash?: string;
}

interface StagingReservation {
    io: PlatformIO;
    targetPath: string;
    stagingPath: string;
    checkpointPath: string;
    plannedBytes: number;
}

interface StagingLease {
    release(): void;
}

const activeStagingReservations = new Set<StagingReservation>();
let stagingQuotaTail = Promise.resolve();
let stagingQuotaWaiters = 0;

async function withStagingQuotaLock<T>(work: () => Promise<T>): Promise<T> {
    if (stagingQuotaWaiters >= STAGING_QUOTA_WAITERS) {
        throw new LargeTransferStagingQuotaError("staging quota admission queue is full");
    }
    stagingQuotaWaiters++;
    const previous = stagingQuotaTail;
    let releaseTurn!: () => void;
    stagingQuotaTail = new Promise<void>((resolve) => { releaseTurn = resolve; });
    await previous;
    try {
        return await work();
    } finally {
        stagingQuotaWaiters--;
        releaseTurn();
    }
}

/** Reject manifests that could overlap, leave holes, overrun allocations, or
 *  point at a different content address. Returned values are safe JS ints. */
export function validateManifest(
    value: unknown,
    expectedHash: string,
    expectedSize?: number,
): FileManifest {
    const manifest = value as Partial<FileManifest> | null;
    if (!manifest || typeof manifest !== "object") throw new Error("invalid large-file manifest");
    const canonicalHash = expectedHash.toLowerCase();
    if (!/^[0-9a-f]{64}$/.test(canonicalHash) || manifest.file_hash?.toLowerCase() !== canonicalHash) {
        throw new Error("large-file manifest hash mismatch");
    }
    if (!Number.isSafeInteger(manifest.total_size) || manifest.total_size! < 0) {
        throw new Error("invalid large-file total size");
    }
    if (expectedSize !== undefined && expectedSize > 0 && manifest.total_size !== expectedSize) {
        throw new Error("large-file manifest size disagrees with tree entry");
    }
    if (!Array.isArray(manifest.chunks) || manifest.chunks.length > 1_000_000) {
        throw new Error("invalid large-file chunk list");
    }

    let expectedOffset = 0;
    for (const chunk of manifest.chunks) {
        if (
            !chunk ||
            typeof chunk.hash !== "string" ||
            !/^[0-9a-f]{64}$/i.test(chunk.hash) ||
            !Number.isSafeInteger(chunk.offset) ||
            !Number.isSafeInteger(chunk.size) ||
            chunk.offset !== expectedOffset ||
            chunk.size <= 0 ||
            chunk.size > MAX_CONTENT_CHUNK
        ) {
            throw new Error("invalid large-file chunk layout");
        }
        expectedOffset += chunk.size;
        if (!Number.isSafeInteger(expectedOffset) || expectedOffset > manifest.total_size!) {
            throw new Error("large-file chunk layout exceeds total size");
        }
    }
    if (expectedOffset !== manifest.total_size) {
        throw new Error("large-file chunk layout does not cover the file");
    }
    return manifest as FileManifest;
}

/** Bind restart state to the exact validated chunk layout without building a
 * second manifest-sized JSON/string buffer. */
async function largeManifestGeneration(
    wasm: WasmModule,
    manifest: FileManifest,
    perf?: PerfOperation,
    shouldAbort?: () => boolean,
): Promise<string> {
    const encoder = new TextEncoder();
    const hasher = new wasm.Hasher();
    const endHash = perf?.phase("hash");
    try {
        hasher.update(encoder.encode(`large-manifest-v1\n${manifest.file_hash.toLowerCase()}\n${manifest.total_size}\n`));
        for (let index = 0; index < manifest.chunks.length; index++) {
            if (shouldAbort?.()) throw new LocalEditDuringPull();
            const chunk = manifest.chunks[index];
            hasher.update(encoder.encode(`${chunk.hash.toLowerCase()}\n${chunk.offset}\n${chunk.size}\n`));
            if ((index + 1) % 256 === 0) await yieldWork({ perf });
        }
        const generation = hasher.finalize().toLowerCase();
        if (!/^[0-9a-f]{64}$/.test(generation)) {
            throw new Error("invalid large-file manifest generation");
        }
        return generation;
    } finally {
        try { hasher.free(); }
        finally { endHash?.(); }
    }
}

async function getManifestForPull(
    api: ObsetyncApi,
    hash: string,
    expectedSize: number,
    perf?: PerfOperation,
): Promise<FileManifest> {
    if (typeof api.getObjectsOwned !== "function" && typeof api.getObjects !== "function") {
        return validateManifest(await api.getManifest(hash, perf), hash, expectedSize);
    }
    const owned = await getPullObjects(api, BulkObjectKind.Manifest, [hash],
        async () => { throw new Error("manifest bulk API unavailable"); }, perf);
    try {
        const bytes = owned.objects.get(hash.toLowerCase());
        if (!bytes) throw new Error("manifest missing from download batch");
        return await runPullWork(owned.memory, 4 * bytes.byteLength + 64 * 1024, () => {
            let manifest: unknown;
            try { manifest = JSON.parse(new TextDecoder().decode(bytes)); }
            catch { throw new Error("manifest is not valid JSON"); }
            // Covers retained bytes and decode work through validation. The
            // returned metadata graph is not claimed as byte-buffer accounting.
            return validateManifest(manifest, hash, expectedSize);
        });
    } finally { owned.release(); }
}

async function getContentChunkBatch(
    api: ObsetyncApi,
    hashes: readonly string[],
    perf?: PerfOperation,
): Promise<PullObjects> {
    return getPullObjects(api, BulkObjectKind.ContentChunk, hashes,
        (hash) => api.getContentChunk(hash, perf), perf);
}

/** Download a large file into an internal staging file. Each chunk is
 *  length/hash checked, appended, and durably checkpointed before proceeding;
 *  an iOS process kill resumes at the next chunk instead of starting over. */
export async function applyLargeFile(
    api: ObsetyncApi,
    io: PlatformIO,
    path: string,
    hash: string,
    expectedSize: number,
    wasm: WasmModule | null,
    shouldAbort?: () => boolean,
    preserveExisting = false,
    perf?: PerfOperation,
    beforeHeavyBatch?: () => Promise<void>,
    resumeScope?: LargeTransferResumeScope,
    beforeWrite?: (action?: "upsert" | "delete") => void,
    verifyTarget?: (staged?: string) => Promise<boolean>,
    activity?: LiveActivityRun,
): Promise<void> {
    if (shouldAbort?.()) throw new LocalEditDuringPull();
    if (!wasm) throw new Error("WASM hash verifier unavailable for large file");
    const currentTargetState = targetState(await io.stat(path));
    const effectiveScope: LargeTransferResumeScope = resumeScope
        ? { ...resumeScope, targetState: { ...resumeScope.targetState } }
        : { vaultId: "legacy", rootScope: hash.toLowerCase(), fileGeneration: hash.toLowerCase(),
            targetState: currentTargetState };
    if (!sameTargetState(currentTargetState, effectiveScope.targetState)) {
        throw new LocalEditDuringPull();
    }
    validateLargeTransferScope(effectiveScope);
    const endManifestDownload = perf?.phase("download");
    let manifest: FileManifest;
    try {
        manifest = await getManifestForPull(api, hash, expectedSize, perf);
    } finally {
        endManifestDownload?.();
    }
    const manifestGeneration = await largeManifestGeneration(wasm, manifest, perf, shouldAbort);
    const endPathHash = perf?.phase("hash");
    let pathHash: string;
    try {
        pathHash = wasm.wasm_hash(new TextEncoder().encode(path)).slice(0, 16).toLowerCase();
        if (!/^[0-9a-f]{16}$/.test(pathHash)) {
            throw new Error("invalid large-transfer path generation");
        }
    } finally {
        endPathHash?.();
    }
    const transferKey = `${hash.toLowerCase()}-${pathHash}`;
    const stagingPath = `${TRANSFER_DIR}/${transferKey}.part`;
    const checkpointPath = `${TRANSFER_DIR}/${transferKey}.checkpoint.json`;

    let checkpoint = await readLargeCheckpoint(io, checkpointPath);
    const checkpointStat = await io.stat(checkpointPath);
    const expectedBytes = (nextChunk: number): number =>
        nextChunk === manifest.chunks.length
            ? manifest.total_size
            : manifest.chunks[nextChunk]?.offset ?? -1;
    const stagingStat = await io.stat(stagingPath);
    const resumable =
        checkpoint?.version === 2 &&
        checkpoint.targetPath === path &&
        checkpoint.fileHash === hash.toLowerCase() &&
        checkpoint.manifestGeneration === manifestGeneration &&
        checkpoint.totalSize === manifest.total_size &&
        checkpoint.vaultId === effectiveScope.vaultId &&
        checkpoint.rootScope === effectiveScope.rootScope &&
        checkpoint.fileGeneration === effectiveScope.fileGeneration &&
        sameTargetState(checkpoint.targetState, effectiveScope.targetState) &&
        Number.isInteger(checkpoint.nextChunk) &&
        checkpoint.nextChunk >= 0 &&
        checkpoint.nextChunk <= manifest.chunks.length &&
        checkpoint.bytesWritten === expectedBytes(checkpoint.nextChunk) &&
        stagingStat?.size === checkpoint.bytesWritten &&
        (checkpoint.nextChunk < manifest.chunks.length
            ? checkpoint.completedHash === undefined
            : checkpoint.completedHash === hash.toLowerCase());
    if (!resumable && (stagingStat !== null || checkpointStat !== null)) {
        // A killed append may leave a valid checkpoint with an uncheckpointed
        // part tail (or no part after external cleanup). It is safe to restart
        // that exact scoped temp pair, but an orphan part or malformed/wrong-
        // target checkpoint remains opaque and is never overwritten.
        if (!checkpointStat || !checkpoint ||
            !validStoredLargeCheckpoint(checkpoint, transferKey, checkpoint.bytesWritten) ||
            checkpoint.targetPath !== path) {
            throw new LargeTransferStagingQuotaError(
                "current staging pair is malformed and requires explicit repair",
            );
        }
    }

    const stagingLease = await reserveLargeTransferStaging(
        io,
        path,
        stagingPath,
        checkpointPath,
        manifest.total_size,
        stagingStat?.size ?? null,
        checkpointStat?.size ?? null,
    );
    try {
        if (!resumable) {
            if (stagingStat || checkpointStat) {
                await deleteValidatedInternalPair(io, stagingPath, checkpointPath);
            }
            checkpoint = {
                version: 2,
                ...effectiveScope,
                targetPath: path,
                fileHash: hash.toLowerCase(),
                manifestGeneration,
                totalSize: manifest.total_size,
                nextChunk: 0,
                bytesWritten: 0,
            };
            const endCheckpoint = perf?.phase("checkpoint");
            try {
                await writeLargeCheckpoint(io, checkpointPath, checkpoint);
            } finally {
                endCheckpoint?.();
            }
            // A checkpoint without a part can restart; a part without its checkpoint is opaque.
            await io.writeFile(stagingPath, new Uint8Array());
        }

    // A fresh transfer can prove the manifest's ordered concatenation while
    // bytes are already crossing the WASM boundary. Resumed prefixes were
    // individually verified before their checkpoint; mobile has no ranged
    // read with which to replay them without a whole-file allocation.
    const wholeHasher = checkpoint!.nextChunk === 0 ? new wasm.Hasher() : null;
    let assembledHash: string | null = null;
    try {
        const pendingChunks = checkpoint!.nextChunk === 0
            ? manifest.chunks : manifest.chunks.slice(checkpoint!.nextChunk);
        const desktop = typeof (io as any).getAbsolutePath === "function" &&
            io.getAbsolutePath(path) !== null;
        const bulkEnabled = typeof (api as any).supportsBulkHttp === "function"
            ? await api.supportsBulkHttp(perf)
            : false;
        const chunkBatches = adaptiveBatches(
            pendingChunks,
            chunk => chunk.size,
            () => downloadBatchLimits(desktop, bulkEnabled),
        );
        for (const batch of chunkBatches) {
            await beforeHeavyBatch?.();
            if (shouldAbort?.()) throw new LocalEditDuringPull();
            // Show a long transfer while chunks arrive. Only a verified file advances the count.
            activity?.remember(path, true);
            const endDownload = perf?.phase("download");
            let downloaded: PullObjects;
            try {
                downloaded = await getContentChunkBatch(
                    api,
                    batch.map(chunk => chunk.hash),
                    perf,
                );
            } finally {
                endDownload?.();
            }
            try {
                for (const chunk of batch) {
                    const index = checkpoint!.nextChunk;
                    if (shouldAbort?.()) throw new LocalEditDuringPull();
                    const data = downloaded.objects.get(chunk.hash.toLowerCase());
                    if (!data || data.length !== chunk.size) {
                        throw new Error(`large-file chunk ${index} length mismatch`);
                    }
                    const endHash = perf?.phase("hash");
                    let actualHash: string;
                    try {
                        actualHash = await runPullWork(downloaded.memory, 2 * data.byteLength + 64 * 1024,
                            () => wholeHasher ? wholeHasher.update_and_hash(data) : wasm.wasm_hash(data));
                    } finally {
                        endHash?.();
                    }
                    if (actualHash.toLowerCase() !== chunk.hash.toLowerCase()) {
                        throw new Error(`large-file chunk ${index} hash mismatch`);
                    }
                    if (shouldAbort?.()) throw new LocalEditDuringPull();
                    // The staging lease already reserves the manifest's full
                    // final size; validated offsets make every append consume
                    // that fixed reservation rather than growing quota ad hoc.
                    if (io.appendFileOwned) {
                        // Append independently borrows the same work quota; nesting
                        // it inside the hash run could deadlock at full admission.
                        await io.appendFileOwned(stagingPath, data, downloaded.memory);
                    } else {
                        // Explicit old embedding/test compatibility only. Actual
                        // PlatformIO implements memory-aware capability checking.
                        await io.appendFile(stagingPath, data);
                    }
                    checkpoint = {
                        ...checkpoint!,
                        nextChunk: index + 1,
                        bytesWritten: chunk.offset + chunk.size,
                    };
                    const endCheckpoint = perf?.phase("checkpoint");
                    try {
                        await runPullWork(downloaded.memory, 64 * 1024,
                            () => writeLargeCheckpoint(io, checkpointPath, checkpoint!));
                    } finally {
                        endCheckpoint?.();
                    }
                    perf?.increment({ bytesTransferred: data.byteLength });
                    // Apply/checkpoint records independently even though transport
                    // grouped them; a kill repeats less than one completed pack.
                    await yieldWork({ perf });
                }
            } finally { downloaded.release(); }
        }
        if (wholeHasher) assembledHash = wholeHasher.finalize().toLowerCase();
    } finally {
        wholeHasher?.free();
    }

    if (assembledHash !== null && assembledHash !== hash.toLowerCase()) {
        // No completion marker exists yet, so even failed cleanup cannot make
        // a later restart promote these known-wrong bytes.
        await deleteValidatedInternalPair(io, stagingPath, checkpointPath);
        throw new Error("large-file assembled content hash mismatch");
    }

    checkpoint = { ...checkpoint!, completedHash: hash.toLowerCase() };
    const endCompletionCheckpoint = perf?.phase("checkpoint");
    try {
        await writeLargeCheckpoint(io, checkpointPath, checkpoint);
    } finally {
        endCompletionCheckpoint?.();
    }

    const completed = await io.stat(stagingPath);
    if (completed?.size !== manifest.total_size) {
        throw new Error("large-file staging size mismatch after download");
    }
    if (shouldAbort?.()) throw new LocalEditDuringPull();
    if (!sameTargetState(targetState(await io.stat(path)), effectiveScope.targetState)) {
        throw new LocalEditDuringPull();
    }
    if (verifyTarget && !await verifyTarget()) throw new LocalEditDuringPull();
    if (!io.copyFileExclusive) throw new Error("exclusive file copy is unavailable");
    await publishExclusive(io, path, currentTargetState.present, preserveExisting, shouldAbort, beforeWrite,
        guard => io.copyFileExclusive!(stagingPath, path, guard), verifyTarget);
    await safeDelete(io, stagingPath);
    await safeDelete(io, checkpointPath);
    } finally {
        stagingLease.release();
    }
}

async function readLargeCheckpoint(
    io: PlatformIO,
    path: string,
): Promise<LargeTransferCheckpoint | null> {
    try {
        const stat = await io.stat(path);
        if (!stat || !Number.isSafeInteger(stat.size) || stat.size < 0 ||
            stat.size > STAGING_CHECKPOINT_MAX_BYTES) return null;
        return JSON.parse(new TextDecoder().decode(await io.readFile(path))) as LargeTransferCheckpoint;
    } catch {
        return null;
    }
}

function validLargeTargetState(value: unknown): value is LargeTransferTargetState {
    if (!value || typeof value !== "object") return false;
    const candidate = value as Partial<LargeTransferTargetState>;
    return typeof candidate.present === "boolean" &&
        Number.isSafeInteger(candidate.size) && candidate.size! >= 0 &&
        Number.isFinite(candidate.mtime) && candidate.mtime! >= 0 &&
        (candidate.present || (candidate.size === 0 && candidate.mtime === 0));
}

function sameTargetState(left: unknown, right: unknown): boolean {
    return validLargeTargetState(left) && validLargeTargetState(right) &&
        left.present === right.present && left.size === right.size && left.mtime === right.mtime;
}

function validateLargeTransferScope(scope: LargeTransferResumeScope): void {
    if (typeof scope.vaultId !== "string" || scope.vaultId.length === 0 || scope.vaultId.length > 4096 ||
        !/^[0-9a-f]{64}$/.test(scope.rootScope) ||
        !/^[0-9a-f]{64}$/.test(scope.fileGeneration) ||
        !validLargeTargetState(scope.targetState)) {
        throw new TypeError("invalid large-transfer resume scope");
    }
}

function validStoredLargeCheckpoint(
    value: LargeTransferCheckpoint | null,
    transferKey: string,
    partBytes: number,
): value is LargeTransferCheckpoint {
    return value?.version === 2 && typeof value.targetPath === "string" &&
        value.targetPath.length > 0 && value.targetPath.length <= 4096 &&
        value.fileHash === transferKey.slice(0, 64) &&
        /^[0-9a-f]{64}$/.test(value.manifestGeneration) &&
        Number.isSafeInteger(value.totalSize) && value.totalSize >= 0 &&
        value.totalSize <= STAGING_QUOTA_BYTES &&
        Number.isSafeInteger(value.nextChunk) && value.nextChunk >= 0 &&
        Number.isSafeInteger(value.bytesWritten) && value.bytesWritten >= 0 &&
        (value.nextChunk === 0) === (value.bytesWritten === 0) &&
        value.bytesWritten <= value.totalSize && value.bytesWritten === partBytes &&
        (value.completedHash === undefined || value.completedHash === value.fileHash) &&
        typeof value.vaultId === "string" && value.vaultId.length > 0 && value.vaultId.length <= 4096 &&
        /^[0-9a-f]{64}$/.test(value.rootScope) &&
        /^[0-9a-f]{64}$/.test(value.fileGeneration) &&
        validLargeTargetState(value.targetState);
}

function checkedStagingAdd(left: number, right: number): number {
    const total = left + right;
    if (!Number.isSafeInteger(total) || total < 0) {
        throw new LargeTransferStagingQuotaError("staging quota accounting overflow");
    }
    return total;
}

async function deleteValidatedInternalPair(
    io: PlatformIO,
    stagingPath: string,
    checkpointPath: string,
): Promise<void> {
    // Retire authority first: if deleting the part subsequently fails, an
    // orphan temp file is quota-counted but can never look resumable.
    for (const path of [checkpointPath, stagingPath]) {
        await safeDelete(io, path);
        if (await io.stat(path)) {
            throw new LargeTransferStagingQuotaError("obsolete staging cleanup did not retire its pair");
        }
    }
}

/** Reserve the complete eventual pair before creating or appending it.
 * Enumeration is confined to the plugin's transfer directory and rejects any
 * shape that cannot be proven to be a bounded internal checkpoint/part pair. */
async function reserveLargeTransferStaging(
    io: PlatformIO,
    targetPath: string,
    stagingPath: string,
    currentCheckpointPath: string,
    totalSize: number,
    expectedStagingBytes: number | null,
    expectedCheckpointBytes: number | null,
): Promise<StagingLease> {
    if (!Number.isSafeInteger(totalSize) || totalSize < 0) {
        throw new LargeTransferStagingQuotaError("invalid staged transfer size");
    }
    for (const expected of [expectedStagingBytes, expectedCheckpointBytes]) {
        if (expected !== null && (!Number.isSafeInteger(expected) || expected < 0)) {
            throw new LargeTransferStagingQuotaError("invalid current staging evidence");
        }
    }
    const plannedBytes = checkedStagingAdd(totalSize, STAGING_CHECKPOINT_MAX_BYTES);
    return withStagingQuotaLock(async () => {
        if (!io.listDirectory) {
            throw new LargeTransferStagingQuotaError("staging quota cannot be proven without directory listing");
        }
        let targetActive = false;
        for (const active of activeStagingReservations) {
            if (active.io === io && (active.targetPath === targetPath ||
                active.checkpointPath === currentCheckpointPath)) {
                targetActive = true;
                break;
            }
        }
        if (targetActive ||
            activeStagingReservations.size >= STAGING_QUOTA_WAITERS) {
            throw new LargeTransferStagingQuotaError("staging transfer admission is busy");
        }
        let listing: Awaited<ReturnType<NonNullable<PlatformIO["listDirectory"]>>>;
        try {
            listing = await io.listDirectory(TRANSFER_DIR);
        } catch {
            // A clean installation has no transfer directory yet. Creating
            // this exact internal directory and retrying still proves an empty
            // quota; any persistent listing/permission error remains fail-closed.
            try {
                await io.mkdir(TRANSFER_DIR);
                listing = await io.listDirectory(TRANSFER_DIR);
            } catch {
                throw new LargeTransferStagingQuotaError("staging directory cannot be enumerated");
            }
        }
        const entryCount = checkedStagingAdd(listing.files.length, listing.folders.length);
        if (entryCount > STAGING_QUOTA_FILES || listing.folders.length > 0) {
            throw new LargeTransferStagingQuotaError("staging directory entry quota cannot be proven");
        }

        const activePaths = new Set<string>();
        let usedBytes = 0;
        let usedFiles = 0;
        for (const active of activeStagingReservations) {
            if (active.io === io) {
                activePaths.add(active.stagingPath);
                activePaths.add(active.checkpointPath);
            }
            usedBytes = checkedStagingAdd(usedBytes, active.plannedBytes);
            usedFiles = checkedStagingAdd(usedFiles, 2);
        }

        const evidence = new Map<string, number>();
        const observePath = async (path: string): Promise<number> => {
            const known = evidence.get(path);
            if (known !== undefined) return known;
            const stat = await io.stat(path);
            if (!stat || !Number.isSafeInteger(stat.size) || stat.size < 0) {
                throw new LargeTransferStagingQuotaError("internal staging entry size cannot be proven");
            }
            evidence.set(path, stat.size);
            return stat.size;
        };

        const prefix = `${TRANSFER_DIR}/`;
        const pairs = new Map<string, { part?: string; checkpoint?: string }>();
        const seen = new Set<string>();
        const accountOpaque = async (path: string): Promise<void> => {
            usedBytes = checkedStagingAdd(usedBytes, await observePath(path));
            usedFiles = checkedStagingAdd(usedFiles, 1);
        };
        for (const path of listing.files) {
            if (seen.has(path)) {
                throw new LargeTransferStagingQuotaError("duplicate staging directory entry");
            }
            seen.add(path);
            if (!path.startsWith(prefix) || path.slice(prefix.length).includes("/")) {
                throw new LargeTransferStagingQuotaError("staging listing escaped its internal directory");
            }
            if (activePaths.has(path)) continue;
            await observePath(path);
            if (path === stagingPath || path === currentCheckpointPath) continue;
            const name = path.slice(prefix.length);
            const match = /^([0-9a-f]{64}-[0-9a-f]{16})\.(part|checkpoint\.json)$/.exec(name);
            if (!match) {
                // Other internal protocols (for example rename checkpoints)
                // share this directory. Their stat is enough for quota proof;
                // this maintenance pass never reads or deletes them.
                await accountOpaque(path);
                continue;
            }
            const pair = pairs.get(match[1]) ?? {};
            if (match[2] === "part") pair.part = path;
            else pair.checkpoint = path;
            pairs.set(match[1], pair);
        }

        for (const [transferKey, pair] of pairs) {
            if (!pair.part || !pair.checkpoint) {
                await accountOpaque(pair.part ?? pair.checkpoint!);
                continue;
            }
            const partBytes = await observePath(pair.part);
            const checkpointBytes = await observePath(pair.checkpoint);
            const checkpoint = checkpointBytes <= STAGING_CHECKPOINT_MAX_BYTES
                ? await readLargeCheckpoint(io, pair.checkpoint)
                : null;
            if (validStoredLargeCheckpoint(checkpoint, transferKey, partBytes) &&
                checkpoint.targetPath === targetPath) {
                // A different content-addressed key for the exact target is
                // obsolete. Delete only after its checkpoint and part agree.
                await deleteValidatedInternalPair(io, pair.part, pair.checkpoint);
                evidence.delete(pair.part);
                evidence.delete(pair.checkpoint);
                continue;
            }
            // Malformed, orphaned, oversized and other-target entries remain
            // opaque owned bytes. They count against quota but are never GC'd.
            usedBytes = checkedStagingAdd(usedBytes, partBytes);
            usedBytes = checkedStagingAdd(usedBytes, checkpointBytes);
            usedFiles = checkedStagingAdd(usedFiles, 2);
        }

        let confirmed: Awaited<ReturnType<NonNullable<PlatformIO["listDirectory"]>>>;
        try { confirmed = await io.listDirectory(TRANSFER_DIR); }
        catch { throw new LargeTransferStagingQuotaError("staging evidence changed after enumeration"); }
        if (confirmed.folders.length > 0 ||
            checkedStagingAdd(confirmed.files.length, confirmed.folders.length) > STAGING_QUOTA_FILES) {
            throw new LargeTransferStagingQuotaError("staging evidence changed after enumeration");
        }
        const confirmedPaths = new Set<string>();
        for (const path of confirmed.files) {
            if (confirmedPaths.has(path) || !path.startsWith(prefix) ||
                path.slice(prefix.length).includes("/")) {
                throw new LargeTransferStagingQuotaError("staging evidence changed after enumeration");
            }
            confirmedPaths.add(path);
            if (activePaths.has(path)) continue;
            const expected = evidence.get(path);
            const stat = await io.stat(path);
            if (expected === undefined || !stat || stat.size !== expected) {
                throw new LargeTransferStagingQuotaError("staging evidence changed after enumeration");
            }
        }
        for (const path of evidence.keys()) {
            if (!confirmedPaths.has(path)) {
                throw new LargeTransferStagingQuotaError("staging evidence changed after enumeration");
            }
        }
        const confirmedCurrentBytes = (path: string): number | null =>
            confirmedPaths.has(path) ? evidence.get(path) ?? null : null;
        if (confirmedCurrentBytes(stagingPath) !== expectedStagingBytes ||
            confirmedCurrentBytes(currentCheckpointPath) !== expectedCheckpointBytes) {
            throw new LargeTransferStagingQuotaError("current staging pair changed before admission");
        }

        usedBytes = checkedStagingAdd(usedBytes, plannedBytes);
        usedFiles = checkedStagingAdd(usedFiles, 2);
        if (usedBytes > STAGING_QUOTA_BYTES || usedFiles > STAGING_QUOTA_FILES) {
            throw new LargeTransferStagingQuotaError("staging quota is full");
        }
        const reservation = {
            io,
            targetPath,
            stagingPath,
            checkpointPath: currentCheckpointPath,
            plannedBytes,
        };
        activeStagingReservations.add(reservation);
        let released = false;
        return {
            release() {
                if (released) return;
                released = true;
                activeStagingReservations.delete(reservation);
            },
        };
    });
}

async function writeLargeCheckpoint(
    io: PlatformIO,
    path: string,
    checkpoint: LargeTransferCheckpoint,
): Promise<void> {
    const encoded = new TextEncoder().encode(JSON.stringify(checkpoint));
    if (encoded.byteLength > STAGING_CHECKPOINT_MAX_BYTES) {
        throw new LargeTransferStagingQuotaError("large-transfer checkpoint exceeds staging quota");
    }
    await io.writeFile(path, encoded);
}

async function safeDelete(io: PlatformIO, path: string): Promise<void> {
    try { await io.deleteFile(path); } catch { /* absent/stale file */ }
}

function callBeforeWrite(callback: ((action?: "upsert" | "delete") => void) | undefined,
    action?: "upsert" | "delete"): (() => void) | undefined {
    const result: unknown = callback?.(action);
    return typeof result === "function" ? result as () => void : undefined;
}

// Binary writes have no compare-and-swap host API. Keep the removed version
// in local trash and never replace a file that appears in the gap.
async function publishExclusive(
    io: PlatformIO, path: string, present: boolean, preserve: boolean,
    shouldDefer: (() => boolean) | undefined,
    beforeWrite: ((action?: "upsert" | "delete") => void) | undefined,
    create: (guard: () => Promise<void>) => Promise<void>,
    verifyTarget?: (staged: string) => Promise<boolean>,
): Promise<void> {
    const install = async () => {
        let cancelCreate: (() => void) | undefined;
        try {
            await create(async () => {
                if (shouldDefer?.()) throw new LocalEditDuringPull();
                cancelCreate = callBeforeWrite(beforeWrite);
            });
        } catch (error) {
            cancelCreate?.();
            if (error instanceof LocalEditDuringPull || await io.exists(path)) throw new LocalEditDuringPull();
            throw error;
        }
    };
    if (!present) return install();
    if (!io.retireFile || !verifyTarget || shouldDefer?.()) throw new LocalEditDuringPull();
    if (preserve && !await preserveLocalBeforePull(io, path, verifyTarget, shouldDefer)) throw new LocalEditDuringPull();
    if (shouldDefer?.()) throw new LocalEditDuringPull();
    const cancelTrash = callBeforeWrite(beforeWrite, "delete");
    try {
        if (!await io.retireFile(path, verifyTarget, install)) throw new LocalEditDuringPull();
    } catch (error) { cancelTrash?.(); throw error; }
}

async function preserveLocalBeforePull(io: PlatformIO, path: string,
    verify: (copy: string) => Promise<boolean>, shouldDefer?: () => boolean): Promise<boolean> {
    if (!io.copyFileExclusive) return false;
    const now = Date.now();
    for (let attempt = 0; attempt < 1_000; attempt++) {
        const candidate = await conflictCopyPath(
            path,
            "local-before-pull",
            new Date(now + attempt * 60_000),
        );
        const taken = await io.exists(candidate);
        if (shouldDefer?.()) return false;
        if (taken) continue;
        await io.copyFileExclusive(path, candidate);
        if (!await verify(candidate)) return false;
        console.warn(`[obsetync] preserved unsynced local bytes as ${candidate} before pull`);
        return true;
    }
    throw new Error(`could not allocate a conflict-copy path for ${path}`);
}
