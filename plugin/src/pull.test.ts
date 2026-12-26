import { allSettledBounded, pull, PullTreeRebaseError } from "./pull";
import type { FileDelta } from "./api";
import { PerfTrace } from "./perf-trace";
import { PullEchoTracker } from "./pull-echo";
import { IosPullPacer, IosVerificationProbe } from "./ios-pull-pacer";
import { configureHashTuning, getHashTuning, hashTuningForRuntime } from "./hash-runtime";
import { ResourceBudget } from "./resource-budget";
import { configureTransientMemory, reserveTransientScope, transientMemorySnapshot, type TransientWorkScope } from "./transient-memory";
import { RootTreeResidentAdmission } from "./root-tree-resident-admission";
import { CandidateMutationOutputAdmissionDeniedError } from "./candidate-mutation-output-admission";
import { CandidateOpenRootAdmissionDeniedError } from "./candidate-open-root-admission";
import { hasPendingTreeReachabilityRetirement } from "./tree-candidate-job";
import { TREE_CANDIDATE_MUTATION_STEP_UNITS } from "./tree-candidate-mutation-job";

const check = (condition: unknown, message: string) => {
    if (!condition) throw new Error(message);
};

/** Memory-only IO does not model staging; never remove a failed comparison. */
async function retireMemory(this: { trashLocal(path: string): Promise<unknown> }, path: string,
    matches: (stagedPath: string) => Promise<boolean>, replace?: () => Promise<void>): Promise<boolean> {
    try { if (!await matches(path)) return false; } catch { return false; }
    await this.trashLocal(path);
    await replace?.();
    return true;
}

function transactionalTree(tree: any): any {
    let active = false;
    return {
        ...tree,
        begin_candidate: () => {
            check(!active, "test tree candidate already active");
            active = true;
        },
        has_candidate: () => active,
        candidate_delete_batch: (json: string) => {
            check(active, "candidate delete without active transaction");
            tree.delete_batch(json);
        },
        candidate_update_batch: (json: string) => {
            check(active, "candidate update without active transaction");
            tree.update_batch(json);
        },
        commit_candidate: () => {
            check(active, "candidate commit without active transaction");
            active = false;
        },
        abort_candidate: () => {
            check(active, "candidate abort without active transaction");
            active = false;
        },
    };
}

function admittedV2PullTree() {
    type Entry = { path: string; hash: string; mtime_ms: number; size: number };
    type Phase = "idle" | "candidate-begin" | "candidate-retiring" |
        "plan" | "planned" | "build" | "ready" | "retiring";
    const committed = new Map<string, Entry>([["doc.md", {
        path: "doc.md", hash: "base-hash", mtime_ms: 1, size: 4,
    }]]);
    let candidate: Map<string, Entry> | null = null;
    let phase: Phase = "idle", token = 0, candidateRevision = 0, committedRevision = 0;
    let mutationKind: "delete" | "update" | null = null, mutationPayload = "";
    const control: { retirementFailure: Error | null; afterCommit?: () => void;
        abortOnSecondPostRetirementRevisionRead?: () => void } = {
        retirementFailure: null,
    };
    const stats = { begins: 0, resumes: 0, finishes: 0, retirements: 0, commits: 0, aborts: 0 };
    const plan = {
        schema: 1,
        scope: "v2-candidate-mutation-output",
        nodePayloadBytes: 70,
        rangeEndpointPeakRequestedBytes: 20,
        rangeEndpointResidentRequestedBytes: 10,
        peakAdmissionBytes: 90,
        residentAdmissionBytes: 80,
    } as const;
    const requireToken = (value: number) => {
        check(value === token && token > 0, "admitted pull used a stale mutation token");
    };
    const tree = {
        tree_version: () => 2,
        committed_revision: () => committedRevision,
        root_hash_hex: () => committed.has("doc.md") ? "base-root" : "server-root",
        candidate_revision: () => {
            if (control.abortOnSecondPostRetirementRevisionRead && stats.retirements > 0) {
                postRetirementRevisionReads++;
                if (postRetirementRevisionReads === 2) {
                    control.abortOnSecondPostRetirementRevisionRead();
                }
            }
            return candidateRevision;
        },
        has_candidate: () => candidate !== null,
        begin_candidate() { throw new Error("admitted pull used synchronous candidate begin"); },
        begin_candidate_job() {
            check(phase === "idle" && candidate === null, "candidate begin overlapped native work");
            phase = "candidate-begin"; token++; return token;
        },
        step_tree_job(value: number, units: number) {
            requireToken(value); check(units === 1 && phase === "candidate-begin", "invalid candidate begin step");
            return { done: true, units: 1, completed: 1, remaining: 0, reachable: 0 };
        },
        finish_candidate_job(value: number) {
            requireToken(value); check(phase === "candidate-begin", "invalid candidate begin finish");
            candidate = new Map(committed); candidateRevision++; phase = "idle"; return 0;
        },
        cancel_tree_job(value: number) {
            requireToken(value); check(phase === "candidate-begin", "invalid candidate begin cancel"); phase = "idle";
        },
        begin_candidate_delete_job(payload: string) {
            check(phase === "idle" && candidate !== null, "delete mutation opened without candidate ownership");
            mutationKind = "delete"; mutationPayload = payload; phase = "plan"; token++; stats.begins++; return token;
        },
        begin_candidate_update_job(payload: string) {
            check(phase === "idle" && candidate !== null, "update mutation opened without candidate ownership");
            mutationKind = "update"; mutationPayload = payload; phase = "plan"; token++; stats.begins++; return token;
        },
        finish_candidate_mutation_job() { throw new Error("admitted V2 pull used consuming mutation finish"); },
        step_candidate_mutation_output_memory_v1_job(value: number, units: number) {
            requireToken(value);
            check(units === TREE_CANDIDATE_MUTATION_STEP_UNITS, "invalid admitted mutation step budget");
            if (phase === "plan") {
                phase = "planned";
                return { done: false, units: 1, completed: 1, remaining: 1, reachable: 0, phase: "plan ready" };
            }
            check(phase === "build", "mutation output stepped before admission"); phase = "ready";
            return { done: true, units: 1, completed: 2, remaining: 0, reachable: 1, phase: "ready" };
        },
        candidate_mutation_output_memory_plan_v1_job(value: number) {
            requireToken(value); check(phase === "planned", "mutation plan read in wrong phase"); return { ...plan };
        },
        resume_candidate_mutation_output_memory_v1_job(value: number, node: number, peak: number, resident: number) {
            requireToken(value); check(phase === "planned", "mutation resumed in wrong phase");
            check(node === 70 && peak === 20 && resident === 10, "mutation resume witnesses changed");
            stats.resumes++; phase = "build";
        },
        candidate_mutation_output_memory_ready_v1_job(value: number) {
            requireToken(value); check(phase === "ready", "mutation Ready read in wrong phase");
            return { schema: 1, scope: "v2-candidate-mutation-output",
                stagedNodePayloadBytes: 40, rangeEndpointResidentRequestedBytes: 10,
                residentAdmissionBytes: 50 };
        },
        finish_candidate_mutation_job_deferred(value: number) {
            requireToken(value); check(phase === "ready" && candidate !== null, "mutation finish lost candidate");
            const target = candidate;
            if (!target) throw new Error("mutation finish lost candidate");
            if (mutationKind === "delete") {
                for (const path of JSON.parse(mutationPayload)) target.delete(path);
            } else {
                for (const entry of JSON.parse(mutationPayload)) target.set(entry.path, entry);
            }
            candidateRevision++; stats.finishes++; phase = "retiring";
        },
        cancel_candidate_mutation_job_deferred(value: number) {
            requireToken(value); check(["plan", "planned", "build", "ready"].includes(phase),
                "mutation cancel ran in wrong phase"); phase = "retiring";
        },
        step_tree_retirement(value: number, units: number) {
            requireToken(value); check(phase === "retiring" && units === 256, "invalid mutation retirement");
            stats.retirements++;
            if (control.retirementFailure) throw control.retirementFailure;
            phase = "idle";
            return { done: true, units: 1, completed: 1 };
        },
        candidate_delete_batch() { throw new Error("admitted V2 pull used legacy delete"); },
        candidate_update_batch() { throw new Error("admitted V2 pull used legacy update"); },
        commit_candidate() {
            check(phase === "idle" && candidate !== null, "candidate committed before mutation retirement");
            const target = candidate;
            if (!target) throw new Error("candidate committed without an owner");
            committed.clear(); for (const [path, entry] of target) committed.set(path, entry);
            candidate = null; candidateRevision++; stats.commits++; control.afterCommit?.();
        },
        abort_candidate() {
            check(phase === "idle" && candidate !== null, "candidate aborted before mutation retirement");
            candidate = null; candidateRevision++; stats.aborts++;
        },
    };
    let postRetirementRevisionReads = 0;
    const replaceCandidateForTest = () => {
        check(phase === "idle" && candidate !== null, "test replacement crossed active native work");
        candidate = new Map(candidate!);
        candidateRevision++;
    };
    const enableSettlementOutput = (admission: RootTreeResidentAdmission,
        targets: { commit: number; abort: number } = { commit: 0, abort: 100 }) => {
        const commit = tree.commit_candidate.bind(tree), abort = tree.abort_candidate.bind(tree);
        const settlement = { commits: 0, aborts: 0, legacy: 0 };
        const report = (outcome: "commit" | "abort", target: number, after: number) => {
            const endpoint = Math.min(10, target), before = Math.max(2, after + 1);
            return { schema: 1, scope: "v2-stable-tree-output", outcome, treeVersion: 2,
                before, reachable: after, removed: before - after, after, bytesRemoved: 0,
                committedRevision, candidateRevision, countersValid: true,
                nodePayloadBytes: target - endpoint,
                rangeEndpointResidentRequestedBytes: endpoint,
                residentAdmissionBytes: target };
        };
        (tree as any).commit_candidate_output_settlement_v1 = () => {
            commit(); committedRevision++; settlement.commits++;
            return report("commit", targets.commit, committed.size);
        };
        (tree as any).abort_candidate_output_settlement_v1 = () => {
            abort(); settlement.aborts++;
            return report("abort", targets.abort, committed.size);
        };
        tree.commit_candidate = () => { settlement.legacy++; throw new Error("atomic pull commit used legacy ABI"); };
        tree.abort_candidate = () => { settlement.legacy++; throw new Error("atomic pull abort used legacy ABI"); };
        admission.markV2GraphComplete(tree, committedRevision, candidateRevision);
        return settlement;
    };
    const enableOpenRoot = (admission: RootTreeResidentAdmission) => {
        const begin = tree.begin_candidate_job.bind(tree), finish = tree.finish_candidate_job.bind(tree);
        const open = { begins: 0, plans: 0, resumes: 0, finishes: 0, cancels: 0, retirements: 0,
            total: 30, identity: 8 };
        let validated = false, prepared = false, retiringCompleted = 0;
        Object.assign(tree, {
            begin_candidate_job() {
                const value = begin(); open.begins++;
                validated = false; prepared = false; retiringCompleted = 0;
                return value;
            },
            step_reachability_job_deferred(value: number, units: number) {
                requireToken(value);
                check(phase === "candidate-begin" && !validated && units === 1,
                    "invalid candidate-open validation step");
                validated = true;
                return { done: true, units: 1, completed: 1, remaining: 0, reachable: 1 };
            },
            candidate_open_memory_plan_v1_job(value: number) {
                requireToken(value);
                check(phase === "candidate-begin" && validated && !prepared,
                    "root plan did not precede native allocation");
                open.plans++;
                return { schema: 1, scope: "v2-candidate-open-root", residentChunkCount: 1,
                    rootStringCount: 4, rootIdentityRequestedBytes: open.identity,
                    rootEndpointRequestedBytes: open.total - open.identity,
                    rootStringRequestedBytes: open.total, baselineKeySnapshotRequestedBytes: 0,
                    peakAdmissionBytes: open.total, baselineStrategy: "insertion-generation-v1" };
            },
            resume_candidate_open_memory_v1_job(value: number, identity: number, endpoint: number, total: number) {
                requireToken(value);
                check(phase === "candidate-begin" && validated && !prepared,
                    "candidate-open resume occurred outside its ready input");
                check(identity === open.identity && endpoint === open.total - open.identity && total === open.total,
                    "candidate-open exact request witnesses changed");
                const memory = admission.snapshot();
                check(memory.privateBytes === open.total && memory.residentBytes === 100 &&
                    memory.ledger.usedBytes === 100 + open.total,
                "native candidate clone started without its separate exact root allowance");
                prepared = true; open.resumes++;
            },
            finish_candidate_job_deferred(value: number) {
                requireToken(value);
                check(prepared && admission.snapshot().privateBytes === open.total,
                    "candidate-open finish lost prepared root ownership");
                finish(value); phase = "candidate-retiring"; open.finishes++;
                return 1;
            },
            finish_candidate_chunks_job_deferred() { throw new Error("pull unexpectedly collected upload chunks"); },
            cancel_reachability_job_deferred(value: number) {
                requireToken(value);
                check(phase === "candidate-begin" || phase === "candidate-retiring", "invalid open cancellation");
                phase = "candidate-retiring"; open.cancels++;
            },
            step_reachability_retirement(value: number, expected: number, units: number) {
                requireToken(value);
                check(phase === "candidate-retiring" && expected === 0 && retiringCompleted === 0 && units === 256,
                    "candidate-open retirement overlapped or replayed another native job");
                const memory = admission.snapshot();
                check(memory.privateBytes === 0 && memory.residentBytes === 100 + (candidate ? open.total : 0),
                    "candidate-open publication did not attach its allowance before retirement");
                retiringCompleted = 1;
                return { done: true, units: 1, completed: 1 };
            },
            finish_reachability_retirement(value: number, expected: number) {
                requireToken(value);
                check(phase === "candidate-retiring" && expected === 1 && retiringCompleted === 1,
                    "candidate-open retirement acknowledged before actual completion");
                phase = "idle"; open.retirements++;
            },
            free() {
                check(phase === "idle" && candidate === null, "free crossed active candidate/native retirement");
                committed.clear();
            },
        });
        return open;
    };
    return { tree: tree as any, stats, plan, committed, control, replaceCandidateForTest,
        enableSettlementOutput, enableOpenRoot };
}

async function boundedApplyNeverExceedsTheSelectedLaneCount(): Promise<void> {
    let active = 0;
    let peak = 0;
    const results = await allSettledBounded([0, 1, 2, 3, 4, 5], 2, async (value) => {
        active++;
        peak = Math.max(peak, active);
        await new Promise<void>((resolve) => setTimeout(resolve, 0));
        active--;
        if (value === 3) throw new Error("injected apply failure");
        return value * 2;
    });
    check(peak === 2, `bounded apply used ${peak} lanes instead of 2`);
    check(results.length === 6, "bounded apply lost result slots");
    check(results[3].status === "rejected", "bounded apply lost an individual failure");
    check(results[4].status === "fulfilled" && results[4].value === 8, "result order drifted");
}

async function locallyEditedDeltaKeepsHonestBase(): Promise<void> {
    const remote: FileDelta = {
        action: "modified",
        path: "doc.md",
        hash: "remote-hash",
        size: 6,
        mtime_ms: 2,
    };
    const writes: unknown[] = [];
    const ioWrites: unknown[] = [];
    let saved = false;

    const api = {
        getDiff: async () => [remote],
        getRoot: async () => new Uint8Array([1]),
        getContent: async () => {
            throw new Error("locally edited content must not be downloaded");
        },
    } as any;
    const io = {
        copyFileExclusive: async (...args: unknown[]) => ioWrites.push(args),
        createFileExclusive: async (...args: unknown[]) => ioWrites.push(args),
        trashLocal: async (...args: unknown[]) => ioWrites.push(args),
        retireFile: retireMemory,
        processText: async (...args: unknown[]) => ioWrites.push(args),
        deleteFile: async (...args: unknown[]) => ioWrites.push(args),
        writeFile: async (...args: unknown[]) => ioWrites.push(args),
        stat: async () => null,
    } as any;
    const syncBase = { entryCount: () => 0,
        removeEntry: () => {},
        setEntry: () => {},
        setLastSyncTimestamp: () => {},
        save: async () => { saved = true; },
        allPaths: () => ["doc.md"],
        getEntry: () => ({ hash: "base-hash", mtime: 1, size: 4 }),
        getTreeMtime: () => 1,
    } as any;
    const tree = transactionalTree({
        root_hash_hex: () => "base-root",
        delete_batch: () => { throw new Error("deferred path reached tree delete"); },
        update_batch: () => { throw new Error("deferred path reached tree upsert"); },
    });
    const wasm = {
        wasm_root_hash_from_bytes: () => "server-root",
    } as any;

    const result = await pull(
        api,
        io,
        syncBase,
        "vault",
        "base-root",
        wasm,
        tree,
        undefined,
        (planned) => writes.push(...planned),
        new Set(["doc.md"]),
    );

    check(ioWrites.length === 0, "locally edited delta touched disk");
    check(writes.length === 0, "locally edited delta registered a pull echo");
    check(result.deferredCount === 1, "local delta was not reported deferred");
    check(result.localDeferredCount === 1, "local deferral reason was lost");
    check(result.treeParity === false, "deferred tree incorrectly reached server parity");
    check(saved, "sync-base checkpoint was not saved");
}

async function renameAfterCrashIsIdempotent(): Promise<void> {
    const hash = "a".repeat(64);
    const markerBytes = new TextEncoder().encode(JSON.stringify({ version: 1, oldPath: "old.md", targetPath: "new.md", fileHash: hash, size: 4 }));
    let copies = 0;
    const trashed: string[] = [];
    let checkpoints = 0;
    const removed: string[] = [];
    const set: string[] = [];
    const api = {
        getDiff: async () => [{
            action: "renamed",
            old_path: "old.md",
            path: "new.md",
            hash,
            size: 4,
            mtime_ms: 3,
        }],
        getRoot: async () => new Uint8Array([1]),
    } as any;
    const io = {
        exists: async (path: string) => path === "new.md" || path.endsWith(".rename.json"),
        copyFileExclusive: async () => { copies++; },
        deleteFile: async () => {},
        trashLocal: async (path: string) => { trashed.push(path); },
        retireFile: retireMemory,
        stat: async (path: string) => ({ mtime: 3, size: path.endsWith(".rename.json") ? markerBytes.length : 4 }),
        readFile: async (path: string) => path.endsWith(".rename.json") ? markerBytes : new Uint8Array([1, 1, 1, 1]),
        getAbsolutePath: () => null,
    } as any;
    const syncBase = { entryCount: () => 0,
        getEntry: (path: string) => path === "old.md"
            ? { hash, mtime: 1, size: 4 }
            : path === "new.md"
                ? { hash, mtime: 3, size: 4 }
                : null,
        getTreeMtime: () => 1,
        removeEntry: (path: string) => removed.push(path),
        setEntry: (path: string) => set.push(path),
        checkpoint: async () => { checkpoints++; },
        setLastSyncTimestamp: () => {},
        save: async () => {},
    } as any;
    const tree = transactionalTree({
        root_hash_hex: () => "tree-root",
        delete_batch: () => {},
        update_batch: () => {},
    });
    const wasm = {
        wasm_root_hash_from_bytes: () => "server-root",
        wasm_hash: () => hash,
        Hasher: class { update(): void {} finalize(): string { return hash; } free(): void {} },
    } as any;

    await pull(api, io, syncBase, "vault", "base-root", wasm, tree);
    check(copies === 0, "crash-resumed rename tried to copy the missing source again");
    check(trashed.length === 1 && trashed[0].endsWith(".rename.json"), "replay must retire only the rename marker");
    check(removed.includes("old.md"), "crash-resumed rename did not remove old base entry");
    check(set.includes("new.md"), "crash-resumed rename did not install target base entry");
    check(checkpoints === 1, "rename was not checkpointed immediately");
}

async function editDuringRenameTargetCheckIsDeferred(): Promise<void> {
    const hash = "a".repeat(64);
    const dirty = new Set<string>();
    let marker: Uint8Array | null = null, moves = 0, echoes = 0, baseChanges = 0, target = false;
    let editBeforeMove = true;
    const api = {
        getDiff: async () => [{ action: "renamed", old_path: "old.md", path: "new.md", hash, size: 4 }],
        getRoot: async () => new Uint8Array([1]),
    } as any;
    const io = {
        exists: async (path: string) => {
            return path === "old.md" || (path === "new.md" && target) || (path.endsWith(".rename.json") && !!marker);
        },
        stat: async (path: string) => {
            if (path.endsWith(".rename.json")) return marker ? { mtime: 3, size: marker.length } : null;
            if (path === "new.md" && target && !editBeforeMove) dirty.add(path);
            return path === "old.md" || (path === "new.md" && target) ? { mtime: 3, size: 4 } : null;
        },
        createFileExclusive: async (_path: string, bytes: Uint8Array) => { marker = bytes.slice(); },
        copyFileExclusive: async (_from: string, _to: string, before: () => Promise<void>) => {
            if (editBeforeMove) dirty.add("old.md");
            await before(); moves++; target = true;
        },
        readFile: async (path: string) => path.endsWith(".rename.json") ? marker! : new Uint8Array([1, 1, 1, 1]),
        getAbsolutePath: () => null,
        trashLocal: async () => { throw new Error("must not trash a guarded source"); },
        retireFile: retireMemory,
    } as any;
    const base = { entryCount: () => 0,
        getEntry: () => ({ hash, mtime: 3, size: 4 }),
        setEntry: () => { baseChanges++; }, removeEntry: () => { baseChanges++; },
        checkpoint: async () => {}, save: async () => {}, setLastSyncTimestamp: () => {},
    } as any;
    const wasm = { wasm_hash: () => hash, wasm_root_hash_from_bytes: () => "server-root",
        Hasher: class { update(): void {} finalize(): string { return hash; } free(): void {} } } as any;
    const result = await pull(api, io, base, "vault", "base-root", wasm, null,
        undefined, () => { echoes++; }, dirty);
    check(moves === 0 && echoes === 0 && baseChanges === 0, "edit during target lookup was lost");
    check(!!marker && result.localDeferredCount === 1, "deferred rename lost its recoverable intent");
    editBeforeMove = false;
    dirty.clear();
    const afterMove = await pull(api, io, base, "vault", "base-root", wasm, null,
        undefined, () => { echoes++; }, dirty);
    check(moves === 1 && echoes === 1, "fixture did not reach exclusive copy");
    check(afterMove.localDeferredCount === 1 && baseChanges === 0 && marker,
        "edit during post-rename stat advanced the base or removed the recovery intent");
}

async function sameSizeUnverifiedRenameTargetIsDeferred(): Promise<void> {
    let removed = 0;
    let installed = 0;
    const api = {
        getDiff: async () => [{
            action: "renamed",
            old_path: "old.md",
            path: "new.md",
            hash: "expected-hash",
            size: 4,
            mtime_ms: 3,
        }],
        getRoot: async () => new Uint8Array([1]),
    } as any;
    const io = {
        exists: async (path: string) => path === "new.md",
        stat: async () => ({ mtime: 3, size: 4 }),
        readFile: async () => new Uint8Array([9, 9, 9, 9]),
        getAbsolutePath: () => null,
        deleteFile: async () => {},
    } as any;
    const syncBase = { entryCount: () => 0,
        getEntry: (path: string) => path === "old.md"
            ? { hash: "expected-hash", mtime: 1, size: 4 }
            : null,
        getTreeMtime: () => 1,
        removeEntry: () => { removed++; },
        setEntry: () => { installed++; },
        checkpoint: async () => {},
        setLastSyncTimestamp: () => {},
        save: async () => {},
    } as any;
    const tree = transactionalTree({
        root_hash_hex: () => "tree-root",
        delete_batch: () => {},
        update_batch: () => {},
    });
    class Hasher {
        update(): void {}
        finalize(): string { return "wrong-hash"; }
        free(): void {}
    }
    const wasm = {
        wasm_root_hash_from_bytes: () => "server-root",
        wasm_hash: () => "a".repeat(64),
        Hasher,
    } as any;

    const result = await pull(api, io, syncBase, "vault", "base-root", wasm, tree);
    check(result.deferredCount === 1, "unverified rename target was accepted by size alone");
    check(removed === 0, "unverified rename removed the source base entry");
    check(installed === 0, "unverified rename installed a false target hash");

    let moves = 0;
    io.exists = async (path: string) => path === "old.md";
    const recordMutation = async () => { moves++; };
    Object.assign(io, { copyFileExclusive: recordMutation, trashLocal: recordMutation,
        retireFile: retireMemory, createFileExclusive: recordMutation });
    syncBase.getEntry = () => ({ hash: "expected-hash", mtime: 3, size: 4 });
    const changedSource = await pull(api, io, syncBase, "vault", "base-root", wasm, tree);
    check(changedSource.localDeferredCount === 1 && moves === 0,
        "rename moved locally changed content with matching metadata");
}

async function firstSyncAdoptsAnExistingEmptyServerRoot(): Promise<void> {
    let rootFetches = 0;
    let treeBuilds = 0;
    const api = {
        getDiff: async () => [],
        getRoot: async () => {
            rootFetches++;
            return new Uint8Array([1]);
        },
    } as any;
    const io = {} as any;
    const syncBase = { entryCount: () => 0,
        allPaths: () => [],
        setLastSyncTimestamp: () => {},
        save: async () => {},
    } as any;
    let treeRoot: string | null = null;
    const tree = transactionalTree({
        root_hash_hex: () => treeRoot,
        build_from_entries: (json: string) => {
            check(json === "[]", "empty first sync built a non-empty tree");
            treeBuilds++;
            treeRoot = "empty-server-root";
        },
    });
    const wasm = {
        wasm_root_hash_from_bytes: () => "empty-server-root",
    } as any;

    const result = await pull(api, io, syncBase, "vault", null, wasm, tree);
    check(rootFetches === 1, "empty server root was not fetched on first sync");
    check(treeBuilds === 1, "empty local tree was not bootstrapped");
    check(result.newRootHash === "empty-server-root", "empty server root hash was not adopted");
    check(result.treeParity === true, "empty first sync did not establish exact parity");
}

async function ignoredUpsertsRemainExplicitRemoteOmissions(): Promise<void> {
    for (const mixed of [false, true]) {
        const ignored: FileDelta = {
            action: "added", path: "ignored/blob.bin", hash: "ignored-hash", size: 4, mtime_ms: 2,
        };
        const kept: FileDelta = {
            action: "added", path: "kept.md", hash: "kept-hash", size: 4, mtime_ms: 3,
        };
        let contentFetches = 0;
        let fence = false;
        let checkpoints = 0;
        const api = {
            getDiff: async () => mixed ? [ignored, kept] : [ignored],
            getRoot: async () => new Uint8Array([1]),
            getContent: async () => { contentFetches++; throw new Error("omitted/cache-hit path fetched"); },
        } as any;
        const io = {
            stat: async (path: string) => path === kept.path ? { mtime: 3, size: 4 } : null,
            getAbsolutePath: () => null,
            readFile: async () => new Uint8Array([1, 2, 3, 4]),
        } as any;
        const syncBase = { entryCount: () => 0,
            setVerifiedBaseRequired(value: boolean) {
                if (fence === value) return false;
                fence = value;
                return true;
            },
            checkpoint: async () => { checkpoints++; },
            getEntry: (path: string) => path === kept.path
                ? { hash: kept.hash, mtime: 3, size: 4 }
                : null,
            getTreeMtime: () => 3,
            setEntry: () => {},
            removeEntry: () => {},
            setLastSyncTimestamp: () => {},
            save: async () => {},
        } as any;
        class Hasher {
            update(): void {}
            finalize(): string { return "kept-hash"; }
            free(): void {}
        }
        const wasm = { wasm_root_hash_from_bytes: () => "server-root", Hasher } as any;
        const result = await pull(
            api, io, syncBase, "vault", null, wasm, null,
            undefined, undefined, undefined,
            (path) => path.startsWith("ignored/"),
        );
        check(result.remoteOmissionCount === 1,
            `${mixed ? "mixed" : "all-ignored"} pull lost its remote omission`);
        check(result.deferredCount === 0, "ignored omission was confused with a fetch failure");
        check(result.applied === (mixed ? 1 : 0), "kept cache hit was not accounted independently");
        check(result.downloaded === 0 && contentFetches === 0, "ignored/cache-hit pull fetched content");
        check(fence && checkpoints >= 1, "fresh ignored pull lacked a durable base fence");
    }
}

async function editArrivingDuringDownloadDefersRemoteWrite(): Promise<void> {
    let dirty = false;
    let writes = 0;
    const api = {
        getDiff: async () => [{
            action: "added",
            path: "live.md",
            hash: "remote-hash",
            size: 4,
            mtime_ms: 7,
        }],
        getContent: async () => {
            dirty = true; // editor event landed while the request was in flight
            return new Uint8Array([1, 2, 3, 4]);
        },
        getRoot: async () => new Uint8Array([1]),
    } as any;
    const io = {
        stat: async () => null,
        writeFile: async () => { writes++; },
        createFileExclusive: async (_path: string, _bytes: Uint8Array, _perf?: unknown, guard?: () => Promise<void>) => {
            if (guard) await guard();
            if (writes) throw new Error("destination exists");
            writes++;
        },
        exists: async () => false,
        deleteFile: async () => {},
        getAbsolutePath: () => null,
    } as any;
    const syncBase = { entryCount: () => 0,
        getEntry: () => null,
        getTreeMtime: () => null,
        setEntry: () => {},
        removeEntry: () => {},
        checkpoint: async () => {},
        setLastSyncTimestamp: () => {},
        save: async () => {},
    } as any;
    const tree = transactionalTree({
        root_hash_hex: () => "local-root",
        delete_batch: () => {},
        update_batch: () => {},
    });
    const wasm = {
        wasm_root_hash_from_bytes: () => "server-root",
        wasm_hash: () => "remote-hash",
    } as any;

    const result = await pull(
        api,
        io,
        syncBase,
        "vault",
        "base-root",
        wasm,
        tree,
        undefined,
        undefined,
        { has: () => dirty },
    );
    check(writes === 0, "remote bytes overwrote an edit that arrived during download");
    check(result.deferredCount === 1, "mid-download local edit was not deferred");
    check(result.localDeferredCount === 1, "mid-download deferral lost its local reason");

    api.getContent = async () => new Uint8Array([1, 2, 3, 4]);
    let baseUpdates = 0;
    syncBase.setEntry = () => { baseUpdates++; };
    for (const change of ["edited", "removed", "resized"]) {
        writes = 0;
        dirty = false;
        io.stat = async () => {
            if (!writes || change === "removed") return null;
            dirty = change === "edited";
            return { mtime: 8, size: change === "resized" ? 9 : 4 };
        };
        const raced = await pull(api, io, syncBase, "vault", "base-root", wasm, tree,
            undefined, undefined, { has: () => dirty });
        check(writes === 1 && raced.deferredCount === 1 && baseUpdates === 0 &&
            raced.localDeferredCount === (change === "edited" ? 1 : 0) &&
            raced.unverifiedCount === (change === "edited" ? 0 : 1),
            `post-write ${change} file was recorded as a verified download`);
    }

    writes = 0;
    dirty = false;
    io.stat = async () => writes ? { mtime: 8, size: 4 } : null;
    const lateEdit = await pull(api, io, syncBase, "vault", "base-root", wasm, tree,
        undefined, undefined, { has: () => dirty }, undefined, undefined,
        async () => { if (writes) dirty = true; });
    check(writes === 1 && lateEdit.localDeferredCount === 1 && baseUpdates === 0,
        "edit delivered during batch settlement advanced the sync base");
}

async function untrackedLocalCollisionIsPreservedBeforePullWrite(): Promise<void> {
    const moves: Array<[string, string]> = [];
    const preserved = new Set<string>();
    let writes = 0, present = true;
    const api = {
        getDiff: async () => [{
            action: "added",
            path: "doc.md",
            hash: "remote-hash",
            size: 4,
            mtime_ms: 7,
        }],
        getContent: async () => new Uint8Array([1, 2, 3, 4]),
        getRoot: async () => new Uint8Array([1]),
    } as any;
    const io = {
        stat: async (path: string) => (path === "doc.md" && present) || preserved.has(path) ? { mtime: 5, size: 4 } : null,
        readFile: async () => new Uint8Array([9, 9, 9, 9]),
        writeFile: async () => { writes++; },
        copyFileExclusive: async (from: string, to: string) => { moves.push([from, to]); preserved.add(to); },
        trashLocal: async () => { present = false; },
        retireFile: retireMemory,
        createFileExclusive: async (_path: string, _bytes: Uint8Array, _perf?: unknown, guard?: () => Promise<void>) => {
            if (guard) await guard();
            if (present) throw new Error("destination exists");
            present = true; writes++;
        },
        exists: async (path: string) => (path === "doc.md" && present) || preserved.has(path),
        deleteFile: async () => {},
        getAbsolutePath: () => null,
    } as any;
    const syncBase = { entryCount: () => 0,
        getEntry: () => null,
        getTreeMtime: () => null,
        setEntry: () => {},
        removeEntry: () => {},
        checkpoint: async () => {},
        setLastSyncTimestamp: () => {},
        save: async () => {},
    } as any;
    const tree = transactionalTree({
        root_hash_hex: () => "local-root",
        delete_batch: () => {},
        update_batch: () => {},
    });
    class Hasher {
        update(): void {}
        finalize(): string { return "local-hash"; }
        free(): void {}
    }
    const wasm = {
        wasm_root_hash_from_bytes: () => "server-root",
        wasm_hash: (bytes: Uint8Array) => bytes[0] === 9 ? "local-hash" : "remote-hash",
        Hasher,
    } as any;

    await pull(api, io, syncBase, "vault", "base-root", wasm, tree);
    check(moves.length === 1 && moves[0][0] === "doc.md", "untracked local file was not preserved");
    check(moves[0][1].includes("(conflict local-before-pull "), "preserved file used an invisible name");
    check(writes === 1, "remote file was not installed after preserving local bytes");

    for (const boundary of ["lookup", "rename"]) {
        let dirty = false;
        moves.length = 0;
        preserved.clear();
        writes = 0;
        present = true;
        io.exists = async (path: string) => {
            if (boundary === "lookup" && path !== "doc.md") dirty = true;
            return path === "doc.md";
        };
        io.copyFileExclusive = async (from: string, to: string) => {
            moves.push([from, to]);
            preserved.add(to);
            if (boundary === "rename") dirty = true;
        };
        const raced = await pull(api, io, syncBase, "vault", "base-root", wasm, tree,
            undefined, undefined, { has: () => dirty });
        check(writes === 0 && raced.localDeferredCount === 1, `edit during conflict ${boundary} was overwritten`);
        check(moves.length === (boundary === "lookup" ? 0 : 1), "conflict move crossed local edit");
    }
}

async function unchangedBaseIsReplacedWithoutConflictCopy(): Promise<void> {
    let moves = 0;
    let writes = 0;
    let bytes: Uint8Array = new Uint8Array([5, 5, 5, 5]);
    const trace = new PerfTrace({ monitorEventLoop: false });
    const operation = trace.begin("pull");
    const api = {
        getDiff: async () => [{
            action: "modified",
            path: "doc.md",
            hash: "remote-hash",
            size: 4,
            mtime_ms: 8,
        }],
        getContent: async () => new Uint8Array([1, 2, 3, 4]),
        getRoot: async () => new Uint8Array([1]),
    } as any;
    const io = {
        stat: async () => ({ mtime: 5, size: 4 }),
        readFile: async () => bytes,
        writeFile: async (_path: string, value: Uint8Array) => { writes++; bytes = value; },
        processText: async (_path: string, update: (current: string) => string) => {
            bytes = new TextEncoder().encode(update(new TextDecoder().decode(bytes))); writes++;
        },
        copyFileExclusive: async () => { moves++; },
        trashLocal: async () => { moves++; },
        retireFile: retireMemory,
        exists: async (path: string) => path === "doc.md",
        deleteFile: async () => {},
        getAbsolutePath: () => null,
    } as any;
    const syncBase = { entryCount: () => 0,
        getEntry: () => ({ hash: "base-hash", mtime: 5, size: 4 }),
        getTreeMtime: () => 5,
        setEntry: () => {},
        removeEntry: () => {},
        checkpoint: async () => {},
        setLastSyncTimestamp: () => {},
        save: async () => {},
    } as any;
    const tree = transactionalTree({
        root_hash_hex: () => "local-root",
        delete_batch: () => {},
        update_batch: () => {},
    });
    class Hasher {
        private first = 0;
        update(value: Uint8Array): void { this.first = value[0]; }
        finalize(): string { return this.first === 5 ? "base-hash" : "remote-hash"; }
        free(): void {}
    }
    const wasm = {
        wasm_root_hash_from_bytes: () => "server-root",
        wasm_hash: (value: Uint8Array) => value[0] === 5 ? "base-hash" : "remote-hash",
        Hasher,
    } as any;

    await pull(
        api,
        io,
        syncBase,
        "vault",
        "base-root",
        wasm,
        tree,
        undefined,
        undefined,
        undefined,
        undefined,
        operation,
    );
    operation.finish();
    check(moves === 0, "unchanged sync base was preserved as a false conflict");
    check(writes === 1, "remote modification did not replace the unchanged base");
    const record = trace.recent()[0];
    check(record.filesTotal === 1, "pull trace lost delta count");
    check(record.bytesTotal === 4, "pull trace lost delta bytes");
    check(record.filesCompleted === 1, "pull trace lost applied file count");
    check(record.bytesTransferred === 4, "pull trace lost downloaded bytes");
    check(record.phases.download !== undefined, "pull trace missed download phase");
    check(record.phases.apply !== undefined, "pull trace missed apply phase");
}

async function offlineEditSurvivesRemoteDelete(): Promise<void> {
    let diskDeletes = 0;
    let baseRemovals = 0;
    let treeDeletes = 0;
    const api = {
        getDiff: async () => [{ action: "deleted", path: "doc.md" }],
        getRoot: async () => new Uint8Array([1]),
    } as any;
    const io = {
        stat: async () => ({ mtime: 2, size: 4 }),
        readFile: async () => new Uint8Array([9, 9, 9, 9]),
        getAbsolutePath: () => null,
        deleteFile: async () => { diskDeletes++; },
    } as any;
    const syncBase = { entryCount: () => 0,
        getEntry: () => ({ hash: "base-hash", mtime: 1, size: 4 }),
        getTreeMtime: () => 1,
        removeEntry: () => { baseRemovals++; },
        checkpoint: async () => {},
        setLastSyncTimestamp: () => {},
        save: async () => {},
    } as any;
    const tree = transactionalTree({
        root_hash_hex: () => "base-root",
        delete_batch: () => { treeDeletes++; },
        update_batch: () => {},
    });
    class Hasher {
        update(): void {}
        finalize(): string { return "local-hash"; }
        free(): void {}
    }
    const wasm = {
        wasm_root_hash_from_bytes: () => "server-root",
        Hasher,
    } as any;

    const result = await pull(api, io, syncBase, "vault", "base-root", wasm, tree);
    check(diskDeletes === 0, "remote delete erased an offline local edit");
    check(baseRemovals === 0, "deferred delete removed the honest sync base");
    check(treeDeletes === 0, "deferred delete advanced the Merkle tree");
    check(result.deferredCount === 1, "offline edit was not deferred from remote delete");
    check(result.localDeferredCount === 1, "offline delete deferral lost its local reason");
    check(result.unverifiedCount === 0, "verified local edit was classified as unverified");
    io.readFile = async () => { throw new Error("injected read failure"); };
    const unreadable = await pull(api, io, syncBase, "vault", "base-root", wasm, tree);
    check(unreadable.deferredCount === 1 && unreadable.localDeferredCount === 0 && unreadable.unverifiedCount === 1,
        "read failure was reported as a verified local edit");
    check(diskDeletes === 0 && baseRemovals === 0, "unverified delete touched local or base state");
}

async function remoteDeleteChecksLocalRecreation(recreated: boolean): Promise<void> {
    const dirty = new Set<string>();
    let present = true;
    let diskDeletes = 0;
    let baseRemovals = 0;
    let treeDeletes = 0;
    const api = {
        getDiff: async () => [{ action: "deleted", path: "doc.md" }],
        getRoot: async () => new Uint8Array([1]),
    } as any;
    const io = {
        stat: async () => present ? { mtime: 1, size: 4 } : null,
        readFile: async () => new Uint8Array([1, 1, 1, 1]),
        getAbsolutePath: () => null,
        trashLocal: async () => {
            diskDeletes++;
            present = recreated;
            if (recreated) dirty.add("doc.md");
        },
        retireFile: retireMemory,
    } as any;
    const syncBase = { entryCount: () => 0,
        getEntry: () => ({ hash: "base-hash", mtime: 1, size: 4 }),
        getTreeMtime: () => 1,
        removeEntry: () => { baseRemovals++; },
        checkpoint: async () => {},
        setLastSyncTimestamp: () => {},
        save: async () => {},
    } as any;
    const tree = transactionalTree({
        root_hash_hex: () => "base-root",
        delete_batch: () => { treeDeletes++; },
        update_batch: () => {},
    });
    const wasm = {
        wasm_root_hash_from_bytes: () => "server-root",
        Hasher: class { update(): void {} finalize(): string { return "base-hash"; } free(): void {} },
    } as any;

    const result = await pull(api, io, syncBase, "vault", "base-root", wasm, tree, undefined, undefined, dirty);
    check(diskDeletes === 1, "unchanged synced file was not deleted");
    if (recreated) {
        check(baseRemovals === 0, "recreated file lost its merge base");
        check(treeDeletes === 0, "recreated file was removed from the tree");
        check(result.applied === 0 && result.localDeferredCount === 1, "recreation was not deferred");
        return;
    }
    check(baseRemovals === 1, "applied delete did not update sync-base");
    check(treeDeletes === 1, "applied delete did not update the Merkle tree");
    check(result.applied === 1, "applied delete was not counted");
    check(result.deferredCount === 0, "unchanged delete was falsely deferred");
}

async function failedTreeRebaseAbortsCandidate(): Promise<void> {
    let present = true;
    let active = false;
    let begins = 0;
    let aborts = 0;
    let commits = 0;
    let candidateDeletes = 0;
    let rootFetches = 0;
    let baseSaves = 0;
    const failure = new Error("injected candidate rebase failure");
    const api = {
        getDiff: async () => [{ action: "deleted", path: "doc.md" }],
        getRoot: async () => { rootFetches++; return new Uint8Array([1]); },
    } as any;
    const io = {
        stat: async () => present ? { mtime: 1, size: 4 } : null,
        readFile: async () => new Uint8Array([1, 1, 1, 1]), getAbsolutePath: () => null,
        deleteFile: async () => {},
        trashLocal: async () => { present = false; },
        retireFile: retireMemory,
    } as any;
    const syncBase = { entryCount: () => 0,
        getEntry: () => ({ hash: "base-hash", mtime: 1, size: 4 }),
        getTreeMtime: () => 1,
        removeEntry: () => {},
        checkpoint: async () => {},
        setLastSyncTimestamp: () => {},
        save: async () => { baseSaves++; },
    } as any;
    const tree = {
        root_hash_hex: () => "base-root",
        begin_candidate: () => {
            check(!active, "candidate was already active");
            begins++;
            active = true;
        },
        has_candidate: () => active,
        candidate_delete_batch: () => {
            candidateDeletes++;
            throw failure;
        },
        candidate_update_batch: () => {},
        commit_candidate: () => {
            commits++;
            active = false;
        },
        abort_candidate: () => {
            aborts++;
            active = false;
        },
        delete_batch: () => { throw new Error("legacy committed delete used"); },
        update_batch: () => { throw new Error("legacy committed update used"); },
    } as any;
    const wasm = {
        Hasher: class { update(): void {} finalize(): string { return "base-hash"; } free(): void {} }, wasm_root_hash_from_bytes: () => "server-root",
    } as any;

    let rejected: unknown;
    try {
        await pull(api, io, syncBase, "vault", "base-root", wasm, tree);
    } catch (error) {
        rejected = error;
    }
    check(rejected instanceof PullTreeRebaseError, "failed pull rebase did not propagate its typed repair fence");
    check((rejected as PullTreeRebaseError).rebaseCause === failure,
        "failed pull rebase lost its original failure witness");
    check(begins === 1, "pull rebase did not open exactly one candidate");
    check(candidateDeletes === 1, "pull rebase did not mutate the candidate tree");
    check(aborts === 1, "failed pull rebase did not abort its candidate");
    check(commits === 0, "failed pull rebase committed a partial tree");
    check(!active, "failed pull rebase leaked an active candidate");
    check(rootFetches === 0, "failed pull rebase fetched a root that could be falsely adopted");
    check(baseSaves === 0, "failed pull rebase checkpointed an unverified root/base state");
}

async function admittedV2RebaseRefusalRetiresAndRetriesFromCapacity(): Promise<void> {
    const native = admittedV2PullTree();
    const admission = new RootTreeResidentAdmission({ capacityBytes: native.plan.peakAdmissionBytes - 1 });
    let present = true, diffCalls = 0, rootFetches = 0, checkpoints = 0, saves = 0, timestamps = 0;
    let statCalls = 0, hostTurns = 0, liveEditArrived = false;
    const api = {
        getDiff: async () => { diffCalls++; return [{ action: "deleted", path: "doc.md" }]; },
        getRoot: async () => { rootFetches++; return new Uint8Array([2]); },
    } as any;
    const io = {
        stat: async () => { statCalls++; return present ? { mtime: 1, size: 4 } : null; },
        readFile: async () => new Uint8Array([1, 1, 1, 1]), getAbsolutePath: () => null,
        deleteFile: async () => { present = false; },
        trashLocal: async () => { present = false; },
        retireFile: retireMemory,
    } as any;
    let baseEntryPresent = true;
    const syncBase = { entryCount: () => 0,
        getEntry: () => baseEntryPresent ? { hash: "base-hash", mtime: 1, size: 4 } : null,
        getTreeMtime: () => 1,
        removeEntry: () => { baseEntryPresent = false; },
        checkpoint: async () => { checkpoints++; },
        setLastSyncTimestamp: () => { timestamps++; },
        save: async () => { saves++; },
    } as any;
    const wasm = { Hasher: class { update(): void {} finalize(): string { return "base-hash"; } free(): void {} }, wasm_root_hash_from_bytes: () => "server-root" } as any;
    let ownerCurrent = true;
    let holdRetirement = false;
    let retirementEnteredResolve!: () => void;
    let releaseRetirementResolve!: () => void;
    const retirementEntered = new Promise<void>(resolve => { retirementEnteredResolve = resolve; });
    const releaseRetirement = new Promise<void>(resolve => { releaseRetirementResolve = resolve; });
    const context = {
        residentAdmission: admission,
        cooperate: async () => {
            hostTurns++;
            // This models a newer editor event after remote disk/base apply.
            // Rebase must not re-read disk and fold that live overlay into its
            // remote-base candidate.
            liveEditArrived = true;
            await Promise.resolve();
        },
        cooperateRetirement: async () => {
            if (!holdRetirement) return;
            retirementEnteredResolve();
            await releaseRetirement;
        },
        assertCurrent: () => { check(ownerCurrent, "admitted pull resumed a stale tree owner"); },
    };
    const run = () => pull(api, io, syncBase, "vault", "base-root", wasm, native.tree,
        undefined, undefined, undefined, undefined, undefined, undefined, context);
    try {
        const cleanupFailure = new Error("injected retained pull mutation cleanup");
        native.control.retirementFailure = cleanupFailure;
        let refusal: unknown;
        try { await run(); } catch (error) { refusal = error; }
        check(refusal instanceof PullTreeRebaseError, "V2 admission refusal escaped the pull repair fence");
        check((refusal as PullTreeRebaseError).rebaseCause instanceof CandidateMutationOutputAdmissionDeniedError,
            "V2 pull did not fail at the output admission barrier");
        check(native.committed.has("doc.md"), "refused V2 mutation changed the committed tree");
        check(native.tree.has_candidate() === true,
            "failed retirement discarded the quarantined candidate before exact cleanup retry");
        check(admission.snapshot().ledger.usedBytes === 0, "refused V2 mutation leaked its reservation");
        check(rootFetches === 0 && saves === 0 && timestamps === 0,
            "refused V2 mutation advanced root/timestamp persistence");
        check(checkpoints === 1 && !baseEntryPresent && !present,
            "refusal test did not retain the legitimately applied remote disk/base row");
        check(native.stats.begins === 1 && native.stats.resumes === 0 &&
            native.stats.retirements >= 1 && native.stats.aborts === 0,
        "failed cleanup did not retain the exact candidate abort debt");

        native.control.retirementFailure = null;
        admission.setCapacity(native.plan.peakAdmissionBytes);
        holdRetirement = true;
        const statsBeforeRetry = statCalls;
        const retry = run();
        await retirementEntered;
        check(diffCalls === 1 && rootFetches === 0 && statCalls === statsBeforeRetry,
            "retry crossed transport or disk before retained mutation cleanup");
        holdRetirement = false;
        releaseRetirementResolve();
        const result = await retry;
        check(result.treeParity === true, "capacity retry did not reproduce the server root");
        check(native.committed.size === 0 && native.tree.has_candidate() === false,
            "capacity retry did not atomically commit the remote deletion");
        check(native.stats.begins === 2 && native.stats.resumes === 1 && native.stats.finishes === 1 &&
            native.stats.retirements >= 3 && native.stats.commits === 1 && native.stats.aborts === 1,
        "capacity retry did not preserve exact V2 mutation lifecycle counts");
        check(admission.snapshot().residentBytes === 50,
            "successful V2 pull did not retain the Ready-sized resident cohort");
        check(diffCalls === 2 && rootFetches === 1 && saves === 1 && timestamps === 1,
            "capacity retry advanced pull bookkeeping more than once");
        check(statCalls === statsBeforeRetry + 2 && liveEditArrived && hostTurns >= 4,
            "admitted mutation reread disk after a live edit or failed to yield");
        ownerCurrent = false;
        admission.releaseResidentAfterFree(native.tree);
    } finally {
        releaseRetirementResolve();
        admission.close();
    }
}

async function admittedPullExactSettlementReleasesEmptyGraph(): Promise<void> {
    const native = admittedV2PullTree();
    const admission = new RootTreeResidentAdmission({ capacityBytes: 190 });
    const initial = admission.reserve(native.tree, { peakBytes: 100, residentBytes: 100 })!;
    admission.ready(initial); admission.releaseRetired(admission.publish(initial));
    const settlement = native.enableSettlementOutput(admission);
    let present = true, baseEntryPresent = true, rootFetches = 0, saves = 0;
    const result = await pull({
        getDiff: async () => [{ action: "deleted", path: "doc.md" }],
        getRoot: async () => { rootFetches++; return new Uint8Array([2]); },
    } as any, {
        stat: async () => present ? { mtime: 1, size: 4 } : null,
        readFile: async () => new Uint8Array([1, 1, 1, 1]), getAbsolutePath: () => null,
        deleteFile: async () => { present = false; },
        trashLocal: async () => { present = false; },
        retireFile: retireMemory,
    } as any, {
        getEntry: () => baseEntryPresent ? { hash: "base-hash", mtime: 1, size: 4 } : null,
        getTreeMtime: () => 1,
        removeEntry: () => { baseEntryPresent = false; },
        checkpoint: async () => {}, setLastSyncTimestamp: () => {},
        save: async () => { saves++; },
    } as any, "vault", "base-root", {
        Hasher: class { update(): void {} finalize(): string { return "base-hash"; } free(): void {} }, wasm_root_hash_from_bytes: () => "server-root",
    } as any, native.tree, undefined, undefined, undefined, undefined, undefined, undefined, {
        residentAdmission: admission,
        cooperate: async () => { await Promise.resolve(); },
        cooperateRetirement: async () => { await Promise.resolve(); },
        assertCurrent: () => {},
    });
    check(result.treeParity === true && native.committed.size === 0,
        "proof-enabled pull did not commit the exact remote graph");
    check(rootFetches === 1 && saves === 1 && !present && !baseEntryPresent,
        "proof-enabled pull skipped or repeated durable remote bookkeeping");
    check(settlement.commits === 1 && settlement.aborts === 0 && settlement.legacy === 0,
        "proof-enabled pull did not use exactly one atomic commit");
    const snapshot = admission.snapshot();
    check(snapshot.residentBytes === 0 && snapshot.ledger.usedBytes === 0 &&
        snapshot.ledger.activeLeases === 0,
    "empty committed V2 graph retained its obsolete admitted output charge");
    admission.releaseResidentAfterFree(native.tree); admission.close();
}

async function candidateOpenRootAdmissionGatesActualPullAndSettlesExactly(): Promise<void> {
    for (const denied of [true, false]) {
        const native = admittedV2PullTree();
        const admission = new RootTreeResidentAdmission({ capacityBytes: denied ? 129 : 220 });
        const initial = admission.reserve(native.tree, { peakBytes: 100, residentBytes: 100 })!;
        admission.ready(initial); admission.releaseRetired(admission.publish(initial));
        const settlement = native.enableSettlementOutput(admission);
        const open = native.enableOpenRoot(admission);
        let present = true, baseEntryPresent = true, rootFetches = 0, saves = 0;
        let checkpoints = 0, timestamps = 0, cooperativeTurns = 0;
        let result: Awaited<ReturnType<typeof pull>> | undefined, rejected: unknown;
        try {
            try {
                result = await pull({
                    getDiff: async () => [{ action: "deleted", path: "doc.md" }],
                    getRoot: async () => { rootFetches++; return new Uint8Array([2]); },
                } as any, {
                    stat: async () => present ? { mtime: 1, size: 4 } : null,
        readFile: async () => new Uint8Array([1, 1, 1, 1]), getAbsolutePath: () => null,
                    deleteFile: async () => { present = false; },
                    trashLocal: async () => { present = false; },
                    retireFile: retireMemory,
                } as any, {
                    getEntry: () => baseEntryPresent ? { hash: "base-hash", mtime: 1, size: 4 } : null,
                    getTreeMtime: () => 1,
                    removeEntry: () => { baseEntryPresent = false; },
                    checkpoint: async () => { checkpoints++; },
                    setLastSyncTimestamp: () => { timestamps++; },
                    save: async () => { saves++; },
                } as any, "vault", "base-root", {
                    Hasher: class { update(): void {} finalize(): string { return "base-hash"; } free(): void {} }, wasm_root_hash_from_bytes: () => "server-root",
                } as any, native.tree, undefined, undefined, undefined, undefined, undefined, undefined, {
                    residentAdmission: admission,
                    cooperate: async () => { cooperativeTurns++; await Promise.resolve(); },
                    cooperateRetirement: async () => { cooperativeTurns++; await Promise.resolve(); },
                    assertCurrent: () => {},
                });
            } catch (error) { rejected = error; }
            check(open.begins === 1 && open.plans === 1 && open.retirements === 1,
                "actual pull did not use and drain the new candidate-open ABI exactly once");
            check(!hasPendingTreeReachabilityRetirement(native.tree) && !native.tree.has_candidate(),
                "actual pull retained candidate-open cleanup or a live candidate after its terminal result");
            check(checkpoints === 1 && !present && !baseEntryPresent,
                "candidate-open outcome lost the legitimately applied remote disk/base row");
            if (denied) {
                check(rejected instanceof PullTreeRebaseError &&
                    rejected.rebaseCause instanceof CandidateOpenRootAdmissionDeniedError,
                "candidate-open denial did not propagate the exact typed pull repair gate");
                const cause = (rejected as PullTreeRebaseError).rebaseCause as CandidateOpenRootAdmissionDeniedError;
                check(cause.requestedBytes === open.total && cause.usedBytes === 100 && cause.capacityBytes === 129,
                    "pull root admission refused the wrong requested owner");
                check(result === undefined && open.resumes === 0 && open.finishes === 0 && open.cancels === 1,
                    "denied root clone reached native resume or rebase publication");
                check(native.stats.begins === 0 && native.stats.commits === 0 && native.stats.aborts === 0 &&
                    settlement.commits === 0 && settlement.aborts === 0 && native.committed.has("doc.md"),
                "root denial changed committed state or reached downstream mutation/settlement");
                check(rootFetches === 0 && saves === 0 && timestamps === 0,
                    "root denial fetched/adopted/checkpointed an unverified server root");
                check(admission.snapshot().ledger.usedBytes === 100 && admission.snapshot().residentBytes === 100,
                    "root denial released old resident ownership or leaked a new reservation");
            } else {
                check(rejected === undefined && result?.treeParity === true && native.committed.size === 0,
                    "admitted root open did not complete actual pull's exact rebase");
                check(open.resumes === 1 && open.finishes === 1 && open.cancels === 0 &&
                    native.stats.resumes === 1 && native.stats.finishes === 1 && native.stats.retirements === 1,
                "successful pull skipped/repeated root allocation or mutation cleanup");
                check(settlement.commits === 1 && settlement.aborts === 0 && settlement.legacy === 0,
                    "opened root did not pass through exactly one atomic terminal settlement");
                const memory = admission.snapshot();
                check(memory.privateAttempts === 0 && memory.retiringOwners === 0 &&
                    memory.privateBytes === 0 && memory.retiringBytes === 0 &&
                    memory.residentBytes === open.identity && memory.ledger.usedBytes === open.identity &&
                    memory.ledger.activeLeases === 1 && memory.ledger.peakUsedBytes === 220,
                "empty stable graph did not retain exactly its surviving root IDs after old+root+mutation admission");
                check(rootFetches === 1 && saves === 1 && timestamps === 1 && cooperativeTurns >= 4,
                    "successful admitted open skipped final pull bookkeeping or cooperation");
            }
            native.tree.free();
            admission.releaseResidentAfterFree(native.tree);
            const freed = admission.snapshot();
            check(freed.ledger.usedBytes === 0 && freed.ledger.activeLeases === 0 &&
                freed.privateAttempts === 0 && freed.retiringOwners === 0 && freed.residentTrees === 0,
            "candidate-open pull outcome leaked charged ownership after proven free");
        } finally { admission.close(); }
    }
}

async function stoppedAfterAdmittedCommitCannotFetchOrAdoptRoot(): Promise<void> {
    const native = admittedV2PullTree();
    const admission = new RootTreeResidentAdmission({ capacityBytes: native.plan.peakAdmissionBytes });
    const controller = new AbortController();
    const stopped = new Error("stopped after admitted pull commit");
    native.control.afterCommit = () => { queueMicrotask(() => controller.abort(stopped)); };
    let present = true, rootFetches = 0, saves = 0, timestamps = 0;
    const api = {
        getDiff: async () => [{ action: "deleted", path: "doc.md" }],
        getRoot: async () => { rootFetches++; return new Uint8Array([2]); },
    } as any;
    const io = {
        stat: async () => present ? { mtime: 1, size: 4 } : null,
        readFile: async () => new Uint8Array([1, 1, 1, 1]), getAbsolutePath: () => null,
        deleteFile: async () => { present = false; },
        trashLocal: async () => { present = false; },
        retireFile: retireMemory,
    } as any;
    let baseEntryPresent = true, checkpoints = 0;
    const syncBase = { entryCount: () => 0,
        getEntry: () => baseEntryPresent ? { hash: "base-hash", mtime: 1, size: 4 } : null,
        getTreeMtime: () => 1,
        removeEntry: () => { baseEntryPresent = false; },
        checkpoint: async () => { checkpoints++; },
        setLastSyncTimestamp: () => { timestamps++; },
        save: async () => { saves++; },
    } as any;
    try {
        let rejected: unknown;
        try {
            await pull(api, io, syncBase, "vault", "base-root",
                { Hasher: class { update(): void {} finalize(): string { return "base-hash"; } free(): void {} }, wasm_root_hash_from_bytes: () => "server-root" } as any, native.tree,
                undefined, undefined, undefined, undefined, undefined, undefined, {
                    signal: controller.signal,
                    residentAdmission: admission,
                    cooperate: async () => { await Promise.resolve(); },
                    cooperateRetirement: async () => { await Promise.resolve(); },
                    assertCurrent: () => {},
                });
        } catch (error) { rejected = error; }
        check(rejected === stopped, "post-commit stop did not preserve its exact operation reason");
        check(native.stats.commits === 1 && native.stats.aborts === 0 && native.committed.size === 0,
            "post-commit stop rolled back or lost the valid committed remote graph");
        check(rootFetches === 0 && saves === 0 && timestamps === 0,
            "stale post-commit continuation fetched or adopted a server root");
        check(checkpoints === 1 && !baseEntryPresent && !present,
            "post-commit stop lost the already durable remote disk/base change");
        check(admission.snapshot().residentBytes === 50,
            "post-commit stop released candidate output still owned by the committed tree");
        admission.releaseResidentAfterFree(native.tree);
    } finally {
        admission.close();
    }
}

async function synchronousStopDuringFinalCandidateWitnessCannotCommit(): Promise<void> {
    const native = admittedV2PullTree();
    const admission = new RootTreeResidentAdmission({ capacityBytes: native.plan.peakAdmissionBytes });
    const controller = new AbortController();
    const stopped = new Error("stopped inside final pull candidate witness");
    native.control.abortOnSecondPostRetirementRevisionRead = () => controller.abort(stopped);
    let present = true, rootFetches = 0, saves = 0, timestamps = 0;
    const api = {
        getDiff: async () => [{ action: "deleted", path: "doc.md" }],
        getRoot: async () => { rootFetches++; return new Uint8Array([2]); },
    } as any;
    const io = {
        stat: async () => present ? { mtime: 1, size: 4 } : null,
        readFile: async () => new Uint8Array([1, 1, 1, 1]), getAbsolutePath: () => null,
        deleteFile: async () => { present = false; },
        trashLocal: async () => { present = false; },
        retireFile: retireMemory,
    } as any;
    let baseEntryPresent = true, checkpoints = 0;
    const syncBase = { entryCount: () => 0,
        getEntry: () => baseEntryPresent ? { hash: "base-hash", mtime: 1, size: 4 } : null,
        getTreeMtime: () => 1,
        removeEntry: () => { baseEntryPresent = false; },
        checkpoint: async () => { checkpoints++; },
        setLastSyncTimestamp: () => { timestamps++; },
        save: async () => { saves++; },
    } as any;
    try {
        let rejected: unknown;
        try {
            await pull(api, io, syncBase, "vault", "base-root",
                { Hasher: class { update(): void {} finalize(): string { return "base-hash"; } free(): void {} }, wasm_root_hash_from_bytes: () => "server-root" } as any, native.tree,
                undefined, undefined, undefined, undefined, undefined, undefined, {
                    signal: controller.signal,
                    residentAdmission: admission,
                    cooperate: async () => { await Promise.resolve(); },
                    cooperateRetirement: async () => { await Promise.resolve(); },
                    assertCurrent: () => {},
                });
        } catch (error) { rejected = error; }
        check(rejected instanceof PullTreeRebaseError && rejected.rebaseCause === stopped,
            "synchronous final-witness stop lost its typed pull repair fence");
        check(native.stats.commits === 0 && native.stats.aborts === 1 && native.committed.has("doc.md"),
            "synchronous final-witness stop committed or leaked its stale candidate");
        check(rootFetches === 0 && saves === 0 && timestamps === 0,
            "synchronous final-witness stop advanced root bookkeeping");
        check(checkpoints === 1 && !baseEntryPresent && !present,
            "synchronous final-witness stop lost the durable remote base change");
        check(admission.snapshot().residentBytes === 50,
            "synchronous final-witness stop released resident output still owned by the tree store");
        admission.releaseResidentAfterFree(native.tree);
    } finally {
        admission.close();
    }
}

async function admittedPullNeverAbortsAReplacementCandidate(): Promise<void> {
    const native = admittedV2PullTree();
    const admission = new RootTreeResidentAdmission({ capacityBytes: native.plan.peakAdmissionBytes });
    let replaced = false, rootFetches = 0, saves = 0;
    const api = {
        getDiff: async () => [{ action: "deleted", path: "doc.md" }],
        getRoot: async () => { rootFetches++; return new Uint8Array([2]); },
    } as any;
    let present = true, baseEntryPresent = true;
    const io = {
        stat: async () => present ? { mtime: 1, size: 4 } : null,
        readFile: async () => new Uint8Array([1, 1, 1, 1]), getAbsolutePath: () => null,
        deleteFile: async () => { present = false; },
        trashLocal: async () => { present = false; },
        retireFile: retireMemory,
    } as any;
    const syncBase = { entryCount: () => 0,
        getEntry: () => baseEntryPresent ? { hash: "base-hash", mtime: 1, size: 4 } : null,
        getTreeMtime: () => 1,
        removeEntry: () => { baseEntryPresent = false; },
        checkpoint: async () => {},
        setLastSyncTimestamp: () => {},
        save: async () => { saves++; },
    } as any;
    try {
        let rejected: unknown;
        try {
            await pull(api, io, syncBase, "vault", "base-root",
                { Hasher: class { update(): void {} finalize(): string { return "base-hash"; } free(): void {} }, wasm_root_hash_from_bytes: () => "server-root" } as any, native.tree,
                undefined, undefined, undefined, undefined, undefined, undefined, {
                    residentAdmission: admission,
                    cooperate: async () => { await Promise.resolve(); },
                    cooperateRetirement: async () => {
                        if (!replaced && native.stats.finishes === 1) {
                            replaced = true;
                            native.replaceCandidateForTest();
                        }
                    },
                    assertCurrent: () => {},
                });
        } catch (error) { rejected = error; }
        check(rejected instanceof PullTreeRebaseError,
            "candidate replacement did not stop the stale pull transaction");
        check(replaced && native.tree.has_candidate() === true,
            "ABA fixture did not leave the replacement candidate owned");
        check(native.stats.commits === 0 && native.stats.aborts === 0,
            "stale pull committed or blindly aborted a newer candidate revision");
        check(rootFetches === 0 && saves === 0,
            "stale ABA continuation advanced root bookkeeping");
        check(native.committed.has("doc.md") && !baseEntryPresent && !present,
            "ABA handling changed the committed graph or lost applied remote state");
        native.tree.abort_candidate();
        admission.releaseResidentAfterFree(native.tree);
    } finally {
        admission.close();
    }
}

async function smallMissesUseOneVerifiedBulkDownload(): Promise<void> {
    const original = getHashTuning();
    try {
        for (const mode of ["desktop", "retune", "editing", "alias", "settle-failure"] as const) {
            configureHashTuning(hashTuningForRuntime(mode === "desktop" ? "desktop" : "mobile"));
            await verifySmallDownload(mode);
        }
    } finally { configureHashTuning(original); }
}

async function verifySmallDownload(mode: "desktop" | "retune" | "editing" | "alias" | "settle-failure"): Promise<void> {
    const hashes = Array.from({ length: 17 }, (_, index) =>
        (index + 1).toString(16).padStart(2, "0").repeat(32));
    const deltas: FileDelta[] = hashes.map((hash, index) => ({
        action: "added",
        path: `bulk-${index}.md`,
        hash,
        size: 1,
        mtime_ms: index + 1,
    }));
    if (mode === "alias") deltas[1].path = deltas[0].path.toUpperCase();
    const settled = new Map<string, boolean>();
    const published = new Set<string>();
    const failure = new Error("echo claim settlement failed");
    let active = 0, peak = 0, peakAfterChange = 0, peakReservation = 0, checkpoints = 0;
    let bulkCalls = 0;
    let singleCalls = 0;
    const api = {
        getDiff: async () => deltas,
        getObjects: async (_kind: number, requested: string[]) => {
            bulkCalls++;
            return new Map(requested.map((hash, index) => [hash, new Uint8Array([index + 1])]));
        },
        getContent: async () => {
            singleCalls++;
            throw new Error("single GET must not run");
        },
        getRoot: async () => new Uint8Array([1]),
    } as any;
    const files = new Map<string, Uint8Array>();
    const io = {
        stat: async (path: string) => {
            const data = files.get(path);
            return data ? { mtime: 10, size: data.length } : null;
        },
        writeFile: async (path: string, data: Uint8Array) => files.set(path, data.slice()),
        createFileExclusive: async (path: string, data: Uint8Array, _perf?: unknown, guard?: () => Promise<void>) => {
            if (guard) await guard(); if (files.has(path)) throw new Error("destination exists"); files.set(path, data.slice());
        },
        getAbsolutePath: () => null,
        readFile: async (path: string) => {
            peakReservation = Math.max(peakReservation, transientMemorySnapshot().usedBytes);
            peak = Math.max(peak, ++active);
            if (mode === "retune" && path === deltas[0].path) {
                // Preserve both mtime and size. The sibling still needs its own full hash.
                files.set(deltas[1].path, Uint8Array.of(1));
                configureHashTuning({ ...getHashTuning(), readConcurrency: 1 });
            }
            if (settled.size) peakAfterChange = Math.max(peakAfterChange, active);
            await Promise.resolve();
            active--;
            return files.get(path)!;
        },
        exists: async (path: string) => files.has(path),
    } as any;
    const syncBase = { entryCount: () => 0,
        getEntry: () => null,
        getTreeMtime: () => null,
        setEntry: (path: string) => published.add(path),
        checkpoint: async () => {
            checkpoints++;
            check(!active && (!files.size || settled.size === files.size), "checkpoint raced an outstanding verification");
        },
        setLastSyncTimestamp: () => {},
        save: async () => {},
    } as any;
    const tree = transactionalTree({
        root_hash_hex: () => "base-root",
        delete_batch: () => {},
        update_batch: () => {},
    });
    const wasm = {
        wasm_hash: (data: Uint8Array) => hashes[data[0] - 1],
        Hasher: class {
            private first = 0;
            update(bytes: Uint8Array): void { this.first = bytes[0]; }
            finalize(): string { return hashes[this.first - 1]; }
            free(): void {}
        },
        wasm_root_hash_from_bytes: () => "server-root",
    } as any;

    let heavyBatchPermits = 0;
    const result = await pull(
        api,
        io,
        syncBase,
        "vault",
        "base-root",
        wasm,
        tree,
        undefined,
        undefined,
        {
            has: () => false,
            editing: () => mode === "editing",
            claimEchoCreate: path => async accepted => {
                check(!active && !transientMemorySnapshot().usedBytes, "claim settled with a live verification owner");
                check(!settled.has(path), "claim settled twice");
                settled.set(path, accepted);
                if (mode === "settle-failure" && path === deltas[0].path) throw failure;
            },
        },
        undefined,
        undefined,
        async () => { heavyBatchPermits++; },
    ).catch(error => { if (error !== failure) throw error; return null; });
    const expectedPeak = mode === "desktop" ? 3 : mode === "editing" || mode === "alias" ? 1 : 2;
    check(peak === expectedPeak && peakReservation === 256 * 1024 && !transientMemorySnapshot().usedBytes,
        mode + ": verification exceeded its lane/byte allowance or ran serially");
    if (mode === "settle-failure") {
        check(!result && !checkpoints && settled.size === 2, "one failed settlement abandoned its sibling or advanced the checkpoint");
        return;
    }
    check(settled.size === hashes.length && settled.size === files.size, "unsettled verified paths");
    if (mode === "retune") {
        check(peakAfterChange === 1 && result?.downloaded === hashes.length - 1 &&
            !published.has(deltas[1].path) && settled.get(deltas[1].path) === false && files.get(deltas[1].path)?.[0] === 1,
            "verification ignored reduced read lanes or published a concurrent local edit");
        return;
    }
    check(bulkCalls === 1, "small misses were not coalesced into one bulk GET");
    check(singleCalls === 0, "bulk pull fell through to a single GET");
    check(files.size === hashes.length, "bulk pull did not apply every verified record");
    check(result?.downloaded === hashes.length, "bulk pull lost physical-file progress");
    check(heavyBatchPermits >= 3,
        "one bulk download was not split into bounded apply/echo windows");
}

async function ownedSmallBatchRetainsAllNativeSiblingsAndCheckpoint(retrySucceeds: boolean): Promise<void> {
    const hashes = ["a".repeat(64), "b".repeat(64), "c".repeat(64)];
    const deltas: FileDelta[] = hashes.map((hash, index) => ({
        action: "added", path: `owned-${index}.md`, hash, size: 1, mtime_ms: 2,
    }));
    const perApplyBytes = 64 * 1024 + 3;
    const ownerBytes = 3;
    const workBytes = 2 * perApplyBytes;
    const budget = new ResourceBudget({ capacityBytes: ownerBytes + workBytes });
    let memory: TransientWorkScope | undefined;
    let releases = 0;
    let requests = 0;
    let failedWrites = 0;
    let activeWrites = 0;
    let peakWrites = 0;
    let localRead = false;
    const deferred = () => {
        let resolve!: () => void;
        const promise = new Promise<void>((done) => { resolve = done; });
        return { promise, resolve };
    };
    const enteredWrite = deferred();
    const releaseWrites = deferred();
    const enteredCheckpoint = deferred();
    const releaseCheckpoint = deferred();
    let firstCheckpoint = true;
    const files = new Map<string, Uint8Array>([[deltas[0].path, new Uint8Array([9])]]);
    const api = {
        getDiff: async () => deltas,
        getRoot: async () => new Uint8Array([1]),
        getObjectsOwned: async (_kind: number, requested: string[]) => {
            requests++;
            check(localRead, "owned admission happened before local hash preparation");
            memory = await reserveTransientScope({ ownerBytes, workBytes }, { budget });
            const ownedMemory = memory;
            const objects = new Map(requested.map((hash) => [hash, new Uint8Array([hashes.indexOf(hash) + 1])]));
            return { objects, memory, release: () => {
                check(activeWrites === 0, "owner released while a sibling native write was alive");
                releases++;
                objects.clear();
                ownedMemory.close();
            } };
        },
        getContent: async () => { throw new Error("owned pull bypassed admission with getContent"); },
        getObjects: async () => { throw new Error("owned pull bypassed admission with getObjects"); },
    } as any;
    const io = {
        getAbsolutePath: () => null,
        stat: async (path: string) => files.has(path) ? { mtime: 1, size: files.get(path)!.length } : null,
        readFile: async (path: string) => {
            if (budget.snapshot().usedBytes) check(memory!.snapshot().work.usedBytes > 0,
                "verification read escaped the download owner's work quota");
            localRead = true;
            return files.get(path)!;
        },
        writeFile: async (path: string, data: Uint8Array) => {
            check(budget.snapshot().usedBytes > 0, "native apply started without download ownership");
            check(memory!.snapshot().work.usedBytes >= perApplyBytes, "native apply lacked copy quota");
            if (path === deltas[1].path && (failedWrites++ === 0 || !retrySucceeds)) {
                throw new Error("injected native apply failure");
            }
            activeWrites++;
            peakWrites = Math.max(peakWrites, activeWrites);
            enteredWrite.resolve();
            await releaseWrites.promise;
            files.set(path, data.slice());
            activeWrites--;
        },
        trashLocal: async (path: string) => { files.delete(path); },
        retireFile: retireMemory,
        createFileExclusive: async (path: string, data: Uint8Array, _perf?: unknown, guard?: () => Promise<void>) => {
            if (guard) await guard();
            if (files.has(path)) throw new Error("destination exists");
            await io.writeFile(path, data);
        },
        exists: async (path: string) => files.has(path),
        copyFileExclusive: async () => { throw new Error("unchanged old base must not become conflict"); },
    } as any;
    const syncBase = { entryCount: () => 0,
        getEntry: (path: string) => path === deltas[0].path ? { hash: "old-base", size: 1, mtime: 1 } : null,
        getTreeMtime: () => 1,
        setEntry: () => {},
        checkpoint: async () => {
            if (!firstCheckpoint) return;
            firstCheckpoint = false;
            check(activeWrites === 0 && budget.snapshot().usedBytes === 0,
                "checkpoint retained the drained download owner");
            enteredCheckpoint.resolve();
            await releaseCheckpoint.promise;
        },
        setLastSyncTimestamp: () => {}, save: async () => {},
    } as any;
    const wasm = {
        wasm_hash: (data: Uint8Array) => data[0] === 9 ? "old-base" : hashes[data[0] - 1],
        wasm_root_hash_from_bytes: () => "server-root",
        Hasher: class { update(): void {} finalize(): string { return "old-base"; } free(): void {} },
    } as any;
    const tree = transactionalTree({ root_hash_hex: () => "base-root", delete_batch: () => {}, update_batch: () => {} });
    const progress: string[] = [];
    const pulling = pull(api, io, syncBase, "vault", "base-root", wasm, tree, msg => progress.push(msg));
    await enteredWrite.promise;
    for (let i = 0; i < 12; i++) await Promise.resolve();
    check(releases === 0, "individual apply failure released another native consumer");
    check(peakWrites <= 2, "parallel apply exceeded admitted independent copy quota");
    releaseWrites.resolve();
    await enteredCheckpoint.promise;
    check(releases === 1 && budget.snapshot().usedBytes === 0, "download owner survived into the checkpoint");
    releaseCheckpoint.resolve();
    const result = await pulling;
    check(requests === 2 && releases === 2, "failed item retry did not use/release independent owned API");
    check(progress.some(msg => msg.startsWith("2/3 files applied")) &&
        progress.some(msg => msg.startsWith("3/3 files applied")) === retrySucceeds,
        "failed write counted as an applied file");
    check(result.deferredCount === (retrySucceeds ? 0 : 1) && files.has(deltas[1].path) === retrySucceeds, "failed file was falsely applied");
    check(files.get(deltas[2].path)?.[0] === 3, "one apply failure prevented a sibling file");
    check(budget.snapshot().usedBytes === 0, "owned pull leaked admission");
}

async function echoCanReserveAfterDownloadOwnerDrains(mode: "normal" | "edit" | "abort" | "overload"): Promise<void> {
    const capacity = 256 * 1024 + 1;
    const budget = new ResourceBudget({ capacityBytes: capacity });
    const hash = "a".repeat(64), root = "b".repeat(64);
    let file: Uint8Array | undefined, echo: Promise<void> | undefined;
    let released = 0, requests = 0, cursor = 0, entries = 0, diverged = 0, sawWaiting = false;
    const api = {
        supportsPagedDiff: async () => true,
        getDiffPage: async (_vault: string, fromRoot: string) => ({ fromRoot, toRoot: root,
            deltas: [{ action: "added", path: "test.md", hash, size: 1, mtime_ms: 1 }], nextCursor: null, wireBytes: 128 }),
        getRootAt: async () => Uint8Array.of(1),
        getObjectsOwned: async () => {
            requests++;
            const memory = await reserveTransientScope({ ownerBytes: 1, workBytes: capacity - 1 }, { budget });
            const objects = new Map([[hash, Uint8Array.of(42)]]);
            return { memory, objects, release() { released++; objects.clear(); memory.close(); } };
        },
    } as any;
    const io = {
        getAbsolutePath: () => null,
        stat: async () => file ? { size: file.length, mtime: 1 } : null,
        readFile: async () => file!,
        writeFile: async (_path: string, bytes: Uint8Array) => {
            file = bytes.slice();
            echo = budget.reserve(1).then(lease => { lease.release(); });
        },
        exists: async () => !!file,
        createFileExclusive: async (path: string, bytes: Uint8Array, _perf?: unknown, guard?: () => Promise<void>) => {
            if (guard) await guard();
            if (file) throw new Error("destination exists");
            await io.writeFile(path, bytes);
        },
    } as any;
    const base = { entryCount: () => 0,
        diffPageCheckpoint: null, setVerifiedBaseRequired: () => true, checkpoint: async () => {},
        getEntry: () => null, setEntry: () => { entries++; },
        setDiffPageCheckpoint: () => { cursor++; }, clearDiffPageCheckpoint: () => {},
        setLastSyncTimestamp: () => {}, save: async () => {},
    } as any;
    const wasm = { wasm_hash: (bytes: Uint8Array) => bytes[0] === 42 ? hash : "c".repeat(64),
        Hasher: class { private first = 0; update(bytes: Uint8Array) { this.first = bytes[0]; }
            finalize() { return this.first === 42 ? hash : "c".repeat(64); } free() {} },
        wasm_root_hash_from_bytes: () => root } as any;
    const stopped = new Error("stop at echo fence");
    const tuning = getHashTuning();
    let otherWork: TransientWorkScope | undefined;
    if (mode === "overload") {
        configureTransientMemory({ runtime: "mobile", transientBudgetBytes: 1024 * 1024 });
        otherWork = await reserveTransientScope({ ownerBytes: 0, workBytes: 1024 * 1024 });
    }
    const beforeHeavy = async () => {
        if (!echo) return;
        await echo;
        check(released === 1 && budget.snapshot().usedBytes === 0, "echo ran before the download owner was released");
        if (mode === "abort") throw stopped;
        if (mode === "edit") file = Uint8Array.of(43);
    };
    let result;
    try {
        result = await pull(api, io, base, "vault", null, wasm, null, undefined, undefined,
            undefined, undefined, undefined, beforeHeavy, undefined, async () => {
                sawWaiting = budget.snapshot().queuedRequests === 1 && released === 0;
            }, async () => { diverged++; }).catch(error => { if (error !== stopped) throw error; return null; });
    } finally {
        otherWork?.close();
        if (mode === "overload") configureTransientMemory(tuning);
    }
    check(sawWaiting, "fixture did not create an echo waiting on the occupied pool");
    check(released === 1 && budget.snapshot().usedBytes === 0, "download ownership leaked");
    if (mode === "abort") {
        check(result === null && cursor === 0 && entries === 0, "stop advanced page or base");
    } else if (mode === "edit") {
        check(result?.localDeferredCount === 1 && cursor === 0 && entries === 0 && diverged === 1 && file?.[0] === 43,
            "edit across echo fence was overwritten or acknowledged");
    } else if (mode === "overload") {
        check(result?.unverifiedCount === 1 && cursor === 0 && entries === 0 && file?.[0] === 42,
            "memory pressure advanced the page or lost the downloaded file");
        const replay = await pull(api, io, base, "vault", null, wasm, null);
        check(replay.applied === 1 && replay.downloaded === 0 && requests === 1 && entries === 1 && cursor === 1,
            "retry did not verify and reuse the downloaded file after memory recovered");
    } else {
        check(result?.downloaded === 1 && cursor === 1 && entries === 1, "verified page failed to advance");
    }
}

async function failedNativeMutationsCancelOnlyTheirEcho(): Promise<void> {
    for (const mode of ["create", "process", "delete"] as const) {
        const tracker = new PullEchoTracker(), path = "note.md", oldHash = "a".repeat(64), nextHash = "b".repeat(64);
        const api = { getDiff: async () => [mode === "delete" ? { action: "deleted", path } :
            { action: mode === "create" ? "added" : "modified", path, hash: nextHash, size: 1, mtime_ms: 2 }],
            getContent: async () => Uint8Array.of(98), getRoot: async () => Uint8Array.of(1) } as any;
        const io = { getAbsolutePath: () => null,
            stat: async () => mode === "create" ? null : { size: 1, mtime: 1 },
            exists: async () => mode !== "create", readFile: async () => Uint8Array.of(97),
            createFileExclusive: async (_p: string, _b: Uint8Array, _perf: unknown, guard: () => Promise<void>) => {
                await guard(); throw new Error("injected create failure");
            },
            processText: async (_p: string, update: (value: string) => string) => {
                update("a"); throw new Error("injected process failure");
            },
            trashLocal: async () => { throw new Error("injected trash failure"); },
            retireFile: retireMemory,
        } as any;
        const base = { entryCount: () => 0, getEntry: () => mode === "create" ? null : { hash: oldHash, size: 1, mtime: 1 },
            getTreeMtime: () => 1, setEntry: () => {}, removeEntry: () => {}, checkpoint: async () => {},
            save: async () => {}, setLastSyncTimestamp: () => {} } as any;
        const wasm = { wasm_hash: (bytes: Uint8Array) => bytes[0] === 97 ? oldHash : nextHash,
            wasm_root_hash_from_bytes: () => "root", Hasher: class {
                update() {} finalize() { return oldHash; } free() {}
            } } as any;
        try { await pull(api, io, base, "vault", "base", wasm, null, undefined, writes => tracker.register(writes)); }
        catch (error) { if (mode !== "delete") throw error; }
        check(!tracker.expectsUpsert(path) && !tracker.consumeDelete(path), `${mode} failure retained echo authority`);
    }
}

async function longFreshPullReportsLiveProgressAndRegistersOnlyActualWrites(): Promise<void> {
    const originalTuning = getHashTuning();
    try {
        for (const [paged, cancel] of [[false, false], [true, false], [true, true]]) {
            configureHashTuning({ ...originalTuning, readConcurrency: 1, applyConcurrency: 1, maxBatchFiles: 4 });
            let now = 0, writesSincePermit = 0, activeWrites = 0, peakWrites = 0;
            const windows: number[] = [];
            const echoes = new PullEchoTracker(60_000, () => now);
            const deltas: FileDelta[] = Array.from({ length: 8 }, (_, index) => ({
                action: "added", path: `${index}.md`, size: 1, mtime_ms: 1,
                hash: (index + 1).toString(16).repeat(64),
            }));
            const files = new Map<string, Uint8Array>([["6.md", new Uint8Array([7])]]);
            const ordered = [deltas[6], ...deltas.slice(0, 6), deltas[7]];
            const requests: number[] = [];
            const budget = new ResourceBudget({ capacityBytes: 512 * 1024 });
            const trace = new PerfTrace({ monitorEventLoop: false, monitorWindows: false });
            const perf = trace.begin("pull");
            const api = {
                supportsPagedDiff: async () => paged,
                getDiff: async () => ordered,
                getDiffPage: async () => ({ toRoot: "e".repeat(64), deltas: ordered, nextCursor: null }),
                getRoot: async () => new Uint8Array([1]),
                getRootAt: async () => new Uint8Array([1]),
                getObjectsOwned: async (_kind: number, hashes: string[]) => {
                    requests.push(hashes.length);
                    configureHashTuning({ ...getHashTuning(), maxBatchFiles: 1 });
                    check(echoes.size === 0, "unwritten paths acquired expiring echo expectations before download");
                    now += 90_000;
                    const memory = await reserveTransientScope({ ownerBytes: hashes.length, workBytes: 256 * 1024 }, { budget });
                    const objects = new Map(hashes.map(hash => [hash, new Uint8Array([parseInt(hash[0], 16)])]));
                    return { objects, memory, release() { objects.clear(); memory.close(); } };
                },
            } as any;
            const published = new Set<string>();
            const base = { entryCount: () => 0,
                diffPageCheckpoint: null,
                clearDiffPageCheckpoint: () => false,
                setVerifiedBaseRequired: () => true,
                getEntry: (path: string) => path === "6.md" ? { hash: deltas[6].hash, size: 1, mtime: 1 } : null,
                getTreeMtime: () => 1, setEntry: (path: string) => published.add(path),
                checkpoint: async () => {}, save: async () => {}, setLastSyncTimestamp: () => {},
            } as any;
            const io = {
                getAbsolutePath: () => null,
                stat: async (path: string) => files.has(path) ? { size: 1, mtime: 1 } : null,
                readFile: async (path: string) => files.get(path)!,
                writeFile: async (path: string, bytes: Uint8Array) => {
                    check(echoes.consumeUpsert(path, bytes[0].toString(16).repeat(64)),
                        "long pull expired the expectation before its actual write");
                    activeWrites++; peakWrites = Math.max(peakWrites, activeWrites);
                    check(budget.snapshot().usedBytes > 0, "apply escaped its download reservation");
                    await Promise.resolve();
                    files.set(path, bytes.slice()); activeWrites--; writesSincePermit++;
                },
                exists: async (path: string) => files.has(path),
                createFileExclusive: async (path: string, bytes: Uint8Array, _perf?: unknown, guard?: () => Promise<void>) => {
                    if (guard) await guard();
                    if (files.has(path)) throw new Error("destination exists");
                    await io.writeFile(path, bytes);
                },
            } as any;
            const wasm = { wasm_hash: (bytes: Uint8Array) => bytes[0].toString(16).repeat(64),
                Hasher: class {
                    private first = 0;
                    update(bytes: Uint8Array): void { this.first = bytes[0]; }
                    finalize(): string { return this.first.toString(16).repeat(64); }
                    free(): void {}
                },
                wasm_root_hash_from_bytes: () => "e".repeat(64) } as any;
            const cancelled = new Error("cancelled between small-file apply windows");
            const result = await pull(api, io, base, "vault", null, wasm, null, undefined,
                writes => echoes.register(writes), { has: path => path === "7.md" }, undefined, perf,
                async () => check(writesSincePermit === 0, "batch drain replaced per-window cooperation"),
                undefined,
                async () => {
                    if (!writesSincePermit) return;
                    windows.push(writesSincePermit); writesSincePermit = 0;
                    const snapshot = trace.activeSnapshots()[0];
                    check(snapshot.filesCompleted === 1 + published.size, "progress counted a write before its batch settled");
                    check(snapshot.bytesTransferred === files.size - 1, "download bytes were not reported live");
                    if (cancel) throw cancelled;
                    now += 61_000;
                    configureHashTuning({ ...getHashTuning(), applyConcurrency: windows.length === 1 ? 2 : 1 });
                }).catch(error => { if (error !== cancelled) throw error; return null; });
            perf.finish(cancel ? "cancelled" : "success");
            if (cancel) {
                check(result === null && windows.length === 1 && files.size === 2,
                    "cancellation admitted more writes before the batch drain");
                check(echoes.size === 0 && budget.snapshot().usedBytes === 0,
                    "cancelled batch retained echo or download ownership");
                continue;
            }
            check(result !== null, "healthy pull was cancelled");
            check(requests.join() === "3,1,1,1", "download batches ignored a reduction during the first request");
            check(windows.join() === "1,2,1,1,1" && peakWrites === 2, "apply windows ignored a mid-batch governor increase/decrease");
            check(result!.applied === 7 && result!.downloaded === 6 && result!.localDeferredCount === 1,
                "fresh pull lost cached/downloaded/deferred accounting");
            check(trace.recent()[0].filesCompleted === 7 && trace.recent()[0].bytesTransferred === 6,
                "final diff/page accounting counted live progress twice");
            check(echoes.size === 0 && budget.snapshot().usedBytes === 0, "pull retained expectations or download memory");
        }
    } finally { configureHashTuning(originalTuning); }
}

function iosPacerComparesOnlyVerifiedWindows(): void {
    let allowed = true;
    const verification = new IosVerificationProbe(() => allowed);
    check(!verification.canPair(64), "verification started without a baseline");
    verification.begin(64, 128);
    configureHashTuning(getHashTuning());
    verification.observe(64, false, 300, 1000);
    check(!verification.canPair(64), "verification learned across a tuning generation change");
    verification.begin(64, 128);
    verification.observe(64, false, 300, 1000);
    check(verification.canPair(64) && !verification.canPair(128), "paired incompatible batches");
    verification.observe(64, true, 180, 850);
    check(verification.canPair(64), "lost a useful verification probe");
    allowed = false;
    check(!verification.canPair(64), "continued probing under pressure");
    allowed = true;
    verification.observe(64, true, 150, 1000);
    check(!verification.canPair(64), "faster reads with no overall gain were retained");

    const pacer = new IosPullPacer();
    const sample = (files: number, cost: number, writeShare = 0.1, size = 100) => {
        pacer.begin(files, size * files);
        pacer.observe(files, 8, { prepare: 0, download: 0, write: files * cost * writeShare,
            echo: 0, verify: 0, checkpoint: files * cost * (1 - writeShare) });
    };
    check(!pacer.describe(), "reported a decision without measurements");
    sample(64, 5);
    sample(128, 6);
    check(pacer.allowWide, "one noisy measurement reduced the batch");
    sample(128, 5);
    sample(128, 6);
    check(pacer.allowWide, "combined separated slow batches");
    sample(128, 6);
    check(!pacer.allowWide && pacer.describe()?.includes("checkpoint 90%"), "missed slow checkpoints");
    sample(64, 6);
    check(pacer.allowWide && pacer.applyLimit(8) === 8, "throttled writes for a slow checkpoint");

    sample(128, 12, 0.8, 8000);
    check(pacer.allowWide, "compared a different payload class");
    sample(128, 12, 0.8, 8000);
    sample(128, 12, 0.8, 8000);
    check(!pacer.allowWide, "ignored sustained initial write pressure");
    sample(64, 12, 0.8, 8000);
    check(!pacer.allowWide && pacer.applyLimit(8) === 4 && pacer.applyLimit(1) === 1,
        "write trial changed batch size or exceeded the governor");
    sample(64, 13, 0.8, 8000);
    check(pacer.allowWide && pacer.applyLimit(8) === 8, "retained a slower write window");

    for (const [files, cost] of [[128, NaN], [128, -1], [128, 0], [98, 3]]) {
        pacer.reset();
        sample(64, 5);
        sample(128, 10);
        check(!pacer.allowWide, "missed a large regression");
        sample(files, cost);
        check(pacer.allowWide && pacer.applyLimit(8) === 8, "learned from a partial or invalid measurement");
    }
}

async function iosFirstPullAdaptsOnlyAfterAHealthyBatch(): Promise<void> {
    const original = getHashTuning();
    const ordinary = "64,64,64,64,64";
    try {
        for (const [mode, expected] of [
            ["healthy", "64,128,128"], ["flowing", "64,128,128"], ["batched", "64,128,128"],
            ["serial-progress", "64,128,128"], ["stall-after-progress", "64,64,128,64"],
            ["disabled", ordinary], ["desktop", ordinary], ["type-at-cap", "64,128,64,64,64"],
            ["memory-pressure", "64,128,64,32,64,64"], ["cancel-at-cap", "64,128"],
            ["recovery", ordinary], ["editing", ordinary], ["unknown", ordinary],
            ["late-first", ordinary], ["late", "64,128,64,64,64"], ["missing-feedback", ordinary],
            ["mixed", ordinary], ["alias", ordinary], ["case-fold", ordinary], ["no-room", ordinary], ["stalled", "64,64,128,64"], ["revoke-during-preparation", ordinary],
            ["bytes", "40,40,40,40,40,40,40,40"], ["bytes-wide", "64,80,80,80,16"],
            ["queue", "64,128,64,64,64"], ["edit-on-spill", "64,128,63,64,64"], ["cancel", "64,128"],
            ["type-during-apply", "64,128,64,56,64,64"], ["drop-during-preparation", ordinary],
            ["drop", "64,128,32,32,32,24,32,32,32,32"],
            ["profile-batches", ""], ["profile-lanes", ""],
            ["profile-duplicate", "64,128,128"], ["profile-retune", "64,128,128"],
            ["verify-edit", ordinary], ["verify-error", ordinary],
        ] as const) {
            const profiling = mode === "profile-batches" || mode === "profile-lanes";
            const changed = mode === "profile-duplicate" || mode === "profile-retune";
            const probing = mode === "verify-edit" || mode === "verify-error";
            const count = profiling ? 2048 : 320;
            const tuning = hashTuningForRuntime(mode === "desktop" ? "desktop" : "mobile");
            configureHashTuning({ ...tuning, profile: mode === "recovery" ? "recovery" : "conservative",
                maxBatchFiles: 64, maxBatchBytes: mode === "bytes" ? 80 : mode === "bytes-wide" ? 160 : 1024 * 1024,
                readConcurrency: probing ? 1 : tuning.readConcurrency, applyConcurrency: 8 });
            const root = "c".repeat(64), contents = new Map<string, Uint8Array>();
            const hash = (data: Uint8Array) => (data[0] + 256 * data[1]).toString(16).padStart(64, "0");
            const deltas: FileDelta[] = Array.from({ length: count }, (_, i) => {
                const data = new Uint8Array(mode === "mixed" && i % 64 === 0 ? 8193 : 2);
                data.set([i & 255, i >> 8]);
                contents.set(hash(data), data);
                return { action: "added", path: i + ".md", mtime_ms: 1, hash: hash(data),
                    size: mode === "unknown" ? undefined : data.length };
            });
            if (mode === "profile-duplicate") deltas[65].hash = deltas[64].hash;
            if (mode === "alias") deltas[128].path = "64.MD";
            if (mode === "case-fold") [deltas[64].path, deltas[128].path] = ["ς.md", "σ.md"];
            const files = new Map<string, Uint8Array>(), published = new Set<string>();
            const requests: number[] = [];
            const measuredBatches: Array<{ start: number; size: number }> = [];
            const measuredWindows: Array<{ start: number; lanes: number }> = [];
            let clock = 0, windowCreates = 0;
            let reads = 0, activeReads = 0, failedPath = "";
            const readPeaks = [0, 0, 0]; // Serial baseline, first pair, remaining checks.
            const expensive = (start: number) => start >= 512 && start < 1536;
            const budget = new ResourceBudget({ capacityBytes: 2 * 1024 * 1024 });
            const held = () => budget.snapshot().usedBytes > 0;
            let cursor = false, peak = 0, revoked = false, typing = mode === "editing";
            const echoes = new Set<Promise<void>>();
            const finish: Array<() => void> = [];
            const complete = (count = echoes.size) => finish.splice(0, count).forEach(done => done());
            const pendingEcho = () => {
                const work = new Promise<void>(resolve => finish.push(() => { echoes.delete(work); resolve(); }));
                echoes.add(work);
                peak = Math.max(peak, echoes.size);
            };
            let relieve: (() => Promise<void>) | undefined;
            const edited = Uint8Array.of(245, 1);
            const cancelled = new Error("interrupted during wider batch");
            const api = {
                supportsPagedDiff: async () => true,
                getDiffPage: async () => ({ toRoot: root, deltas, nextCursor: null }),
                getRootAt: async () => Uint8Array.of(1),
                getObjectsOwned: async (_kind: number, hashes: string[]) => {
                    check(!held() && !echoes.size, "download overlapped earlier ownership or echoes");
                    requests.push(hashes.length);
                    if (changed) {
                        clock += files.size === 64 ? 800 : 50;
                        if (mode === "profile-retune" && files.size === 64) {
                            const previous = getHashTuning();
                            configureHashTuning({ ...previous, applyConcurrency: 4 });
                            configureHashTuning(previous);
                        }
                    }
                    if (profiling) {
                        measuredBatches.push({ start: files.size, size: hashes.length });
                        clock += mode === "profile-batches" && expensive(files.size) && hashes.length > 64 ? 800 : 16;
                    }
                    const objects = new Map(hashes.map(key => [key, contents.get(key)!]));
                    const ownerBytes = hashes.reduce((sum, key) => sum + contents.get(key)!.length, 0);
                    check(ownerBytes <= getHashTuning().maxBatchBytes, "batch exceeded byte budget");
                    const memory = await reserveTransientScope({ ownerBytes, workBytes: 1024 * 1024 }, { budget });
                    return { objects, memory, release() { objects.clear(); memory.close(); } };
                },
            } as any;
            const io = {
                getAbsolutePath: () => null,
                stat: async (path: string) => {
                    if (mode === "revoke-during-preparation" && path === "70.md") revoked = true;
                    if (mode === "drop-during-preparation" && path === "70.md")
                        configureHashTuning({ ...getHashTuning(), applyConcurrency: 4 });
                    return files.has(path) ? { size: files.get(path)!.length, mtime: 1 } : null;
                },
                exists: async (path: string) => files.has(path),
                readFile: async (path: string) => {
                    if (!probing) return files.get(path)!;
                    const index = reads++;
                    const stage = index < 64 ? 0 : index < 66 ? 1 : 2;
                    readPeaks[stage] = Math.max(readPeaks[stage], ++activeReads);
                    await Promise.resolve();
                    activeReads--;
                    clock += 3;
                    if (index === 65) {
                        failedPath = path;
                        if (mode === "verify-error") throw new Error("verification read failed");
                        files.set(path, edited); // Same size and mtime.
                    }
                    return files.get(path)!;
                },
                createFileExclusive: async (path: string, data: Uint8Array, _perf?: unknown, guard?: () => Promise<void>) => {
                    await guard?.();
                    check(held() && !files.has(path), "repeated or unowned create");
                    files.set(path, data.slice());
                    windowCreates++;
                    if (probing || (["stalled", "serial-progress", "stall-after-progress"].includes(mode) && files.size <= 64) ||
                        mode === "flowing" || mode === "batched" || mode === "type-at-cap" || mode === "cancel-at-cap" ||
                        ((mode === "queue" || mode === "edit-on-spill") && files.size > 64)) {
                        pendingEcho();
                    }
                },
            } as any;
            const base = {
                entryCount: () => published.size, getEntry: () => null, diffPageCheckpoint: null,
                setVerifiedBaseRequired: () => true, clearDiffPageCheckpoint: () => false,
                setDiffPageCheckpoint: () => { cursor = true; },
                setEntry: (path: string) => {
                    check(!held() && !echoes.size && !published.has(path), "published before the fence or twice");
                    published.add(path);
                    if (mode === "late" && published.size === 128) pendingEcho();
                },
                checkpoint: async () => check(!echoes.size, "checkpoint passed an unfinished echo"),
                save: async () => {}, setLastSyncTimestamp: () => {},
            } as any;
            const wasm = { wasm_root_hash_from_bytes: () => root, wasm_hash: hash, Hasher: class {
                    value = "";
                    update(data: Uint8Array) { this.value = hash(data); }
                    finalize() { return this.value; }
                    free() {}
                } } as any;
            const originalClock = Object.getOwnPropertyDescriptor(performance, "now");
            if (profiling || changed || probing) Object.defineProperty(performance, "now", { configurable: true, value: () => clock });
            const result = await pull(api, io, base, "vault", null, wasm, null, undefined, undefined,
                { has: path => files.get(path) === edited, editing: () => typing, iosPacer: new IosPullPacer(),
                    iosCanPairVerification: probing ? () => true : undefined,
                    iosEchoArrived: mode === "missing-feedback" ? undefined : path =>
                        mode === "late-first" ? false : mode !== "late" || path !== "65.md",
                    iosPullEchoes: mode === "disabled"
                    ? undefined : () => revoked ? undefined : mode === "no-room" ? new Set([Promise.resolve()]) : echoes },
                undefined, undefined,
                async () => {
                    check(!held(), "draining echoes while owning download memory");
                    if (mode === "cancel-at-cap" && revoked) throw cancelled;
                    if (relieve) { await relieve(); relieve = undefined; }
                    if (mode === "edit-on-spill" && files.size === 128) files.set("150.md", edited);
                    if (probing && echoes.size) clock += 300; // Drained, too slow for wider writes.
                    if (mode === "serial-progress" && echoes.size === 64) {
                        for (let i = 0; i < 4; i++) {
                            await new Promise(resolve => setTimeout(resolve, 75));
                            complete(16);
                        }
                    }
                    if ((mode === "stalled" || mode === "stall-after-progress") && echoes.size === 64) {
                        if (mode === "stall-after-progress") complete(16);
                        await new Promise(resolve => setTimeout(resolve, 270));
                    }
                    complete();
                },
                undefined,
                async () => {
                    if (profiling && windowCreates) {
                        const start = files.size - windowCreates;
                        measuredWindows.push({ start, lanes: windowCreates });
                        clock += mode === "profile-lanes" && expensive(start) && windowCreates > 4 ? 160 : 4;
                        windowCreates = 0;
                    }
                    if (mode === "flowing") complete(6);
                    if (mode === "cancel-at-cap" && echoes.size === 64 && files.size === 128) {
                        setImmediate(() => { revoked = true; complete(); });
                    }
                    if (mode === "memory-pressure" && files.size === 96 && held() && !relieve) {
                        const owner = await reserveTransientScope({ ownerBytes: 0, workBytes: transientMemorySnapshot().capacityBytes });
                        const blocked = reserveTransientScope({ ownerBytes: 0, workBytes: 1 });
                        check(transientMemorySnapshot().queuedRequests === 1, "pressure fixture did not queue a grant");
                        relieve = async () => { owner.close(); (await blocked).close(); };
                    }
                    if ((mode === "batched" || mode === "type-at-cap") && echoes.size === 64 && files.size > 64) {
                        setImmediate(() => { if (mode === "type-at-cap") typing = true; complete(32); });
                    }
                    if (files.size !== 72) return;
                    if (mode === "cancel") throw cancelled;
                    if (mode === "type-during-apply") typing = true;
                    if (mode === "drop") configureHashTuning({ ...getHashTuning(), maxBatchFiles: 32, applyConcurrency: 1 });
                }).catch(error => { if (error !== cancelled) throw error; return null; }).finally(() => {
                    if (profiling || changed || probing) {
                        if (originalClock) Object.defineProperty(performance, "now", originalClock);
                        else Reflect.deleteProperty(performance, "now");
                    }
                });
            if (profiling) {
                check(requests[0] === 64 && requests.every(size => size > 0 && size <= 128),
                    mode + ": requested files beyond the allowed boundary");
                check(measuredBatches.some(batch => batch.start < 512 && batch.size === 128),
                    mode + ": did not grow to 128 in healthy conditions");
                check(measuredBatches.some(batch => batch.start >= 1664 && batch.size === 128),
                    mode + ": did not recover larger batches");
                if (mode === "profile-batches") {
                    check(measuredBatches.filter(batch => batch.start >= 896 && batch.start < 1536 && batch.size === 64).length >= 2,
                        "did not adapt to expensive 128-file downloads");
                } else {
                    check(measuredWindows.some(window => window.start < 512 && window.lanes === 8) &&
                        measuredWindows.filter(window => window.start >= 896 && window.start < 1536 && window.lanes === 4).length >= 2 &&
                        measuredWindows.some(window => window.start >= 1664 && window.lanes === 8),
                        "did not adapt and recover write concurrency");
                    check(measuredWindows.every(window => window.lanes <= 8), "exceeded the apply concurrency ceiling");
                }
            } else check(requests.join() === expected, mode + ": unexpected requests " + requests.join());
            check(!held() && peak <= 64, mode + ": download leaked or callback limit exceeded");
            if (mode === "batched" || mode === "type-at-cap") check(peak === 64, "did not exercise a full queue");
            if (probing) {
                check(readPeaks.join() === "1,2,1" && !activeReads && !transientMemorySnapshot().usedBytes,
                    mode + ": expected serial baseline, one pair and serial recovery, got " + readPeaks.join());
                check(!cursor && result?.downloaded === count - 1 && published.size === count - 1 && !published.has(failedPath),
                    mode + ": advanced past an unverified file or lost a sibling");
                check(mode === "verify-edit" ? files.get(failedPath) === edited && result?.localDeferredCount === 1 :
                    result?.unverifiedCount === 1, mode + ": lost the local edit or misclassified a read failure");
            } else if (mode === "cancel-at-cap") {
                check(!result && !cursor && files.size === 128 && published.size === 64, "cancelled callback fence advanced the cursor");
            } else if (mode === "cancel") {
                check(!result && !cursor && files.size === 72 && published.size === 64, "interrupted window was published");
            } else if (mode === "edit-on-spill") {
                check(!cursor && result?.downloaded === 319 && result.localDeferredCount === 1 &&
                    files.get("150.md") === edited && !published.has("150.md") && published.size === 319,
                    "replanned writes overwrote or acknowledged a racing edit");
            } else {
                check(cursor && result?.downloaded === count && files.size === count && published.size === count,
                    mode + ": lost files or double-counted progress");
            }
        }
    } finally { configureHashTuning(original); }
}

function unfinishedPullSuite(): void {
    throw new Error("pull.test exited before all pull scenarios settled");
}
process.once("beforeExit", unfinishedPullSuite);
void boundedApplyNeverExceedsTheSelectedLaneCount()
    .then(locallyEditedDeltaKeepsHonestBase)
    .then(renameAfterCrashIsIdempotent)
    .then(sameSizeUnverifiedRenameTargetIsDeferred)
    .then(editDuringRenameTargetCheckIsDeferred)
    .then(firstSyncAdoptsAnExistingEmptyServerRoot)
    .then(ignoredUpsertsRemainExplicitRemoteOmissions)
    .then(editArrivingDuringDownloadDefersRemoteWrite)
    .then(untrackedLocalCollisionIsPreservedBeforePullWrite)
    .then(unchangedBaseIsReplacedWithoutConflictCopy)
    .then(offlineEditSurvivesRemoteDelete)
    .then(() => remoteDeleteChecksLocalRecreation(false))
    .then(() => remoteDeleteChecksLocalRecreation(true))
    .then(failedTreeRebaseAbortsCandidate)
    .then(admittedV2RebaseRefusalRetiresAndRetriesFromCapacity)
    .then(admittedPullExactSettlementReleasesEmptyGraph)
    .then(candidateOpenRootAdmissionGatesActualPullAndSettlesExactly)
    .then(stoppedAfterAdmittedCommitCannotFetchOrAdoptRoot)
    .then(synchronousStopDuringFinalCandidateWitnessCannotCommit)
    .then(admittedPullNeverAbortsAReplacementCandidate)
    .then(smallMissesUseOneVerifiedBulkDownload)
    .then(() => ownedSmallBatchRetainsAllNativeSiblingsAndCheckpoint(false))
    .then(() => ownedSmallBatchRetainsAllNativeSiblingsAndCheckpoint(true))
    .then(() => echoCanReserveAfterDownloadOwnerDrains("normal"))
    .then(() => echoCanReserveAfterDownloadOwnerDrains("edit"))
    .then(() => echoCanReserveAfterDownloadOwnerDrains("abort"))
    .then(() => echoCanReserveAfterDownloadOwnerDrains("overload"))
    .then(failedNativeMutationsCancelOnlyTheirEcho)
    .then(longFreshPullReportsLiveProgressAndRegistersOnlyActualWrites)
    .then(iosPacerComparesOnlyVerifiedWindows)
    .then(iosFirstPullAdaptsOnlyAfterAHealthyBatch)
    .then(() => console.log("pull.test: regression scenarios passed"))
    .finally(() => process.off("beforeExit", unfinishedPullSuite))
    .catch((error) => {
        console.error(error);
        process.exitCode = 1;
    });
