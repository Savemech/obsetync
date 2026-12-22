import { strict as assert } from "node:assert";
import { PerfTrace } from "./perf-trace";
import { pull, PullTreeRebaseError } from "./pull";
import { ObsetyncSyncBase, SYNC_BASE_STORE_PATH } from "./sync-base";
import type { DiffPage, FileDelta } from "./api";
import { StoreRecoveryError } from "./segmented-store";
import { MemorySegmentedIO, readStoreTestFrame, sealStoreTestFrame } from "./segmented-store-test-io";
import { RootTreeResidentAdmission } from "./root-tree-resident-admission";
import { diffCursorToHex } from "./diff-page-codec";
import { TREE_CANDIDATE_MUTATION_STEP_UNITS } from "./tree-candidate-mutation-job";
import { configureHashTuning, getHashTuning } from "./hash-runtime";

let assertions = 0;
const check = (condition: unknown, message: string) => {
    assertions++;
    if (!condition) throw new Error(message);
};

class MemoryVaultIO {
    files = new Map<string, { bytes: Uint8Array; mtime: number }>();
    writes: string[] = [];
    async readFile(path: string): Promise<Uint8Array> {
        const file = this.files.get(path);
        if (!file) throw new Error("missing");
        return file.bytes;
    }
    async writeFile(path: string, bytes: Uint8Array): Promise<void> {
        this.writes.push(path);
        this.files.set(path, { bytes: bytes.slice(), mtime: 100 + this.writes.length });
    }
    async createFileExclusive(path: string, bytes: Uint8Array, _perf?: unknown, before?: () => Promise<void>): Promise<void> {
        if (before) await before();
        if (this.files.has(path)) throw new Error("destination exists");
        await this.writeFile(path, bytes);
    }
    async copyFileExclusive(from: string, to: string, before?: () => Promise<void>): Promise<void> {
        if (before) await before();
        if (this.files.has(to)) throw new Error("destination exists");
        const source = this.files.get(from); if (!source) throw new Error("missing");
        await this.writeFile(to, source.bytes);
    }
    async trashLocal(path: string): Promise<void> { this.files.delete(path); }
    async retireFile(path: string, matches: (stagedPath: string) => Promise<boolean>, replace?: () => Promise<void>): Promise<boolean> {
        try { if (!await matches(path)) return false; } catch { return false; }
        await this.trashLocal(path);
        await replace?.();
        return true;
    }
    async processText(path: string, update: (current: string) => string): Promise<void> {
        const file = this.files.get(path); if (!file) throw new Error("missing");
        const next = new TextEncoder().encode(update(new TextDecoder().decode(file.bytes)));
        await this.writeFile(path, next);
    }
    async deleteFile(path: string): Promise<void> { this.files.delete(path); }
    async stat(path: string): Promise<{ mtime: number; size: number } | null> {
        const file = this.files.get(path);
        return file ? { mtime: file.mtime, size: file.bytes.byteLength } : null;
    }
    async exists(path: string): Promise<boolean> { return this.files.has(path); }
    async mkdir(): Promise<void> {}
    getAbsolutePath(): null { return null; }
}

function makeTree(targetRoot: string): any {
    const entries = new Map<string, unknown>();
    let candidate: Map<string, unknown> | null = null;
    return {
        root_hash_hex: () => entries.size === 0 ? null : entries.size === 2 ? targetRoot : "f".repeat(64),
        build_from_entries: (json: string) => {
            entries.clear();
            for (const entry of JSON.parse(json)) entries.set(entry.path, entry);
        },
        begin_candidate: () => { candidate = new Map(entries); },
        has_candidate: () => candidate !== null,
        candidate_delete_batch: (json: string) => {
            for (const path of JSON.parse(json)) candidate!.delete(path);
        },
        candidate_update_batch: (json: string) => {
            for (const entry of JSON.parse(json)) candidate!.set(entry.path, entry);
        },
        commit_candidate: () => {
            entries.clear();
            for (const [path, entry] of candidate!) entries.set(path, entry);
            candidate = null;
        },
        abort_candidate: () => { candidate = null; },
    };
}

function addition(path: string, hash: string, byte: number): FileDelta {
    return { action: "added", path, hash, size: 1, mtime_ms: 1_800_000_000_000 + byte };
}

async function rendererKillResumesAfterDurablePage(): Promise<void> {
    const adapter = new MemorySegmentedIO();
    const app = { vault: { adapter } } as any;
    const io = new MemoryVaultIO();
    const sourceRoot = "1".repeat(64);
    const targetRoot = "2".repeat(64);
    const hashA = "a".repeat(64);
    const hashB = "b".repeat(64);
    const cursor = new Uint8Array([0x4f, 0x42, 0x43, 0x31, 1, 2, 3]);
    const firstPage: DiffPage = {
        fromRoot: sourceRoot,
        toRoot: targetRoot,
        deltas: [addition("a.md", hashA, 1)],
        nextCursor: cursor,
        wireBytes: 128,
    };
    const finalPage: DiffPage = {
        fromRoot: sourceRoot,
        toRoot: targetRoot,
        deltas: [addition("b.md", hashB, 2)],
        nextCursor: null,
        wireBytes: 128,
    };
    const downloads: string[] = [];
    const wasm = {
        wasm_hash: (bytes: Uint8Array) => bytes[0] === 1 ? hashA : hashB,
        Hasher: class {
            private first = 0;
            update(bytes: Uint8Array): void { this.first = bytes[0]; }
            finalize(): string { return this.first === 1 ? hashA : hashB; }
            free(): void {}
        },
        wasm_root_hash_from_bytes: () => targetRoot,
    } as any;

    const firstBase = new ObsetyncSyncBase(app);
    await firstBase.load();
    let firstCalls = 0;
    const dyingApi = {
        supportsPagedDiff: async () => true,
        getDiffPage: async () => {
            firstCalls++;
            if (firstCalls === 1) return firstPage;
            throw new Error("simulated mobile renderer kill between pages");
        },
        getRootAt: async () => { throw new Error("incomplete pull fetched root"); },
        getContent: async (hash: string) => {
            downloads.push(hash);
            return new Uint8Array([hash === hashA ? 1 : 2]);
        },
    } as any;
    for (const unavailable of [null, undefined]) {
        const fallbackApp = { vault: { adapter: new MemorySegmentedIO() } } as any;
        const fallbackBase = new ObsetyncSyncBase(fallbackApp);
        await fallbackBase.load();
        let pages = 0;
        const api = {
            ...dyingApi,
            getDiffPage: async () => ++pages === 1 ? firstPage : unavailable,
            getContent: async () => new Uint8Array([1]),
            getDiff: async () => { throw new Error("legacy fallback reached"); },
        };
        await assert.rejects(pull(api, new MemoryVaultIO() as any, fallbackBase, "vault", sourceRoot,
            wasm, makeTree(targetRoot)), /legacy fallback reached/);
        const reopened = new ObsetyncSyncBase(fallbackApp);
        await reopened.load();
        check(reopened.diffPageCheckpoint === null, "legacy fallback left a durable cursor from this pull");
        check(reopened.getHash("a.md") === hashA, "clearing the abandoned cursor lost an applied file");
    }
    let killed = false;
    try {
        await pull(dyingApi, io as any, firstBase, "vault", sourceRoot, wasm, makeTree(targetRoot));
    } catch (error) {
        killed = String(error).includes("simulated mobile renderer kill");
    }
    check(killed, "first pull did not stop at injected renderer kill");
    check(firstBase.getHash("a.md") === hashA, "first page entry was not applied");
    check(firstBase.diffPageCheckpoint?.nextCursorHex === diffCursorToHex(cursor), "first page cursor was not durable");
    const headPath = `${SYNC_BASE_STORE_PATH}/head.json`;
    const head = readStoreTestFrame(adapter, headPath);
    const referencedRows: Array<{ path: string; row: any }> = [];
    for (let id = head.walStart; id <= head.walEnd; id++) {
        const path = `${SYNC_BASE_STORE_PATH}/wal-${head.epoch}-${id}.json`;
        const segment = readStoreTestFrame(adapter, path);
        for (const row of segment.rows) referencedRows.push({ path, row });
    }
    const setPosition = referencedRows.findIndex(({ row }) => row.op === "set" && row.path === "a.md");
    const cursorPosition = referencedRows.findIndex(({ row }) => row.op === "diff-page" && row.value !== null);
    check(setPosition >= 0 && cursorPosition > setPosition,
        "published head did not reference entry mutations before its page cursor");
    check(referencedRows[cursorPosition].row.value.nextCursorHex === firstBase.diffPageCheckpoint?.nextCursorHex,
        "published segment cursor differed from the completed page");

    // A corrupt REFERENCED frame is not an optional torn legacy tail. Skipping
    // it could adopt the later cursor without the entry it promises to cover.
    const corruptAdapter = adapter.clone();
    const damagedPath = referencedRows[setPosition].path;
    const intactFrame = corruptAdapter.files.get(damagedPath)!;
    corruptAdapter.files.set(damagedPath, intactFrame.slice(0, -1));
    const evidence = new Map(corruptAdapter.files);
    const corruptBase = new ObsetyncSyncBase({ vault: { adapter: corruptAdapter } } as any);
    let corruptError: unknown;
    try { await corruptBase.load(); } catch (error) { corruptError = error; }
    check(corruptError instanceof StoreRecoveryError && corruptError.code === "CORRUPT",
        "referenced sealed-segment corruption did not fail closed");
    check(corruptBase.getHash("a.md") === null && corruptBase.diffPageCheckpoint === null,
        "failed recovery exposed partially validated entries or cursor");
    check(corruptAdapter.files.size === evidence.size &&
        [...evidence].every(([path, raw]) => corruptAdapter.files.get(path) === raw),
        "failed recovery modified its authoritative evidence");

    // A fully written future segment is NOT published by a torn head stage.
    // Neither its entry nor its completed-page cursor may become visible.
    const stagedAdapter = adapter.clone();
    const orphanPath = `${SYNC_BASE_STORE_PATH}/wal-${head.epoch}-${head.nextSegment}.json`;
    stagedAdapter.files.set(orphanPath, sealStoreTestFrame({
        schema: 1, kind: "wal", epoch: head.epoch, id: head.nextSegment,
        from: head.sequence + 1, through: head.sequence + 2,
        rows: [
            { op: "set", path: "unpublished.md", entry: { hash: hashB, mtime: 200, size: 1 } },
            { op: "diff-page", value: { ...firstBase.diffPageCheckpoint!, complete: true, nextCursorHex: null } },
        ],
    }));
    stagedAdapter.files.set(`${headPath}.next`, sealStoreTestFrame({
        ...head, generation: head.generation + 1, sequence: head.sequence + 2,
        walEnd: head.nextSegment, nextSegment: head.nextSegment + 1,
    }).slice(0, 25));
    const originalHead = stagedAdapter.files.get(headPath);
    const stagedBase = new ObsetyncSyncBase({ vault: { adapter: stagedAdapter } } as any);
    await stagedBase.load();
    check(stagedBase.getHash("a.md") === hashA && stagedBase.getHash("unpublished.md") === null,
        "unreferenced staged segment replaced the published page state");
    check(stagedBase.diffPageCheckpoint?.complete === false &&
        stagedBase.diffPageCheckpoint.nextCursorHex === firstBase.diffPageCheckpoint?.nextCursorHex,
        "torn unreferenced head stage advanced the durable cursor");
    check(stagedAdapter.files.get(headPath) === originalHead,
        "unpublished segment changed the authoritative head during recovery");

    // New JS objects model a cold renderer restart. Only the adapter/vault
    // survive, exactly as they do across iOS Jetsam termination.
    const recoveredBase = new ObsetyncSyncBase(app);
    await recoveredBase.load();
    check(recoveredBase.getHash("a.md") === hashA, "published first page was lost on restart");
    let resumedRequest = false;
    const resumedApi = {
        supportsPagedDiff: async () => true,
        getDiffPage: async (
            _vault: string,
            from: string,
            to: string | null,
            receivedCursor: Uint8Array | null,
        ) => {
            resumedRequest = from === sourceRoot && to === targetRoot &&
                receivedCursor?.join() === cursor.join();
            return finalPage;
        },
        getRootAt: async (_vault: string, root: string) => {
            check(root === targetRoot, "historical snapshot root was not requested");
            return new Uint8Array([9]);
        },
        getContent: async (hash: string) => {
            downloads.push(hash);
            return new Uint8Array([hash === hashA ? 1 : 2]);
        },
    } as any;
    const trace = new PerfTrace({ monitorEventLoop: false });
    const resumedPerf = trace.begin("pull");
    const result = await pull(
        resumedApi,
        io as any,
        recoveredBase,
        "vault",
        sourceRoot,
        wasm,
        makeTree(targetRoot),
        undefined, undefined, undefined, undefined, resumedPerf,
    );
    resumedPerf.finish();
    const [resumedRecord] = trace.recent();
    assert.deepEqual([resumedRecord.filesCompleted, resumedRecord.filesTotal, resumedRecord.filesNeeded,
        resumedRecord.bytesTotal, resumedRecord.bytesNeeded], [1, 1, 1, 1, 1]);
    assert.equal(result.applied, 2);
    check(resumedRequest, "restart did not continue from persisted snapshot cursor");
    check(result.requiresTreeRebuild === true,
        "partial checkpoint did not require a base-derived tree replacement");
    check(result.treeParity === null,
        "partial checkpoint compared a volatile tree without proving its persisted prefix");
    check(result.newRootHash === targetRoot, "resumed pull adopted moving instead of fixed root");
    check(recoveredBase.getHash("b.md") === hashB, "final page entry was not applied");
    check(recoveredBase.diffPageCheckpoint?.complete === true,
        "final page marker was not retained for atomic base adoption");
    check(downloads.join() === `${hashA},${hashB}`, "already-applied page downloaded twice");
    check(io.writes.join() === "a.md,b.md", "already-applied page rewrote disk after restart");

    // Second kill window: the final page/cursor is durable but the engine has
    // not yet atomically adopted treeBaseRoot. A cold renderer must rebuild
    // parity from sync-base without requesting or applying any page again.
    const completedBase = new ObsetyncSyncBase(app);
    await completedBase.load();
    let unexpectedPageRequest = false;
    const completedApi = {
        supportsPagedDiff: async () => true,
        getDiffPage: async () => {
            unexpectedPageRequest = true;
            throw new Error("completed cursor requested another page");
        },
        getRootAt: async () => new Uint8Array([9]),
    } as any;
    const staleCompletedTree = makeTree(targetRoot);
    staleCompletedTree.build_from_entries(JSON.stringify([{ path: "stale.md" }]));
    for (const rootBytes of [null, new Uint8Array([8])]) {
        const badApi = { ...completedApi, getRootAt: async () => rootBytes };
        const checkingWasm = { ...wasm, wasm_root_hash_from_bytes: () => sourceRoot };
        const expected = rootBytes ? "failed hash verification" : "expired before completion";
        let error: unknown;
        try {
            await pull(badApi, io as any, completedBase, "vault", sourceRoot, checkingWasm, staleCompletedTree);
        } catch (caught) { error = caught; }
        check(String(error).includes(expected), "unverified resumed root passed final verification");
        check(completedBase.diffPageCheckpoint?.toRoot === targetRoot,
            "failed verification discarded the pinned target");
    }
    const completedPerf = trace.begin("pull");
    const completedResult = await pull(
        completedApi,
        io as any,
        completedBase,
        "vault",
        sourceRoot,
        wasm,
        staleCompletedTree,
        undefined, undefined, undefined, undefined, completedPerf,
    );
    completedPerf.finish();
    const completedRecord = trace.recent().at(-1)!;
    assert.deepEqual([completedRecord.filesCompleted, completedRecord.filesTotal, completedRecord.filesNeeded,
        completedRecord.bytesTotal, completedRecord.bytesNeeded], [0, 0, 0, 0, 0]);
    assert.equal(completedResult.applied, 2);
    check(!unexpectedPageRequest, "completed checkpoint fetched a duplicate page");
    check(completedResult.requiresTreeRebuild === true,
        "completed checkpoint did not require a base-derived tree replacement");
    check(completedResult.treeParity === null,
        "stale completed-checkpoint tree was compared before its required replacement");
    check(downloads.join() === `${hashA},${hashB}`, "completed checkpoint redownloaded content");
}

async function legacyTornCursorImportPreservesAppliedPrefix(): Promise<void> {
    const adapter = new MemorySegmentedIO();
    const walPath = ".obsidian/plugins/obsetync/sync-base.wal.ndjson";
    const hash = "a".repeat(64);
    // Explicit pre-segmented WAL-only fixture: without a snapshot there is no
    // ambiguous cut, so the valid prefix can be imported and the cursor replayed.
    const original = `${JSON.stringify({ op: "set", path: "legacy-applied.md",
        entry: { hash, mtime: 101, treeMtime: 99, size: 1 } })}\n{"op":"diff-pa`;
    adapter.files.set(walPath, original);
    const app = { vault: { adapter } } as any;
    const imported = new ObsetyncSyncBase(app);
    await imported.load();
    check(imported.getHash("legacy-applied.md") === hash, "legacy torn cursor discarded the applied entry prefix");
    check(imported.getTreeMtime("legacy-applied.md") === 99, "legacy import lost server-tree mtime");
    check(imported.diffPageCheckpoint === null, "legacy torn cursor advanced imported progress");
    check(adapter.files.get(walPath) === original, "legacy import overwrote the original WAL evidence");
    check(adapter.files.has(`${SYNC_BASE_STORE_PATH}/head.json`), "legacy prefix was not published into the versioned store");
    const restarted = new ObsetyncSyncBase(app);
    await restarted.load();
    check(restarted.getHash("legacy-applied.md") === hash && restarted.diffPageCheckpoint === null,
        "cold restart lost the imported prefix or resurrected its incomplete cursor");
    check(adapter.files.get(walPath) === original, "versioned restart changed the preserved legacy WAL");
}

async function firstSnapshotCapacity(): Promise<void> {
    const toRoot = "e".repeat(64), hash = "1".repeat(64);
    for (const mode of ["oversize", "bad-count", "wrong-root", "expired", "legacy", "resume", "short", "valid"]) {
        const adapter = new MemorySegmentedIO(), app = { vault: { adapter } } as any;
        const base = new ObsetyncSyncBase(app); await base.load();
        const io = new MemoryVaultIO();
        let downloads = 0, pages = 0;
        const page = [addition("note.md", hash, 1)];
        const api = {
            supportsPagedDiff: async () => mode !== "legacy",
            getDiff: async () => Array(65_537).fill(page[0]),
            getDiffPage: async (_vault: string, fromRoot: string) => {
                if (++pages > 1) throw new Error("Synthetic interruption");
                return { fromRoot, toRoot, deltas: page, nextCursor: mode === "resume" ? Uint8Array.of(9) : null, wireBytes: 128 };
            },
            getRootAt: async (_vault: string, root: string) => {
                assert.equal(root, toRoot); return mode === "expired" ? null : Uint8Array.of(2);
            },
            getContent: async () => { downloads++; return Uint8Array.of(1); },
        } as any;
        const wasm = { wasm_hash: () => hash, wasm_root_hash_from_bytes: () => mode === "wrong-root" ? "0".repeat(64) : toRoot,
            wasm_root_count_from_bytes: () => mode === "bad-count" ? undefined : mode === "valid" ? 1 :
                (mode === "resume" && pages === 1) || mode === "short" ? 2 : 65_537,
            Hasher: class { update() {} finalize() { return hash; } free() {} } } as any;
        const run = (store: ObsetyncSyncBase) => pull(api, io as any, store, "vault", null, wasm, null);
        if (mode === "valid") {
            await run(base);
            check(downloads === 1 && io.writes.length === 1, "eligible first pull was blocked");
            continue;
        }
        if (mode === "resume") {
            await assert.rejects(run(base), /Synthetic interruption/);
            check(downloads === 1 && io.writes.length === 1, "eligible first page was refused");
            pages = 0;
            wasm.wasm_root_count_from_bytes = () => 65_537;
            downloads = 0; io.writes.length = 0;
        }
        await assert.rejects(run(base), /rebuild at most|Cannot verify the (first snapshot|file count)|First snapshot file count mismatch/);
        const cold = new ObsetyncSyncBase(app); await cold.load();
        check(cold.verifiedBaseRequired && !cold.treeBaseRoot, "oversize snapshot lost its durable publication fence");
        check(downloads === 0 && io.writes.length === 0, "started file transfer before verifying snapshot capacity");
    }
}

async function incrementalSnapshotCapacity(): Promise<void> {
    const source = "a".repeat(64), target = "b".repeat(64), hash = "c".repeat(64);
    for (const mode of ["paged", "resume", "complete", "legacy", "idle", "legacy-head-changed", "first-empty", "read-error"]) {
        const app = { vault: { adapter: new MemorySegmentedIO() } } as any;
        const base = new ObsetyncSyncBase(app); await base.load();
        const io = new MemoryVaultIO(), first = mode === "first-empty", idle = mode === "idle";
        const fromRoot = first ? null : source, toRoot = idle ? source : target;
        if (fromRoot) base.setTreeBaseRoot(fromRoot);
        if (mode === "complete" || mode === "resume") base.setDiffPageCheckpoint({
            version: 1, vaultId: "vault", fromRoot: source, toRoot, complete: mode === "complete",
            nextCursorHex: mode === "complete" ? null : "01", recordsSeen: 1, filesApplied: 1,
            bytesTotal: 1, downloaded: 1, bytesDownloaded: 1, deltasHadMtime: true,
        });
        await base.checkpoint();
        const before = base.diffPageCheckpoint, deltas = first || idle ? [] : [addition("new.md", hash, 1)];
        let reads = 0, downloads = 0;
        const root = async () => Uint8Array.of(++reads);
        const api = {
            supportsPagedDiff: async () => !first && mode !== "read-error" && !mode.startsWith("legacy"),
            getDiff: async () => mode === "read-error" ? [] : deltas,
            getRoot: async () => {
                const bytes = await root();
                if (mode === "read-error") throw new Error("Cannot read head");
                return bytes;
            },
            getRootAt: root,
            getDiffPage: async () => ({ fromRoot, toRoot, deltas, nextCursor: null, wireBytes: 128 }),
            getContent: async () => { downloads++; return Uint8Array.of(1); },
        };
        const wasm = byteHasher(toRoot, () => hash);
        wasm.wasm_root_count_from_bytes = () => idle || (mode === "legacy-head-changed" && reads === 1) ? 1 : 65_537;
        const result = pull(api as any, io as any, base, "vault", fromRoot, wasm, null,
            undefined, undefined, mode === "legacy-head-changed" ? new Set(["new.md"]) : undefined);
        if (idle) await result;
        else await assert.rejects(result, mode === "read-error" ? /Cannot read head/ : /Server snapshot has 65537/);
        const cold = new ObsetyncSyncBase(app); await cold.load();
        assert.equal(cold.treeBaseRoot, fromRoot);
        assert.equal(cold.verifiedBaseRequired, first);
        if (!idle) assert.equal(cold.lastSyncTimestamp, 0);
        assert.deepEqual(cold.diffPageCheckpoint, before);
        assert.equal(reads, mode === "legacy-head-changed" ? 2 : 1);
        check(!downloads && !io.writes.length, mode + " changed files during capacity check");
    }
}

async function capacityAfterLocalDeferrals(): Promise<void> {
    const fromRoot = "a".repeat(64), toRoot = "b".repeat(64), hash = "c".repeat(64);
    for (const mode of ["replace", "later-delete", "held", "failed-rebase", "rename", "untracked-rename"]) {
        const app = { vault: { adapter: new MemorySegmentedIO() } } as any;
        const base = new ObsetyncSyncBase(app); await base.load(); base.setTreeBaseRoot(fromRoot);
        const io = new MemoryVaultIO(), tree = makeTree(toRoot);
        const rename = mode.endsWith("rename"), held = mode === "held" || mode === "failed-rebase";
        for (const path of mode === "untracked-rename" ? [] : held ? ["old.md", "held.md"] : ["old.md"]) {
            base.setEntry(path, hash, 100, 1);
            io.files.set(path, { bytes: Uint8Array.of(1), mtime: 100 });
        }
        await base.checkpoint();
        const current = base.entryCount.bind(base), omitted = 65_536 - current();
        base.entryCount = () => omitted + current();
        const removed: string[] = [];
        tree.root_hash_hex = () => fromRoot;
        tree.candidate_delete_batch = (json: string) => {
            if (mode === "failed-rebase") throw new Error("synthetic rebase failure");
            removed.push(...JSON.parse(json));
        };
        const added = addition("new.md", hash, 1);
        const deltas: FileDelta[] = rename ? [{ ...added, action: "renamed", old_path: "old.md" }]
            : [{ action: "deleted", path: "old.md" }, added];
        if (held) deltas.push({ action: "deleted", path: "held.md" }, addition("new2.md", hash, 2));
        let downloads = 0;
        const api = {
            supportsPagedDiff: async () => true, getRootAt: async () => Uint8Array.of(1),
            getDiffPage: async () => ({ fromRoot, toRoot, deltas, nextCursor: null, wireBytes: 128 }),
            getContent: async () => { downloads++; return Uint8Array.of(1); },
        };
        const wasm = byteHasher(toRoot, () => hash);
        wasm.wasm_root_count_from_bytes = () => 65_536;
        const run = () => pull(api as any, io as any, base, "vault", fromRoot, wasm, tree,
            undefined, undefined, new Set(["held.md"]));
        if (mode === "later-delete") {
            // Path order puts new.md on a page before old.md.
            Object.assign(api, { getDiffPage: async (_v: string, _from: string, _to: string, cursor: Uint8Array | null) =>
                ({ fromRoot, toRoot, deltas: [cursor ? deltas[0] : added],
                    nextCursor: cursor ? null : Uint8Array.of(1), wireBytes: 128 }) });
            await assert.rejects(run(), /Local base would exceed/);
            assert.equal(base.diffPageCheckpoint, null);
            assert.equal(downloads, 0);
            assert.equal(base.getEntry("old.md"), null);
            assert.equal(base.entryCount(), 65_535);
        }
        const result = run();
        if (held || mode === "untracked-rename") {
            if (mode === "failed-rebase") await assert.rejects(result, PullTreeRebaseError);
            else await assert.rejects(result, /Local base would exceed/);
            const cold = new ObsetyncSyncBase(app); await cold.load();
            assert.equal(cold.diffPageCheckpoint, null);
            assert.equal(cold.treeBaseRoot, fromRoot);
            assert.equal(cold.getEntry("old.md"), null);
            assert.equal(!!cold.getEntry("held.md"), held);
            assert.deepEqual(removed, mode === "held" ? ["old.md"] : []);
            check(!downloads && !io.writes.length, mode + " exceeded capacity before rebase");
        } else {
            assert.equal((await result).deferredCount, 0);
            assert.equal(downloads, rename ? 0 : 1);
            assert.equal(base.getEntry("old.md"), null);
            assert.equal(base.getHash("new.md"), hash);
            check(base.entryCount() === 65_536, mode + " failed to reuse a freed slot");
        }
    }
}

async function longSnapshotCapacity(): Promise<void> {
    const hash = "1".repeat(64), toRoot = "e".repeat(64), source = "0".repeat(64);
    for (const mode of ["long", "short", "legacy", "interrupted", "drift", "resume"]) {
        const adapter = new MemorySegmentedIO(), app = { vault: { adapter } } as any;
        const base = new ObsetyncSyncBase(app); await base.load();
        const io = new MemoryVaultIO();
        const suffix = "я".repeat(mode === "short" ? 0 : 160);
        const delta = (n: number) => addition(`${String(n).padStart(6, "0")}${suffix}.md`, hash, 1);
        let requests = 0, downloads = 0, measured = false, started = false;
        if (mode === "resume") {
            base.setVerifiedBaseRequired(true);
            base.setDiffPageCheckpoint({ version: 1, vaultId: "vault", fromRoot: source, toRoot,
                nextCursorHex: "01", complete: false, recordsSeen: 1024, filesApplied: 1024,
                downloaded: 1024, bytesTotal: 1024, bytesDownloaded: 1024, deltasHadMtime: true });
            await base.checkpoint();
        }
        const api = {
            supportsPagedDiff: async () => mode !== "legacy",
            getDiff: async () => Array.from({ length: 65_536 }, (_, n) => delta(n)),
            getDiffPage: async (_vault: string, fromRoot: string, pinned: string | null, cursor: Uint8Array | null) => {
                const page = cursor?.[0] ?? 0;
                if (requests++ > 0) assert.equal(pinned, toRoot);
                if (page === 0 && measured) {
                    started = true;
                    throw new Error("Application pass started");
                }
                if (mode === "interrupted" && page === 1) throw new Error("Metadata interrupted");
                return { fromRoot, toRoot: mode === "drift" && page === 1 ? hash : toRoot, wireBytes: 512 * 1024,
                    nextCursor: page === 63 ? null : Uint8Array.of(page + 1),
                    deltas: Array.from({ length: 1024 }, (_, n) => delta(page * 1024 + n)) };
            },
            getRootAt: async () => Uint8Array.of(1),
            getRoot: async () => Uint8Array.of(1),
            getContent: async () => { downloads++; throw new Error("Premature file transfer"); },
        };
        const wasm = { wasm_root_hash_from_bytes: () => toRoot, wasm_root_version_from_bytes: () => 1,
            wasm_root_count_from_bytes: () => 65_536 };
        const expected = mode === "short" ? /Application pass started/ : mode === "interrupted"
            ? /Metadata interrupted/ : mode === "drift" ? /verify the first snapshot metadata/ : /index input budget/;
        await assert.rejects(pull(api as any, io as any, base, "vault", null, wasm as any, null,
            text => { if (text.includes("checking capacity")) measured = true; }), expected);
        const cold = new ObsetyncSyncBase(app); await cold.load();
        check(started === (mode === "short"), `${mode}: capacity decision incorrect`);
        check(!downloads && !io.writes.length && !cold.entryCount(), `${mode}: file work escaped preflight`);
        check(cold.verifiedBaseRequired && !cold.treeBaseRoot, `${mode}: lost publication fence`);
        check((cold.diffPageCheckpoint?.recordsSeen ?? 0) === (mode === "resume" ? 1024 : 0),
            `${mode}: metadata scan moved the durable cursor`);
    }
}

async function invalidHistoricalRootFailsClosed(): Promise<void> {
    const adapter = new MemorySegmentedIO();
    const app = { vault: { adapter } } as any;
    const io = new MemoryVaultIO();
    const sourceRoot = "1".repeat(64);
    const targetRoot = "2".repeat(64);
    const hash = "a".repeat(64);
    const syncBase = new ObsetyncSyncBase(app);
    await syncBase.load();
    const api = {
        supportsPagedDiff: async () => true,
        getDiffPage: async () => ({
            fromRoot: sourceRoot,
            toRoot: targetRoot,
            deltas: [addition("doc.md", hash, 1)],
            nextCursor: null,
            wireBytes: 128,
        }),
        getRootAt: async () => new Uint8Array([9]),
        getContent: async () => new Uint8Array([1]),
    } as any;
    const wasm = {
        wasm_hash: () => hash,
        Hasher: class { update(): void {} finalize(): string { return hash; } free(): void {} },
        // A malformed RootNode is represented by the real WASM API as
        // undefined, and must never be accepted merely because it is falsy.
        wasm_root_hash_from_bytes: () => undefined,
    } as any;
    let rejected = false;
    try {
        await pull(api, io as any, syncBase, "vault", sourceRoot, wasm, makeTree(targetRoot));
    } catch (error) {
        rejected = String(error).includes("failed hash verification");
    }
    check(rejected, "malformed historical root bytes were accepted");
    check(syncBase.treeBaseRoot === null, "unverified historical root advanced the tree base");
}

async function pagedCursorWaitsForAdmittedMutationRetirement(): Promise<void> {
    const adapter = new MemorySegmentedIO();
    const app = { vault: { adapter } } as any;
    const io = new MemoryVaultIO();
    const sourceRoot = "3".repeat(64), targetRoot = "4".repeat(64);
    const hash = "c".repeat(64);
    const cursor = new Uint8Array([0x4f, 0x42, 0x43, 0x31, 9]);
    const syncBase = new ObsetyncSyncBase(app);
    await syncBase.load();
    syncBase.setEntry("existing.md", "d".repeat(64), 1, 1);
    await syncBase.save();

    type Entry = { path: string; hash: string; mtime_ms: number; size: number };
    const committed = new Map<string, Entry>([["existing.md", {
        path: "existing.md", hash: "d".repeat(64), mtime_ms: 1, size: 1,
    }]]);
    let candidate: Map<string, Entry> | null = null;
    let phase: "idle" | "begin" | "plan" | "planned" | "build" | "ready" | "retiring" = "idle";
    let token = 0, revision = 0, payload = "";
    const tree = {
        tree_version: () => 2,
        root_hash_hex: () => committed.size === 2 ? targetRoot : sourceRoot,
        candidate_revision: () => revision,
        has_candidate: () => candidate !== null,
        begin_candidate_job() { check(phase === "idle", "paged candidate begin overlapped work"); phase = "begin"; return ++token; },
        step_tree_job(value: number, units: number) {
            check(value === token && units === 1 && phase === "begin", "invalid paged candidate begin step");
            return { done: true, units: 1, completed: 1, remaining: 0, reachable: 1 };
        },
        finish_candidate_job(value: number) {
            check(value === token && phase === "begin", "invalid paged candidate begin finish");
            candidate = new Map(committed); revision++; phase = "idle"; return 1;
        },
        cancel_tree_job() { throw new Error("paged admitted candidate unexpectedly cancelled"); },
        begin_candidate_update_job(value: string) {
            check(phase === "idle" && candidate !== null, "paged update lacks candidate");
            payload = value; phase = "plan"; return ++token;
        },
        begin_candidate_delete_job() { throw new Error("unexpected paged delete"); },
        finish_candidate_mutation_job() { throw new Error("paged V2 mutation used consuming finish"); },
        step_candidate_mutation_output_memory_v1_job(value: number, units: number) {
            check(value === token && units === TREE_CANDIDATE_MUTATION_STEP_UNITS,
                "invalid paged mutation step");
            if (phase === "plan") {
                phase = "planned";
                return { done: false, units: 1, completed: 1, remaining: 1, reachable: 0, phase: "plan ready" };
            }
            check(phase === "build", "paged mutation crossed admission"); phase = "ready";
            return { done: true, units: 1, completed: 2, remaining: 0, reachable: 1, phase: "ready" };
        },
        candidate_mutation_output_memory_plan_v1_job() {
            check(phase === "planned", "paged mutation plan read in wrong phase");
            return { schema: 1, scope: "v2-candidate-mutation-output", nodePayloadBytes: 70,
                rangeEndpointPeakRequestedBytes: 20, rangeEndpointResidentRequestedBytes: 10,
                peakAdmissionBytes: 90, residentAdmissionBytes: 80 };
        },
        resume_candidate_mutation_output_memory_v1_job(value: number, node: number, peak: number, resident: number) {
            check(value === token && phase === "planned" && node === 70 && peak === 20 && resident === 10,
                "paged mutation resume witnesses changed"); phase = "build";
        },
        candidate_mutation_output_memory_ready_v1_job() {
            check(phase === "ready", "paged mutation Ready read in wrong phase");
            return { schema: 1, scope: "v2-candidate-mutation-output", stagedNodePayloadBytes: 40,
                rangeEndpointResidentRequestedBytes: 10, residentAdmissionBytes: 50 };
        },
        finish_candidate_mutation_job_deferred(value: number) {
            check(value === token && phase === "ready" && candidate !== null, "paged mutation finish lost owner");
            const target = candidate!;
            for (const entry of JSON.parse(payload)) target.set(entry.path, entry);
            revision++; phase = "retiring";
        },
        cancel_candidate_mutation_job_deferred() { throw new Error("paged admitted mutation unexpectedly cancelled"); },
        step_tree_retirement(value: number, units: number) {
            check(value === token && units === 256 && phase === "retiring", "invalid paged mutation retirement");
            phase = "idle"; return { done: true, units: 1, completed: 1 };
        },
        candidate_update_batch() { throw new Error("paged V2 mutation used legacy update"); },
        candidate_delete_batch() { throw new Error("paged V2 mutation used legacy delete"); },
        commit_candidate() {
            check(phase === "idle" && candidate !== null, "paged candidate committed before retirement");
            const target = candidate!; committed.clear();
            for (const [path, entry] of target) committed.set(path, entry);
            candidate = null; revision++;
        },
        abort_candidate() { candidate = null; revision++; },
    } as any;
    const admission = new RootTreeResidentAdmission({ capacityBytes: 90 });
    let pageCalls = 0, rootFetches = 0, retirementEnteredResolve!: () => void;
    let releaseRetirementResolve!: () => void;
    const retirementEntered = new Promise<void>(resolve => { retirementEnteredResolve = resolve; });
    const releaseRetirement = new Promise<void>(resolve => { releaseRetirementResolve = resolve; });
    const api = {
        supportsPagedDiff: async () => true,
        getDiffPage: async () => {
            pageCalls++;
            if (pageCalls === 1) return {
                fromRoot: sourceRoot, toRoot: targetRoot,
                deltas: [addition("new.md", hash, 3)], nextCursor: cursor, wireBytes: 128,
            } satisfies DiffPage;
            throw new Error("stop after admitted page cursor");
        },
        getRootAt: async () => { rootFetches++; return new Uint8Array([9]); },
        getContent: async () => new Uint8Array([3]),
    } as any;
    try {
        const work = pull(api, io as any, syncBase, "vault", sourceRoot,
            { wasm_hash: () => hash, wasm_root_hash_from_bytes: () => targetRoot,
                Hasher: class { update(): void {} finalize(): string { return hash; } free(): void {} } } as any,
            tree, undefined, undefined, undefined, undefined, undefined, undefined, {
                residentAdmission: admission,
                cooperate: async () => { await Promise.resolve(); },
                cooperateRetirement: async () => {
                    retirementEnteredResolve();
                    await releaseRetirement;
                },
                assertCurrent: () => {},
            });
        await retirementEntered;
        check(syncBase.getHash("new.md") === hash,
            "held paged mutation lost the already durable base row");
        check(syncBase.diffPageCheckpoint === null,
            "paged cursor advanced before admitted mutation retirement completed");
        check(pageCalls === 1 && rootFetches === 0,
            "paged pull requested later transport work before mutation retirement");
        releaseRetirementResolve();
        let rejected = false;
        try { await work; } catch (error) { rejected = String(error).includes("stop after admitted page cursor"); }
        check(rejected, "paged barrier fixture did not stop after publishing the first cursor");
        const checkpoint = syncBase.diffPageCheckpoint;
        check(checkpoint !== null,
            "paged checkpoint disappeared after admitted mutation retirement");
        check(checkpoint?.nextCursorHex === diffCursorToHex(cursor) && checkpoint?.complete === false,
            "paged cursor was not published exactly after admitted mutation retirement");
        const restartedBase = new ObsetyncSyncBase(app);
        await restartedBase.load();
        check(restartedBase.diffPageCheckpoint?.nextCursorHex === diffCursorToHex(cursor) &&
            restartedBase.diffPageCheckpoint?.complete === false,
            "admitted mutation cursor was not durable across sync-base reload");
        check(pageCalls === 2 && rootFetches === 0 && committed.has("new.md"),
            "paged mutation barrier did not commit before requesting the next page");
        check(admission.snapshot().residentBytes === 50,
            "paged committed mutation lost its resident output cohort");
        admission.releaseResidentAfterFree(tree);
    } finally {
        releaseRetirementResolve();
        admission.close();
    }
}

function byteHasher(toRoot: string, hash: (n: number) => string) {
    return { wasm_hash: (bytes: Uint8Array) => hash(bytes[0]), wasm_root_hash_from_bytes: () => toRoot,
        Hasher: class { private b = 0; update(bytes: Uint8Array) { this.b = bytes[0]; }
            finalize() { return hash(this.b); } free() {} } } as any;
}

async function progressUsesSnapshotNotPageSize(): Promise<void> {
    for (const previous of [null, "1".repeat(64)]) {
        const app = { vault: { adapter: new MemorySegmentedIO() } } as any;
        const base = new ObsetyncSyncBase(app); await base.load();
        const io = new MemoryVaultIO(), toRoot = "e".repeat(64);
        const hash = (n: number) => String(n).repeat(64);
        const wasm = byteHasher(toRoot, hash);
        wasm.wasm_root_count_from_bytes = () => previous ? 40 : 3;
        const trace = new PerfTrace({ monitorEventLoop: false });
        const observed: Array<[number, number | null]> = [];
        let interrupt = true;
        const api = {
            supportsPagedDiff: async () => true,
            getRootAt: async () => Uint8Array.of(1),
            getDiffPage: async (_: string, fromRoot: string, _target: string, cursor: Uint8Array | null) => {
                if (cursor && interrupt) throw Error("stop between pages");
                const n = cursor ? cursor[0] : 1;
                return { fromRoot, toRoot, deltas: [addition(n + ".md", hash(n), n)],
                    nextCursor: n === 3 ? null : Uint8Array.of(n + 1), wireBytes: 128 };
            },
            getContent: async (value: string) => {
                const [op] = trace.activeSnapshots();
                observed.push([op.filesCompleted, op.filesTotal]);
                return Uint8Array.of(Number(value[0]));
            },
        } as any;
        const run = async () => {
            const op = trace.begin("pull");
            try { await pull(api, io as any, base, "vault", previous, wasm, null,
                undefined, undefined, undefined, undefined, op); }
            finally { op.finish(); }
        };
        await assert.rejects(run(), /stop between pages/);
        interrupt = false;
        await run();
        assert.deepEqual(observed, previous ? [[0, null], [0, null], [1, 2]] : [[0, 3], [0, 2], [1, 2]]);
    }
}

async function mobileEditorGetsMoreFrequentYields(): Promise<void> {
    const tuning = getHashTuning();
    try {
        for (const runtime of ["mobile", "desktop"] as const) {
            configureHashTuning({ ...tuning, runtime, maxBatchFiles: 8, applyConcurrency: 3 });
            const adapter = new MemorySegmentedIO(), base = new ObsetyncSyncBase({ vault: { adapter } } as any);
            await base.load();
            const io = new MemoryVaultIO(), toRoot = "e".repeat(64), windows: number[] = [];
            const hash = (n: number) => n.toString(16).repeat(64);
            const deltas = Array.from({ length: 8 }, (_, i) => addition(i + ".md", hash(i + 1), i + 1));
            const api = {
                supportsPagedDiff: async () => true,
                getDiffPage: async () => ({ toRoot, deltas, nextCursor: null, wireBytes: 128 }),
                getRootAt: async () => Uint8Array.of(1),
                getContent: async (value: string) => Uint8Array.of(parseInt(value[0], 16)),
            } as any;
            const wasm = byteHasher(toRoot, hash);
            const guard = { has: () => false, editing: () => windows.length > 0 && windows.length < 3 };
            const result = await pull(api, io as any, base, "vault", null, wasm, null, undefined, undefined,
                guard, undefined, undefined, undefined, undefined, async () => {
                    if (io.writes.length !== windows[windows.length - 1]) windows.push(io.writes.length);
                });
            assert.equal(result.downloaded, 8);
            assert.deepEqual(windows, runtime === "mobile" ? [3, 4, 5, 8] : [3, 6, 8]);
            assert.equal(base.diffPageCheckpoint?.complete, true);
            await base.closeAndDrain();
        }
    } finally { configureHashTuning(tuning); }
}

async function downloadPriorityStaysInsideIndependentBatches(): Promise<void> {
    const tuning = getHashTuning();
    configureHashTuning({ ...tuning, maxBatchFiles: 2, applyConcurrency: 1, readConcurrency: 1 });
    try {
        for (const mode of ["server", "newest", "delete", "rename", "duplicate", "ancestor", "equal", "unknown", "conflict"]) {
            const adapter = new MemorySegmentedIO(), base = new ObsetyncSyncBase({ vault: { adapter } } as any);
            await base.load();
            const io = new MemoryVaultIO(), toRoot = "e".repeat(64), cursor = Uint8Array.of(9);
            const hash = (n: number) => n.toString(16).repeat(64);
            const first = [
                addition("a.md", hash(1), 1), addition("b.md", hash(2), 2),
                addition("c.md", hash(3), 3), addition("d.md", hash(4), 4),
            ];
            first.forEach((delta, index) => { delta.mtime_ms = mode === "equal" ? 5 : [10, 30, 20, 40][index]; });
            if (mode === "unknown") { first[0].mtime_ms = undefined; first[2].mtime_ms = undefined; }
            if (mode === "conflict") io.files.set("a.md", { bytes: Uint8Array.of(9), mtime: 1 });
            if (mode === "delete") first.push({ action: "deleted", path: "ignored-delete" });
            if (mode === "rename") first.push({ action: "renamed", old_path: "ignored-old", path: "ignored-new", hash: hash(5), size: 1 });
            if (mode === "duplicate") first.push(addition("a.md", hash(5), 5));
            if (mode === "ancestor") first[1].path = "a.md/child.md";
            const second = [addition("e.md", hash(6), 6), addition("f.md", hash(7), 7)];
            second[0].mtime_ms = 1; second[1].mtime_ms = 9999;
            const requests: string[] = []; let pages = 0, writesBeforeNextPage = -1;
            const api = {
                supportsPagedDiff: async () => true,
                getDiffPage: async (_vault: string, fromRoot: string) => {
                    pages++;
                    if (pages === 2) writesBeforeNextPage = io.writes.length;
                    return { fromRoot, toRoot, deltas: pages === 1 ? first : second,
                        nextCursor: pages === 1 ? cursor : null, wireBytes: 128 };
                },
                getRootAt: async () => Uint8Array.of(1),
                getContent: async (value: string) => { requests.push(value); return Uint8Array.of(parseInt(value[0], 16)); },
            } as any;
            const wasm = byteHasher(toRoot, hash);
            await pull(api, io as any, base, "vault", null, wasm, null, undefined, undefined,
                undefined, path => path.startsWith("ignored-"), undefined, undefined, undefined, undefined, undefined,
                mode === "server" ? "server" : "newest");
            const expected = mode === "newest" || mode === "unknown" ? [2, 1, 4, 3] :
                mode === "conflict" ? [1, 2, 4, 3] : [1, 2, 3, 4];
            check(requests.slice(0, 4).join() === expected.map(hash).join(), `${mode}: batch ordering changed`);
            check(writesBeforeNextPage >= 3, `${mode}: fetched later page before applying its predecessor`);
            check(requests.slice(-2).join() === (mode === "server" ? [6, 7] : [7, 6]).map(hash).join(),
                `${mode}: later page order or boundary changed`);
        }
    } finally { configureHashTuning(tuning); }
}

async function newestBatchResumesWithoutSkippingItsPage(): Promise<void> {
    const tuning = getHashTuning();
    configureHashTuning({ ...tuning, maxBatchFiles: 2, applyConcurrency: 1, readConcurrency: 1 });
    try {
        const adapter = new MemorySegmentedIO(), app = { vault: { adapter } } as any;
        const base = new ObsetyncSyncBase(app); await base.load();
        const io = new MemoryVaultIO(), toRoot = "e".repeat(64), hash = (n: number) => n.toString(16).repeat(64);
        const deltas = [1, 2, 3, 4].map(n => addition(`${n}.md`, hash(n), n));
        deltas.forEach((delta, index) => { delta.mtime_ms = [1, 9, 2, 8][index]; });
        const requests: string[] = [];
        const api = {
            supportsPagedDiff: async () => true,
            getDiffPage: async (_vault: string, fromRoot: string) => ({ fromRoot, toRoot, deltas, nextCursor: null, wireBytes: 128 }),
            getRootAt: async () => Uint8Array.of(1),
            getContent: async (value: string) => { requests.push(value); return Uint8Array.of(parseInt(value[0], 16)); },
        } as any;
        const wasm = byteHasher(toRoot, hash);
        let afterWrites = 0;
        await assert.rejects(pull(api, io as any, base, "vault", null, wasm, null, undefined, undefined,
            undefined, undefined, undefined, async () => {
                if (io.writes.length === 2 && ++afterWrites === 2) throw new Error("stop after first batch");
            }, undefined, async () => {}, undefined, "newest"), /stop after first batch/);
        const cold = new ObsetyncSyncBase(app); await cold.load();
        check(cold.diffPageCheckpoint === null && cold.getHash("1.md") === hash(1) && cold.getHash("2.md") === hash(2),
            "interrupted prioritized batch advanced cursor or lost durable entries");
        check(requests.join() === [hash(2), hash(1)].join(), "first prioritized batch order changed");
        const replay = await pull(api, io as any, cold, "vault", null, wasm, null, undefined, undefined,
            undefined, undefined, undefined, undefined, undefined, undefined, undefined, "newest");
        check(replay.deferredCount === 0 && cold.diffPageCheckpoint?.complete === true,
            "replayed prioritized page was not completed");
        check(requests.join() === [hash(2), hash(1), hash(4), hash(3)].join(),
            "replay redownloaded already verified entries or reordered the wrong batch");
    } finally { configureHashTuning(tuning); }
}

void rendererKillResumesAfterDurablePage()
    .then(legacyTornCursorImportPreservesAppliedPrefix)
    .then(firstSnapshotCapacity)
    .then(incrementalSnapshotCapacity)
    .then(capacityAfterLocalDeferrals)
    .then(longSnapshotCapacity)
    .then(invalidHistoricalRootFailsClosed)
    .then(pagedCursorWaitsForAdmittedMutationRetirement)
    .then(progressUsesSnapshotNotPageSize)
    .then(mobileEditorGetsMoreFrequentYields)
    .then(downloadPriorityStaysInsideIndependentBatches)
    .then(newestBatchResumesWithoutSkippingItsPage)
    .then(() => console.log(`paged-pull.test: ${assertions} assertions passed`))
    .catch((error) => {
        console.error(error);
        process.exitCode = 1;
    });
