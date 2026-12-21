import { strict as assert } from "node:assert";
import { FirstNotePreviewScan, FirstNotePreviewSession, previewPathClear, scheduleFirstNotePreview, type FirstNotePreview } from "./first-note-preview";
import { ObsetyncApi, BulkObjectKind, type DiffPage, type FileDelta } from "./api";
import { BULK_MAX_OBJECT_BYTES, encodeBulkUploadPack } from "./bulk-codec";
import { ResourceBudget } from "./resource-budget";
import { reserveTransientWorkset, transientMemorySnapshot } from "./transient-memory";
import { ResourceVisibilityGate } from "./resource-governor";
import { fixture, turns } from "./engine-root-test-fixture";
import { pull } from "./pull";
import { configureHashTuning, hashTuningForRuntime } from "./hash-runtime";

const zero = "0".repeat(64), root = "a".repeat(64), hash = "1".repeat(64);
const note = (path: string, mtime: number, size = 4): FileDelta => ({ action: "added", path, hash, size, mtime_ms: mtime });
const page = (deltas: FileDelta[], nextCursor: Uint8Array | null = null): DiffPage =>
    ({ fromRoot: zero, toRoot: root, deltas, nextCursor, wireBytes: 0 });
const head = (): DiffPage => ({ fromRoot: root, toRoot: root, deltas: [], nextCursor: null, wireBytes: 0 });

async function scans(): Promise<void> {
    const incomplete = new FirstNotePreviewScan(root, 2);
    await incomplete.observe(page([note("a.md", 1)], new Uint8Array([1])));
    assert.equal(incomplete.result(), null);
    await incomplete.observe(page([note("b.md", 2)]));
    assert.equal(incomplete.result()?.path, "b.md");
    for (const rows of [[note("a.md", 2), note("A.md", 1)],
        [note("σ.md", 2), note("ς.md", 1)], [note("Straße.md", 1), note("STRASSE.md", 2)],
        [note("a\u0301/n.md", 1), note("Á", 2)], [note("ẞ.md", 1), note("SS.md", 2)],
        [note("Folder/n.md", 1), note("folder", 2)], [note("folder", 1), note("Folder/n.md", 2)]]) {
        const scan = new FirstNotePreviewScan(root, rows.length);
        await scan.observe(page(rows));
        assert.equal(scan.result(), null, "aliases and ancestors must suppress preview");
    }
    const filtered = new FirstNotePreviewScan(root, 4, path => path === "ignored.md");
    await filtered.observe(page([note("old.md", 1), note("ignored.md", 9), note("large.md", 8, 65537), note("image.png", 7)]));
    assert.equal(filtered.result()?.path, "old.md");
    for (const invalid of ["../out.md", "a//b.md", "d/".repeat(65) + "note.md"]) {
        const scan = new FirstNotePreviewScan(root, 2);
        await scan.observe(page([note("a.md", 1), note(invalid, 2)]));
        assert.equal(scan.result(), null);
    }
    // A tie keeps the earliest allowed path in wire order, even across a page boundary.
    const tied = new FirstNotePreviewScan(root, 5, p => p === "secret.md");
    await tied.observe(page([note("a.md", 1), note("b.md", 6), note("c.md", 6)], new Uint8Array([1])));
    await tied.observe(page([note("d.md", 6), note("secret.md", 9)]));
    assert.equal(tied.result()?.path, "b.md");
    let checks = 0;
    const dates = new FirstNotePreviewScan(root, 256, () => { checks++; return false; });
    await dates.observe(page(Array.from({ length: 256 }, (_, i) => note(`day-${1000 + i}.md`, i))));
    assert.equal(dates.result()?.path, "day-1255.md");
    assert.equal(checks, 1, "older rows only need path conflict checks");
    const alias = new FirstNotePreviewScan(root, 2, p => p.startsWith("A"));
    await alias.observe(page([note("A.md", 0), note("a.md", 5)]));
    assert.equal(alias.result(), null, "an older ignored alias must still block the preview");
    const blocked = new FirstNotePreviewScan(root, 1, () => true);
    await blocked.observe(page([note("private.md", 1)]));
    assert.equal(blocked.result(), null);
    const badCount = new FirstNotePreviewScan(root, 3);
    await badCount.observe(page([note("a.md", 1)]));
    assert.equal(badCount.result(), null);
    const badAction = new FirstNotePreviewScan(root, 1);
    await badAction.observe(page([{ ...note("a.md", 1), action: "deleted" }]));
    assert.equal(badAction.result(), null);
    const badRoot = new FirstNotePreviewScan(root, 1);
    await badRoot.observe({ ...page([note("a.md", 1)]), toRoot: zero });
    assert.equal(badRoot.result(), null);
}

async function preview(overrides: { bytes?: Uint8Array; head?: DiffPage; abortDuring?: "content" | "head";
    dirtyDuring?: "content" | "head"; badHash?: boolean } = {}) {
    const controller = new AbortController();
    let dirty = false, release = 0, contentCalls = 0, headCalls = 0, tasks: Promise<void>[] = [];
    const shown: FirstNotePreview[] = [];
    const bytes = overrides.bytes ?? new TextEncoder().encode("note");
    const io = { stat: async () => null } as any;
    const api = {
        getPreviewContentOwned: async () => {
            contentCalls++;
            if (overrides.abortDuring === "content") controller.abort();
            if (overrides.dirtyDuring === "content") dirty = true;
            return { objects: new Map([[hash, bytes]]), release: () => { release++; } } as any;
        },
        previewHeadMatches: async (_vault: string, _root: string, signal: AbortSignal) => {
            assert.equal(signal, controller.signal);
            headCalls++;
            if (overrides.abortDuring === "head") controller.abort();
            if (overrides.dirtyDuring === "head") dirty = true;
            const value = overrides.head ?? head();
            return value.fromRoot === root && value.toRoot === root && !value.nextCursor && !value.deltas.length;
        },
    };
    scheduleFirstNotePreview({
        hook: { signal: controller.signal, isCurrent: () => !dirty,
            run: work => { tasks.push(work()); }, onPreview: value => shown.push(value) },
        candidate: note("note.md", 10, bytes.length), root, vaultId: "fixture", api, io,
        hash: () => overrides.badHash ? zero : hash, hasLocal: () => false,
    });
    await Promise.all(tasks);
    return { shown, release, contentCalls, headCalls };
}

async function lifecycle(): Promise<void> {
    let x = await preview();
    assert.deepEqual(x.shown, [{ path: "note.md", text: "note", root }]);
    assert.equal(x.release, 1);
    for (const config of [
        { abortDuring: "content" as const }, { abortDuring: "head" as const },
        { dirtyDuring: "content" as const }, { dirtyDuring: "head" as const },
        { badHash: true }, { bytes: new Uint8Array([0xff]) }, { bytes: new Uint8Array([1]) },
        { head: { ...head(), toRoot: zero } }, { head: { ...head(), deltas: [note("new.md", 1)] } },
    ]) {
        x = await preview(config);
        assert.deepEqual(x.shown, []);
        assert.equal(x.release, 1, "owned content must be released even on refusal");
    }
    const folder = (...children: unknown[]) => ({ children }) as any;
    const file = { path: "Work/NOTE.md" };
    const dir = { path: "Work", children: [file] };
    assert(!previewPathClear(folder(dir), "work/note.md"));
    assert(!previewPathClear(folder(dir), "work"));
    assert(!previewPathClear(folder({ path: "ς.md" }), "σ.md"));
    assert(!previewPathClear(folder(file), "work/note.md/sub.md"));
    assert(previewPathClear(folder(dir), "work/other.md"));
    assert(!previewPathClear(folder(...Array(513).fill(file)), "other.md"));
    const shown: Array<FirstNotePreview | null> = [];
    const session = new FirstNotePreviewSession(root, () => true, value => shown.push(value));
    const copy = { path: "work/note.md", root, text: "verified" };
    session.onPreview({ ...copy, root: zero });
    assert.equal(shown.length, 0);
    session.onPreview(copy);
    session.changed("unrelated.md");
    assert.deepEqual(shown, [copy]);
    session.changed("Work");
    session.onPreview(copy);
    session.close();
    assert(session.signal.aborted);
    assert.deepEqual(shown, [copy, null]);
}

async function stopDuringRead(): Promise<void> {
    const visibilityGate = new ResourceVisibilityGate("mobile", true), f = await fixture(1);
    let resolve!: () => void;
    const pending = new Promise<void>(done => resolve = done);
    try {
        const { engine } = await f.create("preview", { active: false, visibilityGate });
        const shown: FirstNotePreview[] = [];
        engine.offerFirstNote(root, () => true, (note: FirstNotePreview) => shown.push(note));
        const preview: FirstNotePreviewSession = engine.firstNotePreview;
        preview.run(async () => {
            await pending;
            preview.onPreview({ root, path: "late.md", text: "late" });
        });
        await turns();
        let drained = false;
        const shutdown = engine.stopAndDrain().then(() => { drained = true; });
        await turns();
        assert(preview.signal.aborted && !drained);
        resolve();
        await shutdown;
        assert(drained && !shown.length);
    } finally { resolve(); visibilityGate.dispose(); await f.close(); }
}

async function bulkTransport(): Promise<void> {
    const limits = { maxObjects: 256, maxBytes: 2 * 1024 * 1024, maxObjectBytes: BULK_MAX_OBJECT_BYTES };
    const budget = new ResourceBudget({ capacityBytes: 4 * 1024 * 1024 });
    const api = new ObsetyncApi("http://preview.invalid", "", "", undefined, "mobile", budget);
    const internal = api as any;
    internal.bulkLimits = limits;
    internal.wsDataFrameBytes = null;
    let requestBody: Uint8Array = new Uint8Array();
    let path = "", status = 200, response = new Uint8Array(), calls = 0, decrypts = 0;
    internal.nextSequence = async () => 1;
    internal.getChannel = async () => ({
        encryptRequest: async (_method: string, nextPath: string, body: Uint8Array) => {
            path = nextPath; requestBody = body;
            const wire = new Uint8Array(145 + 72 + 16 + body.length);
            wire[0] = 3;
            return wire;
        },
        decryptResponse: async (_method: string, _path: string, _nonce: Uint8Array, wire: Uint8Array) => {
            decrypts++; return { status, body: wire.subarray(31) };
        },
    });
    (globalThis as any).__obsetyncTestRequestUrl = async () => {
        calls++;
        const wire = new Uint8Array(response.length + 31); wire.set(response, 31);
        return { status: 200, headers: {}, arrayBuffer: wire.buffer, json: null };
    };
    const pack = encodeBulkUploadPack([{ kind: BulkObjectKind.Content, hash, data: new Uint8Array(4) }], limits);
    response = new Uint8Array(13 + pack.length); response.set(new TextEncoder().encode("OBD1"));
    new DataView(response.buffer).setUint32(4, 1, true); new DataView(response.buffer).setUint32(8, 1, true); response.set(pack, 13);
    const signal = new AbortController().signal;
    const owned = await api.getPreviewContentOwned(hash, 4, signal);
    assert.ok(owned);
    assert.equal(path, "/api/v1/bulk/get");
    assert.equal(new DataView(requestBody.buffer, requestBody.byteOffset).getUint32(13, true), 69);
    assert.equal(owned.objects.get(hash)?.byteLength, 4);
    assert.ok(budget.snapshot().usedBytes > 0);
    owned.release();
    assert.equal(budget.snapshot().usedBytes, 0);
    const maxPack = encodeBulkUploadPack([{ kind: BulkObjectKind.Content, hash, data: new Uint8Array(65536) }], limits);
    response = new Uint8Array(13 + maxPack.length); response.set(new TextEncoder().encode("OBD1"));
    new DataView(response.buffer).setUint32(4, 1, true); new DataView(response.buffer).setUint32(8, 1, true);
    response.set(maxPack, 13);
    const max = await api.getPreviewContentOwned(hash, 65536, signal);
    assert.equal(max?.objects.get(hash)?.byteLength, 65536);
    assert.equal(new DataView(requestBody.buffer, requestBody.byteOffset).getUint32(13, true), 65536 + 65);
    max?.release();
    assert.equal(budget.snapshot().usedBytes, 0);
    response = new Uint8Array(13 + pack.length); response.set(new TextEncoder().encode("OBD1"));
    new DataView(response.buffer).setUint32(4, 1, true); new DataView(response.buffer).setUint32(8, 1, true);
    response.set(pack, 13);
    for (const failure of [404, 405, 413]) {
        status = failure;
        const before = calls;
        assert.equal(await api.getPreviewContentOwned(hash, 4, signal), null);
        assert.equal(calls, before + 1, "bulk refusal must not use legacy fallback");
        assert.equal(budget.snapshot().usedBytes, 0);
    }
    status = 200;
    response = new Uint8Array(20000);
    const before = decrypts;
    await assert.rejects(api.getPreviewContentOwned(hash, 4, signal), /admitted byte bound/);
    assert.equal(decrypts, before, "oversize wire is rejected before decrypt");
    assert.equal(budget.snapshot().usedBytes, 0);
    assert.equal(await api.getPreviewContentOwned(hash, 65537, signal), null);
    const stopped = new AbortController(); stopped.abort();
    const beforeAbort = calls;
    await assert.rejects(api.getPreviewContentOwned(hash, 4, stopped.signal));
    assert.equal(calls, beforeAbort);
    assert.equal(budget.snapshot().usedBytes, 0);
    let entered!: () => void, finish!: () => void;
    const requestStarted = new Promise<void>(resolve => { entered = resolve; });
    const requestFinish = new Promise<void>(resolve => { finish = resolve; });
    response = new Uint8Array(13 + pack.length); response.set(new TextEncoder().encode("OBD1"));
    new DataView(response.buffer).setUint32(4, 1, true); new DataView(response.buffer).setUint32(8, 1, true);
    response.set(pack, 13);
    (globalThis as any).__obsetyncTestRequestUrl = async () => {
        entered(); await requestFinish;
        const wire = new Uint8Array(response.length + 31); wire.set(response, 31);
        return { status: 200, headers: {}, arrayBuffer: wire.buffer, json: null };
    };
    const during = new AbortController();
    const pending = api.getPreviewContentOwned(hash, 4, during.signal);
    await requestStarted;
    during.abort();
    assert.ok(budget.snapshot().usedBytes > 0, "native request still owns its admission after cancellation");
    finish();
    await assert.rejects(pending);
    assert.equal(budget.snapshot().usedBytes, 0);
    internal.bulkLimits = null;
    assert.equal(await api.getPreviewContentOwned(hash, 4, signal), null);
    internal.bulkLimits = limits;
    internal.diffPageLimits = { maxBytes: 512 * 1024, maxRecords: 8192, maxPathBytes: 4096 };
    let returned = head();
    internal.getDiffPage = async (...args: unknown[]) => {
        assert.ok(budget.snapshot().usedBytes > 0, "head check must hold admitted transport memory");
        assert.deepEqual(args, ["fixture", root, null, null, undefined, signal, false]);
        return returned;
    };
    assert.equal(await api.previewHeadMatches("fixture", root, signal), true);
    assert.equal(budget.snapshot().usedBytes, 0);
    returned = { ...head(), toRoot: zero };
    assert.equal(await api.previewHeadMatches("fixture", root, signal), false);
    returned = { ...head(), nextCursor: new Uint8Array([1]) };
    assert.equal(await api.previewHeadMatches("fixture", root, signal), false);
    const held = await budget.reserve(4 * 1024 * 1024 - 1);
    await assert.rejects(api.previewHeadMatches("fixture", root, signal));
    held.release();
    assert.equal(budget.snapshot().usedBytes, 0);
    delete (globalThis as any).__obsetyncTestRequestUrl;
}

/** Exercise the real preflight boundary and stop before its normal apply. */
async function pullBoundary(): Promise<void> {
    configureHashTuning(hashTuningForRuntime("mobile"));
    const once = async (rows: FileDelta[][]): Promise<{ scheduled: number; pages: number }> => {
        let pages = 0, scheduled = 0, filtered = 0;
        const count = rows.reduce((sum, group) => sum + group.length, 0);
        const api = {
            supportsPagedDiff: async () => true,
            getRootAt: async () => new Uint8Array([1]),
            getPreviewContentOwned: async () => { throw new Error("must not run until lifecycle starts work"); },
            getDiffPage: async (_vault: string, _from: string, _to: string | null, cursor: Uint8Array | null) => {
                pages++;
                const index = cursor ? 1 : 0;
                return page(rows[index], index + 1 < rows.length ? new Uint8Array([1]) : null);
            },
        } as any;
        const base = { diffPageCheckpoint: null, setVerifiedBaseRequired: () => false, entryCount: () => 0,
            getEntry: () => null } as any;
        const wasm = { wasm_root_count_from_bytes: () => count, wasm_root_hash_from_bytes: () => root,
            wasm_root_version_from_bytes: () => 1, wasm_hash: () => hash } as any;
        const guard = { has: () => false, preview: { signal: new AbortController().signal,
            isCurrent: () => true, run: () => { scheduled++; }, onPreview: () => {} } };
        const perf = { phase: () => () => {}, setWorkload: () => { throw new Error("stopped after preflight"); },
            increment: () => {} } as any;
        await assert.rejects(pull(api, {} as any, base, "vault", null, wasm, null,
            undefined, undefined, guard, () => { filtered++; return false; }, perf), /stopped after preflight/);
        if (pages === 1 && rows.length > 1) assert.equal(filtered, 0, "scanned a known partial snapshot");
        return { scheduled, pages };
    };
    const capacity = transientMemorySnapshot().capacityBytes;
    const held = await reserveTransientWorkset(capacity, { wait: false });
    try {
        assert.deepEqual(await once([[note("one.md", 1)]]), { scheduled: 0, pages: 1 });
        assert.equal(transientMemorySnapshot().queuedRequests, 0);
    } finally { held.release(); }
    assert.deepEqual(await once([[note("one.md", 1)]]), { scheduled: 1, pages: 1 });
    assert.deepEqual(await once([[note("one.md", 1)], [note("two.md", 2)]]), { scheduled: 0, pages: 1 });
    const long = Array.from({ length: 2199 }, (_, i) => note(`p${i}.md`, i + 2));
    assert.deepEqual(await once([[note("one.md", 1)], long]), { scheduled: 1, pages: 3 });
    assert.deepEqual(await once([[note("one.md", 1), ...long.slice(0, 999)], long.slice(999)]),
        { scheduled: 0, pages: 1 });
    assert.equal(transientMemorySnapshot().usedBytes, 0);
}

(async () => { await scans(); await lifecycle(); await stopDuringRead(); await bulkTransport(); await pullBoundary();
    console.log("first-note-preview: scans, lifecycle, local changes and bounded bulk passed");
})().catch(error => { setTimeout(() => { throw error; }, 0); });
