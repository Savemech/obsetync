import { strict as assert } from "node:assert";
import type { App } from "obsidian";
import { exactArrayBuffer } from "./binary";
import {
    MOBILE_RESOURCE_RANGE_MAX_BYTES,
    MobileRangeReadError,
    type MobileRangeFetchResponse,
    type MobileRangeHost,
} from "./mobile-ranged-source";
import { ObsetyncDesktopIO, ObsetyncMobileIO, type PlatformIO } from "./platform";
import { transientMemorySnapshot } from "./transient-memory";
import type { PerfOperation, PerfPhase } from "./perf-trace";

let assertions = 0;
const check = (condition: unknown, message: string) => {
    assertions++;
    if (!condition) throw new Error(message);
};

function response(status: number, offset: number, bytes: Uint8Array, total: number,
    options: { range?: string; length?: string; type?: string; redirected?: boolean;
        encoding?: string; truncated?: boolean; oversizedBacking?: boolean;
        lazyRejectedBody?: boolean; onReader?: () => void; onCancel?: () => void } = {}): MobileRangeFetchResponse {
    const emitted = options.truncated ? bytes.subarray(0, Math.max(0, bytes.length - 1)) : bytes;
    const chunk = options.oversizedBacking
        ? new Uint8Array(new Uint8Array(bytes.length + 1).buffer, 0, bytes.length)
        : Uint8Array.from(emitted);
    const body = options.lazyRejectedBody ? {
        getReader() { options.onReader?.(); throw new Error("rejected body was read"); },
        async cancel() { options.onCancel?.(); },
    } as unknown as ReadableStream<Uint8Array> : new ReadableStream<Uint8Array>({
        start(controller) { if (chunk.length) controller.enqueue(chunk); controller.close(); },
    });
    return {
        status,
        type: options.type ?? "basic",
        redirected: options.redirected ?? false,
        headers: { get(name) {
            if (name === "content-range") return options.range ??
                `bytes ${offset}-${offset + bytes.length - 1}/${total}`;
            if (name === "content-length") return options.length ?? String(bytes.length);
            if (name === "content-encoding") return options.encoding ?? null;
            return null;
        } },
        body,
    };
}

function fixture() {
    const source = Uint8Array.from([10, 11, 12, 13, 14, 15, 16, 17]);
    let stat = { type: "file" as const, size: source.length, mtime: 7 };
    let resourceUrl = "app://local/vault/large.bin";
    let fetches = 0;
    let mode: "valid" | "200" | "opaque" | "redirect" | "bad-range" |
        "bad-length" | "encoded" | "truncated" | "oversized-backing" | "failed" |
        "wait-abort" = "valid";
    let bodyReaders = 0, bodyCancels = 0;
    let driftOnFetch = false;
    const requests: RequestInit[] = [];
    const host: MobileRangeHost = {
        available: () => true,
        async fetch(_url, init) {
            fetches++;
            requests.push(init);
            if (mode === "failed") throw new Error("private host path");
            if (mode === "wait-abort") {
                return await new Promise<never>((_resolve, reject) => {
                    init.signal?.addEventListener("abort", () => reject(new Error("private abort")), { once: true });
                });
            }
            const header = (init.headers as Record<string, string>).Range;
            const match = /^bytes=(\d+)-(\d+)$/.exec(header);
            assert(match);
            const offset = Number(match[1]), end = Number(match[2]);
            const bytes = source.slice(offset, end + 1);
            if (driftOnFetch) { driftOnFetch = false; stat = { ...stat, mtime: stat.mtime + 1 }; }
            return response(mode === "200" ? 200 : 206, offset, bytes, source.length, {
                type: mode === "opaque" ? "opaque" : undefined,
                redirected: mode === "redirect",
                range: mode === "bad-range" ? `bytes 0-0/${source.length + 1}` : undefined,
                length: mode === "bad-length" ? String(bytes.length + 1) : undefined,
                encoding: mode === "encoded" ? "gzip" : undefined,
                truncated: mode === "truncated",
                oversizedBacking: mode === "oversized-backing",
                lazyRejectedBody: ["200", "opaque", "redirect", "bad-range", "bad-length", "encoded"].includes(mode),
                onReader: () => { bodyReaders++; },
                onCancel: () => { bodyCancels++; },
            });
        },
    };
    const adapter = {
        stat: async () => stat,
        getResourcePath: () => resourceUrl,
    };
    const app = { vault: { adapter } } as unknown as App;
    const io = new ObsetyncMobileIO(app, host);
    return {
        io, host, source, requests,
        fetches: () => fetches,
        bodyReaders: () => bodyReaders,
        bodyCancels: () => bodyCancels,
        setMode: (value: typeof mode) => { mode = value; },
        drift: () => { stat = { ...stat, mtime: stat.mtime + 1 }; },
        driftOnNextFetch: () => { driftOnFetch = true; },
        remap: () => { resourceUrl += "?replacement"; },
    };
}

async function qualifiedReaderIsStrictAndOwned(): Promise<void> {
    const f = fixture();
    const baseline = transientMemorySnapshot().usedBytes;
    check(f.io.mobileRangeCapability().state === "unprobed", "mobile range gate guessed support");
    const reader = await f.io.openMobileRangeReader("large.bin", { size: f.source.length, mtime: 7 });
    check(reader !== null && f.fetches() === 1, "mobile reader was not qualified by one real range probe");
    check(f.io.mobileRangeCapability().state === "qualified", "successful probe was not diagnosed");
    const range = await reader!.read(2, 4);
    check(range.bytes.join(",") === "12,13,14,15", "qualified reader changed range bytes");
    check(transientMemorySnapshot().usedBytes > baseline, "returned range outlived its admission");
    range.release();
    range.release();
    check(transientMemorySnapshot().usedBytes === baseline, "range admission did not return to baseline");
    const request = f.requests[1];
    check(request.redirect === "error" && request.cache === "no-store" &&
        (request.headers as Record<string, string>).Range === "bytes=2-5",
    "resource request permitted redirect/cache drift or sent the wrong range");
    reader!.close();
    const closed = await reader!.read(0, 1).then(() => null, error => error);
    check(closed instanceof MobileRangeReadError && closed.code === "CLOSED", "closed reader performed IO");
}

async function invalidHostResponsesFailClosed(): Promise<void> {
    for (const mode of ["200", "opaque", "redirect", "bad-range", "bad-length", "encoded",
        "truncated", "oversized-backing", "failed"] as const) {
        const f = fixture();
        f.setMode(mode);
        const baseline = transientMemorySnapshot().usedBytes;
        const reader = await f.io.openMobileRangeReader("large.bin", { size: f.source.length, mtime: 7 });
        check(reader === null, `${mode} response became a ranged source`);
        const diagnosis = f.io.mobileRangeCapability();
        check(diagnosis.state === "rejected" && diagnosis.reason ===
            (mode === "failed" ? "UNAVAILABLE" : "PROTOCOL"), `${mode} lost fixed capability diagnosis`);
        check(transientMemorySnapshot().usedBytes === baseline, `${mode} leaked range admission`);
        if (!["truncated", "oversized-backing", "failed"].includes(mode)) {
            check(f.bodyReaders() === 0 && f.bodyCancels() === 1,
                `${mode} response body was read before header rejection`);
        }
        const before = f.fetches();
        check(await f.io.openMobileRangeReader("large.bin", { size: f.source.length, mtime: 7 }) === null &&
            f.fetches() === before, `${mode} rejection repeatedly probed the same runtime`);
    }
}

async function capabilityAndSourceDriftStayDistinct(): Promise<void> {
    const capability = fixture();
    const baseline = transientMemorySnapshot().usedBytes;
    const reader = await capability.io.openMobileRangeReader("large.bin", { size: 8, mtime: 7 });
    assert(reader);
    capability.setMode("200");
    const protocol = await reader.read(0, 2).then(() => null, error => error);
    check(protocol instanceof MobileRangeReadError && protocol.code === "PROTOCOL",
        "post-probe 200 response escaped capability-drift fence");
    check(capability.io.mobileRangeCapability().state === "rejected",
        "capability drift did not latch safe pending mode");
    check(capability.fetches() === 2, "capability drift retried or consumed a whole-file fallback");
    check(transientMemorySnapshot().usedBytes === baseline, "capability drift leaked range admission");

    for (const mutate of ["stat", "url"] as const) {
        const source = fixture();
        const current = await source.io.openMobileRangeReader("large.bin", { size: 8, mtime: 7 });
        assert(current);
        mutate === "stat" ? source.drift() : source.remap();
        const before = source.fetches();
        const drift = await current.read(0, 1).then(() => null, error => error);
        check(drift instanceof MobileRangeReadError && drift.code === "SOURCE_CHANGED",
            `${mutate} drift was mistaken for range capability loss`);
        check(source.fetches() === before && source.io.mobileRangeCapability().state === "qualified",
            `${mutate} drift fetched bytes or poisoned the host capability`);
    }

    const postRead = fixture();
    const postReadReader = await postRead.io.openMobileRangeReader("large.bin", { size: 8, mtime: 7 });
    assert(postReadReader);
    postRead.driftOnNextFetch();
    const postReadBaseline = transientMemorySnapshot().usedBytes;
    const drift = await postReadReader.read(0, 2).then(() => null, error => error);
    check(drift instanceof MobileRangeReadError && drift.code === "SOURCE_CHANGED" &&
        transientMemorySnapshot().usedBytes === postReadBaseline,
    "post-read source drift returned bytes or leaked their admission");
}

async function slowProbeCannotUndoHostRejection(): Promise<void> {
    const f = fixture();
    const fetch = f.host.fetch.bind(f.host);
    let release!: () => void, entered!: () => void;
    const held = new Promise<void>(resolve => { release = resolve; });
    const waiting = new Promise<void>(resolve => { entered = resolve; });
    f.host.fetch = async (url, init) => {
        const answer = await fetch(url, init);
        if (f.fetches() === 1) { entered(); await held; }
        return answer;
    };
    const expected = { size: 8, mtime: 7 };
    const slow = f.io.openMobileRangeReader("large.bin", expected);
    try {
        await waiting;
        f.setMode("200");
        assert.equal(await f.io.openMobileRangeReader("large.bin", expected), null);
    } finally { release(); }
    assert.equal(await slow, null);
    assert.equal(f.io.mobileRangeCapability().reason, "PROTOCOL");
    assert.equal(await f.io.openMobileRangeReader("large.bin", expected), null);
    assert.equal(f.fetches(), 2);
}

async function finalStatCannotPublishStaleBytes(): Promise<void> {
    for (const change of ["url", "close", "abort"] as const) {
        const f = fixture();
        const reader = await f.io.openMobileRangeReader("large.bin", { size: 8, mtime: 7 });
        assert(reader);
        const controller = new AbortController();
        const stat = f.io.stat.bind(f.io);
        let calls = 0;
        f.io.stat = async path => {
            const metadata = await stat(path);
            if (++calls === 2) {
                if (change === "url") f.remap();
                else if (change === "close") reader.close();
                else controller.abort();
            }
            return metadata;
        };
        const before = transientMemorySnapshot().usedBytes;
        await assert.rejects(reader.read(0, 2, controller.signal), error => change === "abort"
            ? error === controller.signal.reason
            : error instanceof MobileRangeReadError && error.code === (change === "url" ? "SOURCE_CHANGED" : "CLOSED"));
        assert.equal(transientMemorySnapshot().usedBytes, before);
        reader.close();
    }
}

async function boundsAbortAndDesktopIsolation(): Promise<void> {
    const invalid = fixture();
    await assert.rejects(invalid.io.openMobileRangeReader("large.bin", { size: Number.NaN, mtime: 7 }), RangeError);
    check(invalid.fetches() === 0 && invalid.io.mobileRangeCapability().state === "unprobed",
        "invalid caller metadata poisoned the runtime capability");
    const f = fixture();
    const reader = await f.io.openMobileRangeReader("large.bin", { size: 8, mtime: 7 });
    assert(reader);
    for (const [offset, size] of [[-1, 1], [0, 0], [7, 2], [0, MOBILE_RESOURCE_RANGE_MAX_BYTES + 1]]) {
        await assert.rejects(reader.read(offset, size), RangeError);
    }
    check(f.fetches() === 1, "invalid range reached resource fetch");
    const controller = new AbortController(); controller.abort();
    const aborted = await reader.read(0, 1, controller.signal).then(() => null, error => error);
    check((aborted as Error)?.name === "AbortError" && f.fetches() === 1,
        "pre-aborted range reached resource fetch");

    const pending = fixture();
    const pendingReader = await pending.io.openMobileRangeReader("large.bin", { size: 8, mtime: 7 });
    assert(pendingReader);
    pending.setMode("wait-abort");
    const pendingBaseline = transientMemorySnapshot().usedBytes;
    const inFlightController = new AbortController();
    const inFlight = pendingReader.read(0, 1, inFlightController.signal).then(() => null, error => error);
    for (let turn = 0; turn < 20 && pending.fetches() < 2; turn++) await Promise.resolve();
    check(pending.fetches() === 2, "abort fixture did not enter the native request");
    inFlightController.abort();
    const inFlightError = await inFlight;
    check((inFlightError as Error)?.name === "AbortError" &&
        transientMemorySnapshot().usedBytes === pendingBaseline,
    "in-flight abort returned early or leaked its admitted native request");

    const app = { vault: { adapter: {} } } as unknown as App;
    const unavailable = new ObsetyncMobileIO(app);
    check(await unavailable.openMobileRangeReader("large.bin", { size: 8, mtime: 7 }) === null &&
        unavailable.mobileRangeCapability().reason === "UNAVAILABLE",
    "missing public resource API did not fail closed");
    check(await unavailable.readFileIdentityVerified("large.bin", { size: 8, mtime: 7 }) === null,
        "mobile IO inherited the desktop file-descriptor accelerator");
    const desktop: PlatformIO = new ObsetyncDesktopIO(app);
    check(desktop.openMobileRangeReader === undefined && desktop.mobileRangeCapability === undefined,
        "desktop IO exposed the mobile resource accelerator");

    let resolutions = 0;
    const escaped = new ObsetyncDesktopIO({ vault: { adapter: {
        getFullPath(path: string) { resolutions++; return path ? "/outside/note.md" : "/vault"; },
    } } } as unknown as App);
    await assert.rejects(escaped.readFileIdentityVerified("note.md", { size: 1, mtime: 1 }), /escaped the vault root/);
    check(resolutions === 2, "desktop containment check opened or repeatedly resolved an escaped source");
    await assert.rejects(escaped.readFileIdentityVerified("../outside.md", { size: 1, mtime: 1 }), RangeError);
    check(resolutions === 2, "unsafe relative source reached the desktop adapter");
}

async function writesAvoidExistingFolderMutations(): Promise<void> {
    for (const Implementation of [ObsetyncDesktopIO, ObsetyncMobileIO]) {
        let folder = true, creates = 0, writes = 0, failed = false;
        const phases: string[] = [];
        const perf = { phase(name: PerfPhase) {
            phases.push(`begin:${name}`); return () => { phases.push(`end:${name}`); };
        } } as PerfOperation;
        const write = async (_path: string, bytes: ArrayBuffer) => {
            check(folder, "native write entered before parent creation completed");
            check(new Uint8Array(bytes).join(",") === "1,2", "native write received extra backing bytes");
            if (failed) throw new Error("disk failure");
            writes++;
        };
        const adapter = {
            stat: async () => folder ? { type: "folder" } : null,
            mkdir: async () => { creates++; folder = true; },
            writeBinary: write,
        };
        const io = new Implementation({ vault: { adapter, createBinary: write } } as unknown as App);
        const bytes = new Uint8Array([9, 1, 2, 8]).subarray(1, 3);
        await io.createFileExclusive("notes/one.md", bytes, perf);
        await io.createFileExclusive("notes/two.md", bytes, perf);
        check(creates === 0 && writes === 2, "existing folder was mutated on every file save");
        assert.deepEqual(phases, Array(2).fill(["begin:mkdir", "end:mkdir", "begin:write", "end:write"]).flat());
        // A later deletion cannot be hidden by a remembered successful mkdir.
        folder = false;
        await io.createFileExclusive("notes/three.md", bytes, perf);
        check(creates === 1 && writes === 3, "deleted parent was not recreated on the next write");
        await io.writeFile("transfers/one.part", bytes);
        check(creates === 1 && writes === 4, "private staging mutated an existing folder");
        failed = true;
        await assert.rejects(io.writeFile("transfers/one.part", bytes), /disk failure/);
        await assert.rejects(io.createFileExclusive("notes/four.md", bytes, perf), /disk failure/);
        check(phases.at(-1) === "end:write", "failed native write left its phase open");
        phases.length = 0;
        adapter.stat = async () => { throw new Error("stat failure"); };
        await assert.rejects(io.writeFile("transfers/one.part", bytes), /stat failure/);
        await assert.rejects(io.createFileExclusive("notes/five.md", bytes, perf), /stat failure/);
        assert.deepEqual(phases, ["begin:mkdir", "end:mkdir"]);
    }
}

async function mobileSharesOnlyPendingDirectoryWork(): Promise<void> {
    let release!: () => void;
    let gate = new Promise<void>(resolve => { release = resolve; });
    let folder = true, stats = 0, creates = 0, writes = 0, statError = false, missingOnWrite = false;
    const adapter = {
        stat: async () => {
            stats++; await gate;
            if (statError) throw new Error("stat failure");
            return folder ? { type: "folder" } : null;
        },
        mkdir: async () => { creates++; folder = true; },
        writeBinary: async () => {
            if (missingOnWrite) throw Object.assign(new Error("missing parent"), { code: "ENOENT" });
            writes++;
        },
    };
    const io = new ObsetyncMobileIO({ vault: { adapter } } as unknown as App);
    const wave = Array.from({ length: 8 }, (_, i) => io.writeFile(`notes/${i}.md`, Uint8Array.of(i)));
    check(stats === 1 && writes === 0, "parallel writes did not share the pending parent check");
    release(); await Promise.all(wave);
    check(stats === 1 && writes === 8 && creates === 0, "shared parent check changed the writes");
    await io.writeFile("notes/later.md", Uint8Array.of(1));
    check(stats === 2, "completed directory check was cached");
    folder = false;
    await io.writeFile("notes/recreated.md", Uint8Array.of(1));
    check(stats === 3 && creates === 1, "removed directory was not checked and recreated");

    gate = new Promise<void>(resolve => { release = resolve; }); statError = true;
    const failed = [io.writeFile("notes/a.md", Uint8Array.of(1)), io.writeFile("notes/b.md", Uint8Array.of(2))];
    check(stats === 4, "failed in-flight parent check was not shared");
    release();
    const outcomes = await Promise.allSettled(failed);
    check(outcomes.every(row => row.status === "rejected") && writes === 10,
        "failed directory check allowed a write");
    statError = false;
    await io.writeFile("notes/retry.md", Uint8Array.of(1));
    check(stats === 5 && writes === 11, "failed check remained cached on retry");
    missingOnWrite = true;
    await assert.rejects(io.writeFile("notes/disappeared.md", Uint8Array.of(1)), /missing parent/);
    missingOnWrite = false; folder = false;
    await io.writeFile("notes/after-disappearance.md", Uint8Array.of(1));
    check(creates === 2 && writes === 12, "missing parent was hidden or not retried safely");

    let distinctStats = 0, releaseDistinct!: () => void;
    const distinctGate = new Promise<void>(resolve => { releaseDistinct = resolve; });
    const distinctAdapter = { stat: async () => { distinctStats++; await distinctGate; return { type: "folder" }; } };
    const a = new ObsetyncMobileIO({ vault: { adapter: distinctAdapter } } as unknown as App);
    const b = new ObsetyncMobileIO({ vault: { adapter: distinctAdapter } } as unknown as App);
    const different = [a.mkdir("A"), a.mkdir("a"), b.mkdir("A")];
    check(distinctStats === 3, "different paths or adapter owners shared a directory check");
    releaseDistinct(); await Promise.all(different);

    let makeDir!: () => void, concurrentCreates = 0, concurrentWrites = 0;
    const creationGate = new Promise<void>(resolve => { makeDir = resolve; });
    const creationAdapter = { stat: async () => null,
        mkdir: async () => { concurrentCreates++; await creationGate; },
        writeBinary: async () => { concurrentWrites++; } };
    const creator = new ObsetyncMobileIO({ vault: { adapter: creationAdapter } } as unknown as App);
    const creation = [creator.writeFile("new/a.md", Uint8Array.of(1)), creator.writeFile("new/b.md", Uint8Array.of(2))];
    await Promise.resolve(); await Promise.resolve();
    check(concurrentCreates === 1 && concurrentWrites === 0, "parallel creation did not await one pending mkdir");
    makeDir(); await Promise.all(creation);
    check(concurrentCreates === 1 && concurrentWrites === 2, "parallel creation released a write too early");

    const bad = new ObsetyncMobileIO({ vault: { adapter: {
        stat: async () => ({ type: "file" }), mkdir: async () => { throw new Error("not a folder"); },
    } } } as unknown as App);
    await assert.rejects(bad.mkdir("notes"), /not a folder/);
}

async function createGuardRunsAfterParentPreparation(): Promise<void> {
    for (const Implementation of [ObsetyncDesktopIO, ObsetyncMobileIO]) {
        let version = "old", writes = 0, guards = 0;
        const io = new Implementation({ vault: { adapter: {
            stat: async () => { version = "edited"; return { type: "folder" }; },
        }, createBinary: async () => { writes++; } } } as unknown as App);
        await assert.rejects(io.createFileExclusive("notes/a.md", Uint8Array.of(1), undefined, async () => {
            guards++; if (version !== "old") throw new Error("local edit");
        }), /local edit/);
        check(guards === 1 && writes === 0, "guard did not stop the write after parent preparation");
        await io.createFileExclusive("notes/a.md", Uint8Array.of(1), undefined, async () => { guards++; });
        check(guards === 2 && writes === 1, "successful final guard did not permit exactly one write");
    }
}

async function exclusiveCreateAndTrashStayOnTheirHostApis(): Promise<void> {
    for (const Implementation of [ObsetyncDesktopIO, ObsetyncMobileIO]) {
        const files = new Map<string, number[]>(), actions: string[] = [];
        const adapter = {
            stat: async () => ({ type: "folder" }),
            trashLocal: async (path: string) => { actions.push(`trash:${path}`); throw new Error("trash unavailable"); },
            remove: async () => { throw new Error("unexpected permanent remove"); },
            writeBinary: async () => { throw new Error("unexpected replacing write"); },
        };
        const vault = { adapter, async createBinary(path: string, value: ArrayBuffer) {
            actions.push(`create:${path}`);
            if (files.has(path)) throw new Error("already exists");
            files.set(path, [...new Uint8Array(value)]);
            return {};
        } };
        const io = new Implementation({ vault } as unknown as App);
        let guards = 0;
        await assert.rejects(io.createFileExclusive("notes/a.md", Uint8Array.of(9), undefined, async () => {
            guards++; throw new Error("changed before create");
        }), /changed before create/);
        check(guards === 1 && actions.length === 0, "exclusive create ignored its last guard");
        const bytes = Uint8Array.of(9, 1, 2, 8).subarray(1, 3);
        await io.createFileExclusive("notes/a.md", bytes);
        await assert.rejects(io.createFileExclusive("notes/a.md", Uint8Array.of(7)), /already exists/);
        assert.deepEqual(files.get("notes/a.md"), [1, 2]);
        await assert.rejects(io.createFileExclusive("notes/race.md", Uint8Array.of(7), undefined, async () => {
            files.set("notes/race.md", [4]);
        }), /already exists/);
        assert.deepEqual(files.get("notes/race.md"), [4]);
        await assert.rejects(io.trashLocal("notes/a.md"), /trash unavailable/);
        assert.deepEqual(actions, ["create:notes/a.md", "create:notes/a.md", "create:notes/race.md", "trash:notes/a.md"]);
        const hidden = ".obsidian/dir/config.json";
        const privateIO = new Implementation({ vault: { adapter: {
            ...adapter,
            exists: async (path: string) => files.has(path),
            writeBinary: async (path: string, value: ArrayBuffer) => {
                assert.match(path, /^\.obsidian\/plugins\/obsetync\/\.create-.*\.tmp$/);
                files.set(path, [...new Uint8Array(value)]);
            },
            copy: async (from: string, to: string) => {
                if (files.has(to)) throw new Error("already exists");
                files.set(to, [...files.get(from)!]);
            },
            remove: async (path: string) => {
                assert(path.startsWith(".obsidian/plugins/obsetync/.create-"));
                files.delete(path);
            },
        } } } as unknown as App);
        await assert.rejects(privateIO.createFileExclusive(hidden, bytes, undefined, async () => {
            files.set(hidden, [9]);
        }), /already exists/);
        assert.deepEqual(files.get(hidden), [9]);
        files.delete(hidden);
        await privateIO.createFileExclusive(hidden, bytes);
        assert.deepEqual(files.get(hidden), [1, 2]);
        assert.equal([...files.keys()].filter(p => p.endsWith(".tmp")).length, 0);
        const missing = new Implementation({ vault: { adapter } } as unknown as App);
        await assert.rejects(missing.createFileExclusive("notes/missing.md", Uint8Array.of(1)), /unavailable/);
    }
}

async function textProcessingUsesOnlyAtomicHostMethod(): Promise<void> {
    for (const Implementation of [ObsetyncDesktopIO, ObsetyncMobileIO]) {
        let content = "before", calls = 0;
        const adapter = { async process(_path: string, update: (value: string) => string) {
            calls++; const next = update(content); content = next; return next;
        } };
        const io = new Implementation({ vault: { adapter } } as unknown as App);
        await assert.rejects(io.processText("note.md", current => {
            assert.equal(current, "before"); throw new Error("local edit");
        }), /local edit/);
        check(content === "before" && calls === 1, "rejected text update changed content");
        await io.processText("note.md", current => current + " after");
        check(content === "before after" && calls === 2, "atomic text method was not used");
        const missing = new Implementation({ vault: { adapter: {} } } as unknown as App);
        await assert.rejects(missing.processText("note.md", current => current), /unavailable/);
    }
}

async function failedPromotionKeepsStageAndRecoverableOriginal(): Promise<void> {
    for (const Implementation of [ObsetyncDesktopIO, ObsetyncMobileIO]) {
        const files = new Map([["target", "original"], ["stage", "replacement"], ["stage.previous", "legacy"]]);
        let failPromotion = true;
        const adapter = {
            async trashLocal(path: string) {
                files.set("trash", files.get(path)!);
                files.delete(path);
            },
            async copy(from: string, to: string) {
                if (failPromotion) throw new Error("promotion failed");
                if (files.has(to)) throw new Error("target exists");
                files.set(to, files.get(from)!);
            },
        };
        const io = new Implementation({ vault: { adapter } } as unknown as App);
        await io.trashLocal("target");
        await assert.rejects(io.copyFileExclusive("stage", "target"), /promotion failed/);
        assert(!files.has("target"));
        assert.equal(files.get("trash"), "original");
        failPromotion = false;
        await io.copyFileExclusive("stage", "target");
        assert.deepEqual([...files], [["stage", "replacement"], ["stage.previous", "legacy"],
            ["trash", "original"], ["target", "replacement"]]);
    }
}

async function run(): Promise<void> {
    const backing = new Uint8Array([9, 1, 2, 3, 8]);
    const exact = new Uint8Array(exactArrayBuffer(backing.subarray(1, 4)));
    check(exact.length === 3, "binary writer leaked bytes outside a Uint8Array view");
    check(exact.join(",") === "1,2,3", "binary writer changed the selected bytes");
    assert.equal(exactArrayBuffer(backing), backing.buffer);
    const shared = new Uint8Array(new SharedArrayBuffer(4));
    shared.set([9, 1, 2, 8]);
    for (const view of [shared, shared.subarray(1, 3)]) {
        const copy = exactArrayBuffer(view);
        assert.ok(copy instanceof ArrayBuffer);
        assert.deepEqual([...new Uint8Array(copy)], [...view]);
        new Uint8Array(copy).fill(0);
        assert.deepEqual([...shared], [9, 1, 2, 8]);
    }
    await qualifiedReaderIsStrictAndOwned();
    await invalidHostResponsesFailClosed();
    await capabilityAndSourceDriftStayDistinct();
    await slowProbeCannotUndoHostRejection();
    await finalStatCannotPublishStaleBytes();
    await boundsAbortAndDesktopIsolation();
    await writesAvoidExistingFolderMutations();
    await mobileSharesOnlyPendingDirectoryWork();
    await createGuardRunsAfterParentPreparation();
    await exclusiveCreateAndTrashStayOnTheirHostApis();
    await textProcessingUsesOnlyAtomicHostMethod();
    await failedPromotionKeepsStageAndRecoverableOriginal();
    console.log(`platform.test: ${assertions} assertions passed`);
}

void run().catch(error => { console.error(error); process.exitCode = 1; });
