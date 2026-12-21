import { TFile, TAbstractFile } from "obsidian";
import { CandidateOpenRootAdmissionDeniedError } from "./candidate-open-root-admission";
import { RootTreeOutputAdmissionDeniedError } from "./root-tree-repair";
import { CandidateMutationOutputAdmissionDeniedError } from "./candidate-mutation-output-admission";
import { ObsetyncSyncEngine } from "./sync";
import { DirtyPathSet } from "./dirty-set";
import { ObsetyncSyncBase } from "./sync-base";
import { DeferredChangeTracker } from "./deferred-changes";
import { LocalEventGuards } from "./local-event-guards";
import { ObsetyncJournal, JOURNAL_STORE_PATH } from "./journal";
import { MemorySegmentedIO } from "./segmented-store-test-io";
import { PullEchoTracker } from "./pull-echo";
import { pull } from "./pull";
import { configureHashTuning, getHashTuning } from "./hash-runtime";
import { configureTransientMemory, reserveTransientScope, transientMemorySnapshot } from "./transient-memory";
import { yieldWork } from "./work-scheduler";
import { estimateHashSourceWorkset } from "./hash-source-budget";

let assertions = 0;
const check = (condition: unknown, message: string): void => {
    assertions++;
    if (!condition) throw new Error(message);
};
function deferred<T = void>() {
    let resolve!: (value: T) => void;
    const promise = new Promise<T>(done => { resolve = done; });
    return { promise, resolve };
}
const fileAt = (path: string) => Object.assign(new TFile(), { path, stat: { size: 1, mtime: 1 } });

function fixture() {
    const callbacks = new Map<string, (...args: any[]) => Promise<void>>();
    const rows: any[] = [];
    const acknowledgements: any[][] = [];
    const engine = Object.create(ObsetyncSyncEngine.prototype) as any;
    let nextId = 1;
    let durable = new Map<string, number>();
    Object.assign(engine, {
        syncBase: { verifiedBaseRequired: false },
        api: { waitingForMobilePoll: false },
        app: { vault: { on: (name: string, callback: any) => { callbacks.set(name, callback); return {}; } } },
        journal: {
            append: async (entry: any) => {
                const id = nextId++;
                rows.push({ ...entry, id });
                durable = new Map(durable).set(entry.path, id);
                if (entry.oldPath) durable.set(entry.oldPath, id);
                return id;
            },
            unsynced: () => { throw new Error("local guard must not materialize the journal array"); },
            unsyncedCount: () => rows.length,
            iterateUnsynced: () => { throw new Error("local guard must not iterate the journal"); },
            capturePendingPaths: () => {
                const captured = durable;
                return { has: (path: string) => captured.has(path) };
            },
            acknowledge: async (watermarks: any[]) => {
                acknowledgements.push(watermarks.map(value => ({ ...value })));
                const next = new Map(durable);
                for (const { path, throughId } of watermarks) {
                    const id = next.get(path);
                    if (id !== undefined && id <= throughId) next.delete(path);
                }
                durable = next;
            },
        },
        eventRefs: [], autoSync: false, pendingChanges: new DirtyPathSet(),
        deferredChanges: new DeferredChangeTracker(), localEventsInFlight: new LocalEventGuards(),
        hashWorkerAbort: new AbortController(),
        pullEchoes: { expectsUpsert: () => false, expectsRename: () => false,
            consumeUpsert: () => false, consumeDelete: () => false },
        isExcluded: () => false,
    });
    engine.attachVaultListeners();
    return { engine, callbacks, rows, acknowledgements };
}

async function settingsStayLocal(): Promise<void> {
    const { engine, callbacks, rows } = fixture();
    delete engine.isExcluded;
    engine.ignore = { test: () => false };
    engine.app.vault.configDir = ".Réglages";
    const own = [".obsidian/plugins/obsetync", ".Obsidian/PLUGINS/OBSETYNC/data.json",
        ".obsidian/plugins/obsetync/root-intent.store-v1/a", ".Réglages/plugins/obsetync/data.json",
        ".RE\u0301GLAGES/plugins/obsetync/data.json", ".obsetync-crash.log", ".OBSETYNC-CRASH.LOG"];
    for (const include of [false, true]) {
        engine.syncObsidianConfig = include;
        for (const path of own) {
            check(engine.isExcluded(path), "plugin state entered sync scope");
            await callbacks.get("create")!(fileAt(path));
        }
        check(engine.isExcluded(".OBSIDIAN/config.json") === !include, "case variant bypassed config policy");
        check(engine.isExcluded(".obsidian/plugins/obsetync-other/note.md") === !include, "unrelated plugin was hidden");
        check(!engine.isExcluded(".Réglages-backup.md") && !engine.isExcluded("notes/.Réglages.md"), "ordinary note was hidden");
    }
    check(!rows.length, "local config event entered the journal");
}

async function trashEventsStayLocal(): Promise<void> {
    const { engine, callbacks, rows } = fixture();
    delete engine.isExcluded;
    engine.ignore = { test: () => false };
    engine.pullEchoes = new PullEchoTracker();
    for (const path of [".trash", ".trash/original.md", ".TRASH/other.txt"]) {
        check(engine.isExcluded(path), "local trash entered sync scope");
    }
    check(!engine.isExcluded(".trashcan.md") && !engine.isExcluded("project/.trash.md"),
        "trash rule swallowed ordinary notes");
    engine.pullEchoes.register([{ path: "remote.md", action: "delete" }]);
    await callbacks.get("rename")!(fileAt(".trash/remote.md"), "remote.md");
    await callbacks.get("create")!(fileAt(".trash/kept.md"));
    check(!rows.length && !engine.pullEchoes.size, "remote trash echo produced a local change");
    await callbacks.get("rename")!(fileAt(".trash/local.md"), "local.md");
    check(rows.length === 1 && rows[0].action === "deleted" && rows[0].path === "local.md",
        "manual trash action lost its source deletion");
    engine.autoPushCoalescer.close();
}

function guardRefcountsAndOverflowAreBounded(): void {
    const guards = new LocalEventGuards(1);
    const older = guards.acquire("note");
    guards.acquire("note").release();
    check(!older.isCurrent() && guards.has("note"), "newer completion restored an older callback's echo claim");
    older.release();
    const first = guards.acquire("same");
    const second = guards.acquire("same");
    check(!first.isCurrent() && second.isCurrent(), "overlap did not supersede earlier echo/hash token");
    first.release(); first.release();
    check(guards.has("same") && guards.size === 1, "earlier callback release removed overlapping protection");
    const overflow = guards.acquire("other");
    check(guards.size === 2 && guards.has("untracked") && !second.isCurrent(), "overflow did not fail closed within bounded metadata");
    second.release();
    check(guards.has("same"), "active overflow lost global overwrite protection");
    overflow.release(); overflow.release();
    check(guards.size === 0 && !guards.has("same"), "completed overlap/overflow leaked a guard");
}

async function toggleControlsAlreadyQueuedLocalEvents(): Promise<void> {
    const f = fixture();
    let pushes = 0;
    f.engine.pushPending = async () => { pushes++; };
    f.engine.setAutoSync(true);
    await f.callbacks.get("modify")!(fileAt("pending.md"));
    f.engine.setAutoSync(false);
    const drain = async () => {
        while (f.engine.autoPushCoalescer.snapshot().pending || f.engine.autoPushCoalescer.snapshot().running) {
            await new Promise(resolve => setTimeout(resolve, 10));
        }
    };
    await drain();
    check(pushes === 0 && f.engine.pendingChanges.has("pending.md"), "disabling auto-sync lost or sent a pending edit");
    f.engine.setAutoSync(true);
    await drain();
    check(pushes === 1, "enabling auto-sync left an existing edit waiting for another event");
    f.engine.syncInterval = 30_000;
    f.engine.onStatusUpdate = () => {};
    for (const error of [
        new CandidateMutationOutputAdmissionDeniedError(13_333_405, 11_463_466, 0),
        new CandidateOpenRootAdmissionDeniedError(128, 1024, 960),
        new RootTreeOutputAdmissionDeniedError(128, 1024, 960, 1),
    ]) {
        f.engine.eventPushBackoffUntil = 0;
        f.engine.recordSyncFailure("push", error);
        const path = `${error.name}.md`;
        await f.callbacks.get("create")!(fileAt(path));
        await drain();
        check(pushes === 1 && f.engine.pendingChanges.has(path),
            `${error.name}: vault event retried immediately or lost the edit`);
    }
    f.engine.eventPushBackoffUntil = performance.now() - 1;
    await f.callbacks.get("create")!(fileAt("after-pressure.md"));
    await drain();
    check(pushes === 2, "vault event could not retry after admission backoff expired");
    f.engine.api.waitingForMobilePoll = true;
    f.engine.syncTimer = 1;
    await f.callbacks.get("modify")!(fileAt("offline.md"));
    await drain();
    check(pushes === 2 && f.engine.pendingChanges.has("offline.md"), "offline callback bypassed the poll or lost an edit");
    f.engine.syncInterval = 30_001;
    await f.callbacks.get("modify")!(fileAt("slow-poll.md"));
    await drain();
    check(pushes === 3, "a long custom interval held a user edit");
    f.engine.syncTimer = null;
    f.engine.syncInterval = 30_000;
    f.engine.scheduleAutomaticPush();
    await drain();
    check(pushes === 4, "automatic retry depended on a stopped timer");
    f.engine.autoPushCoalescer.close();
}

async function overlapKeepsGuardUntilBothCallbacksSettle(): Promise<void> {
    const f = fixture();
    const firstAppend = deferred<number>();
    const secondAppend = deferred<number>();
    let appends = 0;
    f.engine.journal.append = () => ++appends === 1 ? firstAppend.promise : secondAppend.promise;
    const file = fileAt("note.md");
    const first = f.callbacks.get("modify")!(file);
    const second = f.callbacks.get("modify")!(file);
    firstAppend.resolve(1);
    await first;
    check(f.engine.localEventsInFlight.has("note.md"), "actual earlier callback removed second event guard");
    f.engine.pendingChanges.take();
    check(f.engine.unsyncedLocalPaths().has("note.md"), "pull lost live protection after detaching older pending hint");
    secondAppend.resolve(2);
    await second;
    check(f.engine.localEventsInFlight.size === 0, "actual overlapping callbacks leaked refcount");
    check(f.engine.pendingChanges.take()[0].journalId === 2, "newer callback lost its durable generation");
}

async function durablePullGuardKeepsOldCutAndNewLiveChanges(): Promise<void> {
    const f = fixture();
    await f.callbacks.get("modify")!(fileAt("durable.md"));
    f.engine.pendingChanges.take();
    const paths = f.engine.unsyncedLocalPaths();
    check(paths.has("durable.md") && !paths.has("unrelated.md"),
        "pull guard did not use the captured non-iterating journal index");
    await f.engine.journal.acknowledge([{ path: "durable.md", throughId: 1 }]);
    check(paths.has("durable.md") && !f.engine.unsyncedLocalPaths().has("durable.md"),
        "later ACK mutated an already-captured pull guard");

    const appended = deferred<number>();
    f.engine.journal.append = () => appended.promise;
    const live = f.callbacks.get("modify")!(fileAt("new-live.md"));
    check(paths.has("new-live.md") && paths.has("durable.md"),
        "captured durable cut excluded a new in-flight callback");
    appended.resolve(2);
    await live;
    check(paths.has("new-live.md") && !paths.has("unrelated.md"),
        "completed callback lost live pending protection alongside captured durable paths");
}

function failedJournalCaptureProtectsEveryPath(): void {
    const f = fixture();
    f.engine.journal.capturePendingPaths = () => { throw new Error("injected unavailable durable protection"); };
    const paths = f.engine.unsyncedLocalPaths();
    check(paths.has("offline.md") && paths.has("any/deep/path.md"),
        "failed journal capture fell back to an incomplete current-session path set");
    f.engine.journal.capturePendingPaths = () => ({ has: () => false });
    check(paths.has("still-protected.md") && !f.engine.unsyncedLocalPaths().has("clean.md"),
        "failed captured cut changed after recovery or recovery remained globally blocked");
}

async function mutablePathsNeverMoveAnEarlierEventOrAck(): Promise<void> {
    for (const event of ["modify", "create", "delete"]) {
        const f = fixture();
        const gate = deferred<number>();
        f.engine.journal.append = (entry: any) => { f.rows.push({ ...entry }); return gate.promise; };
        f.engine.pullEchoes.expectsUpsert = () => true;
        f.engine.pullEchoes.consumeUpsert = () => true;
        let hashes = 0;
        f.engine.pullEchoHash = async () => { hashes++; return "echo"; };
        const file = fileAt("before.md");
        const pending = f.callbacks.get(event)!(file);
        file.path = "after.md";
        file.stat = { ...file.stat, mtime: 2, size: 2 };
        gate.resolve(7);
        await pending;
        const hints = f.engine.pendingChanges.take();
        check(f.rows[0].path === "before.md" && hints.length === 1 && hints[0].path === "before.md",
            `${event} followed a mutated TFile.path after await`);
        check(hints[0].journalId === 7 && f.acknowledgements.length === 0 && hashes === 0,
            `${event} authenticated/acknowledged a newer pathname`);
        check(!f.engine.localEventsInFlight.has("before.md") && f.engine.localEventsInFlight.size === 0,
            `${event} leaked captured path guard`);
    }
}

async function oldHashCompletionPreservesNewerHint(): Promise<void> {
    const f = fixture();
    const enteredOldHash = deferred();
    const finishOldHash = deferred<string>();
    let hashes = 0;
    f.engine.pullEchoes.expectsUpsert = () => true;
    f.engine.pullEchoes.consumeUpsert = (_path: string, hash: string) => hash === "old-echo";
    f.engine.pullEchoHash = async () => {
        hashes++;
        if (hashes === 1) { enteredOldHash.resolve(); return finishOldHash.promise; }
        return "new-local-hash";
    };
    const file = fileAt("note.md");
    const old = f.callbacks.get("modify")!(file);
    await enteredOldHash.promise;
    file.stat = { ...file.stat, mtime: 2, size: 2 };
    await f.callbacks.get("modify")!(file);
    check(f.engine.localEventsInFlight.has("note.md"), "newer callback released older hash consumer's guard");
    finishOldHash.resolve("old-echo");
    await old;
    const hint = f.engine.pendingChanges.take()[0];
    check(hint.journalId === 2 && hint.hash === "new-local-hash" && hint.mtime === 2 && hint.size === 2,
        "late old echo/hash completion overwrote newer dirty generation");
    check(f.acknowledgements.length === 0, "superseded echo completion acknowledged a dirty generation");
}

async function ackUsesOnlyItsOwnCapturedWatermark(): Promise<void> {
    const f = fixture();
    f.engine.pullEchoes.expectsUpsert = () => true;
    f.engine.pullEchoes.consumeUpsert = () => true;
    f.engine.pullEchoHash = async () => "echo";
    const enteredAck = deferred();
    const finishAck = deferred();
    f.engine.journal.acknowledge = async (watermarks: any[]) => {
        f.acknowledgements.push(watermarks.map(value => ({ ...value })));
        enteredAck.resolve();
        await finishAck.promise;
    };
    const file = fileAt("note.md");
    const old = f.callbacks.get("modify")!(file);
    await enteredAck.promise;
    f.engine.pullEchoes.expectsUpsert = () => false;
    await f.callbacks.get("modify")!(file);
    finishAck.resolve();
    await old;
    check(f.acknowledgements[0][0].path === "note.md" && f.acknowledgements[0][0].throughId === 1,
        "echo ACK absorbed a later event watermark");
    check(f.engine.pendingChanges.take()[0].journalId === 2, "echo ACK completion removed newer pending hint");
}

async function pairedIosEchoKeepsRacingChanges(): Promise<void> {
    for (const mode of ["same", "silent", "read-error", "newer", "during", "stopped", "late", "ack-error", "desktop", "pressure"]) {
        const { engine, callbacks } = fixture();
        const file = fileAt("note.md");
        const storage = new MemorySegmentedIO();
        const open = async () => {
            const journal = new ObsetyncJournal({ vault: { adapter: storage } } as any);
            await journal.load();
            return journal;
        };
        const journal = await open(), entered = deferred(), release = deferred();
        const ack = journal.acknowledge.bind(journal);
        journal.acknowledge = async cuts => {
            entered.resolve();
            await release.promise;
            if (mode === "ack-error") throw new Error("storage unavailable");
            await ack(cuts);
        };
        let disk: string | null = "remote", reads = 0;
        engine.journal = journal;
        engine.state = "pulling";
        engine.syncBase = { verifiedBaseRequired: true, getEntry: () => mode === "late" ? {} : null, getHash: () => "remote" };
        if (mode !== "desktop") engine.setIosFirstPullGuard(() => mode !== "pressure");
        const guard = engine.unsyncedLocalPaths();
        engine.pullEchoes = new PullEchoTracker();
        engine.pullEchoes.register([{ path: file.path, action: "upsert", hash: disk }]);
        engine.pullEchoHash = async () => { reads++; return disk; };
        const events = [callbacks.get("create")!(file), callbacks.get("modify")!(file)];
        await entered.promise;
        check(engine.pendingChanges.has(file.path), "superseded create vanished before durable ACK");
        if (mode === "silent") disk = "edited"; // Same size and mtime, no host notification.
        if (mode === "read-error") disk = null;
        if (mode === "newer") engine.pendingChanges.add({ action: "modified", path: file.path, size: 1, mtime: 1 });
        if (mode === "stopped") engine.stopped = true;
        release.resolve();
        const results = await Promise.allSettled(events);
        check(results.filter(r => r.status === "rejected").length === Number(mode === "ack-error"), mode + ": ACK outcome");
        check(engine.pendingChanges.has(file.path), mode + ": ACK alone retired a create");
        const settle = guard.claimEchoCreate?.(file.path, "remote");
        check(!!settle === ["same", "silent", "read-error", "during"].includes(mode), mode + ": wrong create claim");
        if (settle) {
            check(!guard.has(file.path), "matched create still blocks the final disk check");
            if (mode === "during") engine.pendingChanges.add({ action: "modified", path: file.path, size: 2, mtime: 1 });
            await settle(disk === "remote" && !guard.has(file.path));
        }
        const hint = engine.pendingChanges.capture().get(file.path);
        check(!!hint === (mode !== "same"), mode + ": wrong create retirement");
        if (mode === "newer" || mode === "during") check(hint?.action === "modified", "unpublished replacement lost");
        check(reads === 1, "unexpected extra echo read");
        check(!!engine.getLocalCheck() === (mode === "same"), mode + ": wrong follow-up verification");
        await journal.closeAndDrain();
        const reopened = await open();
        check(reopened.capturePendingPaths().has(file.path) === (mode === "ack-error"), mode + ": durable cut lost");
        await reopened.closeAndDrain();
    }
}

async function hashVerifierNeverFollowsRenamedFile(): Promise<void> {
    const f = fixture();
    const started = deferred();
    const finished = deferred();
    let hashedPath = "";
    f.engine.io = { getAbsolutePath: () => "/fixture/source" };
    f.engine.hashStableFile = async (path: string) => { hashedPath = path; started.resolve(); await finished.promise; return { hash: "echo" }; };
    const file = fileAt("before.md");
    const hashing = f.engine.pullEchoHash(file);
    await started.promise;
    file.path = "after.md";
    finished.resolve();
    check(await hashing === null && hashedPath === "before.md", "echo verifier followed mutable path through native hash await");
    let folderWrites = 0;
    f.engine.journal.append = async () => { folderWrites++; return 1; };
    const folder = Object.assign(Object.create(TAbstractFile.prototype), { path: "folder" });
    await f.callbacks.get("create")!(folder);
    await f.callbacks.get("delete")!(folder);
    check(folderWrites === 0, "callback migration started journaling/reading folders");
}

async function mobileAttachmentEchoUsesDiskBytes(): Promise<void> {
    const original = getHashTuning();
    configureHashTuning({ ...original, runtime: "mobile" });
    configureTransientMemory(getHashTuning());
    try {
        for (const mode of ["early", "edit", "parallel", "occupied", "late", "late-range"]) {
            const f = fixture(), file = fileAt("remote.bin"), { path } = file;
            const size = file.stat.size = 1024 * 1024;
            const bytes = new Uint8Array(size).fill(3), expected = "3".repeat(64);
            f.engine.pullEchoes = new PullEchoTracker();
            f.engine.pullEchoes.register([{ path, action: "upsert", hash: expected }]);
            const late = mode.startsWith("late");
            f.engine.syncBase = { getEntry: () => late ? { ...file.stat, hash: expected } : null };
            let reads = 0, probes = 0;
            f.engine.io = {
                getAbsolutePath: () => null, stat: async () => ({ ...file.stat }),
                readFile: async () => { reads++; return bytes.slice(); },
                openMobileRangeReader: async () => {
                    probes++;
                    if (mode !== "late-range") return null;
                    return {
                        readBorrowed: async (start: number, length: number) => {
                            reads++;
                            return bytes.slice(start, start + length);
                        },
                        verify: async () => {}, close() {},
                    };
                },
            };
            f.engine.wasm = { Hasher: class {
                last = 0;
                update(part: Uint8Array) { this.last = part[part.length - 1]; }
                finalize() { return String(this.last).repeat(64); }
                free() {}
            } };
            const held = mode === "occupied" ? await reserveTransientScope({
                ownerBytes: 0, workBytes: transientMemorySnapshot().capacityBytes,
            }) : undefined;
            try {
                // A create can finish before copyFileExclusive returns. A real
                // edit can also be the first event after the base was saved.
                if (mode === "edit" || late) bytes[size - 1] = 4;
                const event = f.callbacks.get(late ? "modify" : "create")!(file);
                if (mode === "parallel") {
                    bytes[size - 1] = 4;
                    await f.callbacks.get("modify")!(file);
                }
                await event;
                const pending = f.engine.pendingChanges.capture().get(path);
                const durable = f.engine.journal.capturePendingPaths().has(path);
                if (mode === "early") check(reads > 0 && !pending && !durable, "matching early echo stayed dirty");
                else check(durable && pending?.journalId === f.rows[f.rows.length - 1].id,
                    `mobile ${mode} lost a real or unverified generation`);
                if (mode === "late-range") check(reads === 16, "range echo skipped the edited last byte");
                if (held) check(!probes && !reads && !transientMemorySnapshot().queuedRequests, "echo waited for its own budget");
            } finally { held?.close(); }
        }
    } finally { configureHashTuning(original); configureTransientMemory(original); }
}

async function pullApplyFenceWaitsForEchoClassification(): Promise<void> {
    const f = fixture();
    const release = deferred<string>();
    let entered = 0;
    f.engine.pullEchoes.expectsUpsert = () => true;
    f.engine.pullEchoes.consumeUpsert = () => true;
    f.engine.pullEchoHash = async () => { entered++; return release.promise; };
    const callbacks = Array.from({ length: 4 }, (_, index) =>
        f.callbacks.get("create")!(fileAt(`remote-${index}.md`)));
    while (entered < callbacks.length) await new Promise<void>(resolve => setImmediate(resolve));
    let drained = false;
    const drain = f.engine.drainPullEchoWork(new AbortController().signal)
        .then(() => { drained = true; });
    await new Promise<void>(resolve => setTimeout(resolve, 0));
    check(!drained && f.engine.pullEchoWork.size === callbacks.length,
        "pull apply fence did not retain active echo classification");
    release.resolve("echo");
    await Promise.all([...callbacks, drain]);
    check(drained && f.engine.pullEchoWork.size === 0,
        "pull apply fence did not drain completed echo classification");
}

async function pullBatchesDurableEchoesWithoutLosingEdits(): Promise<void> {
    const original = getHashTuning();
    const tuning = { ...original, runtime: "mobile" as const, readConcurrency: 1, applyConcurrency: 1,
        feedBytes: 128 * 1024, maxFeedBytes: 128 * 1024, maxBatchFiles: 32,
        maxBatchBytes: 1024 * 1024, transientBudgetBytes: 32 * 1024 * 1024 };
    configureHashTuning(tuning);
    configureTransientMemory(tuning);
    try {
        const run = async (batchEchoes: boolean, paired = false) => {
            const size = paired ? 8 * 1024 : 32 * 1024;
            const f = fixture();
            const storage = new MemorySegmentedIO();
            // CapacitorAdapter serializes every operation, including journal
            // IO and echo reads, through the same native queue as file writes.
            let adapterTail: Promise<unknown> = Promise.resolve();
            const enqueue = <T>(work: () => Promise<T>): Promise<T> => {
                const result = adapterTail.then(work, work);
                adapterTail = result.catch(() => {});
                return result;
            };
            const adapter = new Proxy(storage, { get(target, key) {
                const value = (target as any)[key];
                return typeof value === "function"
                    ? (...args: unknown[]) => enqueue(() => value.apply(target, args)) : value;
            } });
            const journal = new ObsetyncJournal({ vault: { adapter } } as any);
            await journal.load();
            // Reproduce the inherited backlog from the iPad report. These are
            // real protected entries; batching must not acknowledge any of them.
            for (let start = 0; start < 9008; start += 256) {
                await journal.appendBatch(Array.from({ length: Math.min(256, 9008 - start) }, (_, i) => ({
                    action: "modified" as const, path: `offline-${start + i}.md`, ts: 1, synced: false,
                })));
            }
            const files = new Map<string, Uint8Array>();
            const silent = "remote-1.md";
            let interrupted: MemorySegmentedIO | undefined, silentReads = 0;
            const hash = (value: number) => value.toString(16).padStart(2, "0").repeat(32);
            const deltas = Array.from({ length: 64 }, (_, i) => ({
                action: "added" as const, path: `remote-${i}.md`, hash: hash(i + 1), size, mtime_ms: 1,
            }));
            let peakEchoes = 0, peakBytes = 0, activeWrites = 0, peakWrites = 0;
            const nativeTurn = () => new Promise<void>(resolve => setImmediate(resolve));
            const sample = () => {
                peakEchoes = Math.max(peakEchoes, f.engine.pullEchoWork?.size ?? 0);
                peakBytes = Math.max(peakBytes, transientMemorySnapshot().usedBytes);
            };
            const io = {
                getAbsolutePath: () => null,
                stat: (path: string) => enqueue(async () => {
                    await nativeTurn();
                    return files.has(path) ? { size: files.get(path)!.byteLength, mtime: 1 } : null;
                }),
                readFile: (path: string) => enqueue(async () => {
                    sample(); await nativeTurn();
                    const bytes = files.get(path)!.slice();
                    // The disk changes after the post-fence read, without an event or stat change.
                    if (paired && path === silent && ++silentReads === 2) {
                        files.get(path)![0] = 201;
                        interrupted = storage.clone();
                    }
                    return bytes;
                }),
                createFileExclusive: async (path: string, data: Uint8Array, _perf: unknown, guard: () => Promise<void>) => {
                    activeWrites++; peakWrites = Math.max(peakWrites, activeWrites);
                    // Existing-folder mkdir/stat, then the native file write.
                    await enqueue(async () => { await nativeTurn(); await nativeTurn(); });
                    await guard();
                    await enqueue(async () => {
                        await nativeTurn();
                        if (files.has(path)) throw new Error("already exists");
                        files.set(path, data.slice());
                        const event = Object.assign(fileAt(path), { stat: { size: data.byteLength, mtime: 1 } });
                        void f.callbacks.get("create")!(event);
                        if (path === "remote-0.md") {
                            files.get(path)![0] = 200;
                            void f.callbacks.get("modify")!(event);
                        } else if (paired) void f.callbacks.get("modify")!(event);
                        sample(); activeWrites--;
                    });
                },
            };
            const wasm = { wasm_hash: (data: Uint8Array) => hash(data[0]),
                wasm_root_hash_from_bytes: () => "e".repeat(64),
                Hasher: class { value = 0; update(data: Uint8Array) { this.value = data[0]; }
                    finalize() { return hash(this.value); } free() {} } };
            Object.assign(f.engine, { journal, io, wasm, pullEchoes: new PullEchoTracker() });
            const openBase = async (disk: MemorySegmentedIO) => {
                const b = new ObsetyncSyncBase({ vault: { adapter: disk } } as any);
                await b.load();
                return b;
            };
            const base = paired ? await openBase(storage) : {
                setVerifiedBaseRequired: () => true, clearDiffPageCheckpoint: () => false,
                entryCount: () => 0, getEntry: () => null, getTreeMtime: () => 1, setEntry: () => {},
                checkpoint: async () => {
                    check(!f.engine.pullEchoWork?.size, "batch checkpoint escaped unfinished echo work");
                },
                save: async () => {}, setLastSyncTimestamp: () => {},
            };
            if (paired) {
                f.engine.setIosFirstPullGuard(() => true);
                f.engine.syncBase = base;
            }
            const api = {
                getRoot: async () => new Uint8Array([1]), getDiff: async () => deltas,
                getObjectsOwned: async (_kind: number, hashes: string[]) => {
                    const memory = await reserveTransientScope({ ownerBytes: 1024 * 1024, workBytes: 4 * 1024 * 1024 });
                    const objects = new Map(hashes.map(value => [value,
                        new Uint8Array(size).fill(parseInt(value.slice(0, 2), 16))]));
                    return { objects, memory, release() { objects.clear(); memory.close(); } };
                },
            };
            const start = storage.events.length;
            // Native storage crosses host turns. This lets the real journal
            // coalesce writes behind IO without inventing a debounce timer.
            storage.onBoundary = async event => {
                sample();
                if (event.phase === "before") await nativeTurn();
            };
            const began = performance.now();
            const result = await pull(api as any, io as any, base as any, "vault", null, wasm as any, null,
                undefined, writes => f.engine.pullEchoes.register(writes), f.engine.unsyncedLocalPaths(),
                undefined, undefined, () => f.engine.drainPullEchoWork(f.engine.hashWorkerAbort.signal),
                undefined, batchEchoes ? () => yieldWork() : undefined);
            const elapsed = performance.now() - began;
            const heads = storage.events.slice(start).filter(event => event.method === "write" &&
                event.phase === "after" && event.path === `${JOURNAL_STORE_PATH}/head.json.next`).length;
            check(result.downloaded === 63 && result.localDeferredCount === 1 && peakWrites === 1, "echo batching changed serial apply or lost files");
            check(peakEchoes <= (paired ? 64 : 33) && peakBytes <= tuning.transientBudgetBytes,
                "echo batching exceeded the callbacks from a 32-file batch or admitted memory cap");
            if (paired) check(f.engine.pendingChanges.size === 1 && f.engine.getLocalCheck()?.remaining === 63,
                "duplicate echoes re-queued a download or skipped saved-file checks");
            check(peakBytes <= 5 * 1024 * 1024 + estimateHashSourceWorkset(32 * 1024, tuning.maxFeedBytes),
                "mobile echo verification retained multiple source buffers behind the native adapter queue");
            check(!f.engine.pullEchoWork?.size && transientMemorySnapshot().usedBytes === 0,
                "completed pull retained callback or byte ownership");
            check(!f.engine.mobilePullEchoRead, "completed pull retained its mobile echo read queue");
            storage.onBoundary = undefined;
            const restored = new ObsetyncJournal({ vault: { adapter: storage } } as any);
            await restored.load();
            check(restored.unsyncedCount() === 9009 && restored.capturePendingPaths().has("remote-0.md"),
                "echo acknowledgement lost an old/new local edit or retained clean downloads");
            check(files.get("remote-0.md")![0] === 200 && f.engine.pendingChanges.has("remote-0.md"),
                "an interleaved local edit was overwritten or classified as a download echo");
            if (paired) {
                check(!!interrupted, "no post-fence read");
                const before = await openBase(interrupted!);
                check(before.verifiedBaseRequired && !before.getEntry(silent), "interrupted download marked clean");
                await before.closeAndDrain();
                const clone = storage.clone();
                const cold = fixture().engine;
                cold.syncBase = await openBase(clone);
                cold.journal = new ObsetyncJournal({ vault: { adapter: clone } } as any);
                await cold.journal.load();
                check(cold.syncBase.getHash(silent) === hash(2), "missing saved file after checkpoint");
                cold.beginLocalCheck();
                for (const engine of [f.engine, cold]) {
                    Object.assign(engine, { io, wasm, state: "idle", bulkChangeReviewRequired: true, reportIdle() {} });
                    for (let i = 0; i < 64 && engine.getLocalCheck()?.remaining; i++)
                        await engine.checkLocalBatch(performance.now());
                    check(engine.pendingChanges.has(silent) && engine.journal.capturePendingPaths().has(silent) &&
                        files.get(silent)![0] === 201, "silent edit lost after the final read");
                    await engine.syncBase.closeAndDrain();
                }
                await cold.journal.closeAndDrain();
            }
            await journal.closeAndDrain(); await restored.closeAndDrain();
            f.engine.autoPushCoalescer.close();
            return { heads, elapsed: Math.round(elapsed), peakEchoes, peakBytes };
        };
        const serial = await run(false), batched = await run(true);
        await run(true, true);
        console.log(`pull echo bookkeeping (64 files, 9008 pending): serial ${JSON.stringify(serial)}; batched ${JSON.stringify(batched)}`);
        check(batched.heads < serial.heads / 4, "small-file pull still serializes durable append/ACK transactions per file");
    } finally {
        configureHashTuning(original);
        configureTransientMemory(original);
    }
}

guardRefcountsAndOverflowAreBounded();
const watchdog = setTimeout(() => { throw new Error("local event callback test did not settle"); }, 10_000);
void overlapKeepsGuardUntilBothCallbacksSettle()
    .then(settingsStayLocal)
    .then(trashEventsStayLocal)
    .then(toggleControlsAlreadyQueuedLocalEvents)
    .then(mutablePathsNeverMoveAnEarlierEventOrAck)
    .then(oldHashCompletionPreservesNewerHint)
    .then(ackUsesOnlyItsOwnCapturedWatermark)
    .then(pairedIosEchoKeepsRacingChanges)
    .then(hashVerifierNeverFollowsRenamedFile)
    .then(mobileAttachmentEchoUsesDiskBytes)
    .then(pullApplyFenceWaitsForEchoClassification)
    .then(pullBatchesDurableEchoesWithoutLosingEdits)
    .then(durablePullGuardKeepsOldCutAndNewLiveChanges)
    .then(failedJournalCaptureProtectsEveryPath)
    .then(() => console.log(`local-events.test: ${assertions} assertions passed`))
    .catch(error => { console.error(error); process.exitCode = 1; })
    .finally(() => clearTimeout(watchdog));
