import { strict as assert } from "node:assert";
import { IncomingSession, type IncomingHost } from "./incoming-session";
import type { DiffPage, FileDelta } from "./api";

const root = "a".repeat(64), other = "c".repeat(64), zero = "0".repeat(64);
const note = (path: string): FileDelta => ({ action: "added", path, size: 4,
    hash: "b".repeat(64), mtime_ms: 10 });
const pages: DiffPage[] = [
    { fromRoot: zero, toRoot: root, deltas: [note("a.md")], nextCursor: Uint8Array.of(1), wireBytes: 0 },
    { fromRoot: zero, toRoot: root, deltas: [note("z.md")], nextCursor: null, wireBytes: 0 },
];

function fixture(snapshot = pages) {
    const state = { current: true, head: true, indexed: false, verified: false, excluded: false,
        opened: [] as string[], ready: 0, requests: [] as number[], headChecks: 0 };
    let read: ((signal: AbortSignal) => Promise<void>) | undefined;
    const api = {
        withBoundedDiffPage: async (id: string, from: string, target: string, cursor: Uint8Array | null,
            signal: AbortSignal, visit: (page: DiffPage) => Promise<void>) => {
            assert.deepEqual([id, from, target], ["vault", zero, root]);
            const index = cursor?.[0] ?? 0; state.requests.push(index);
            await read?.(signal);
            await visit(snapshot[index]);
            return true;
        },
        previewHeadMatches: async (_id: string, requested: string, signal: AbortSignal) => {
            assert.equal(requested, root); assert.equal(signal.aborted, false);
            state.headChecks++; return state.head;
        },
    } as any;
    const host: IncomingHost = {
        approvedRoot: root,
        current: () => state.current,
        indexed: () => state.indexed,
        open: async path => { state.opened.push(path); },
        ready: () => { state.ready++; },
    };
    const session = new IncomingSession(api, "vault", host, () => state.excluded, () => state.verified);
    return { session, state, host, setRead: (fn: typeof read) => { read = fn; } };
}

async function until(test: () => boolean): Promise<void> {
    for (let i = 0; i < 50 && !test(); i++) await new Promise(resolve => setTimeout(resolve, 0));
    assert.ok(test(), "operation did not reach expected boundary");
}
const signal = () => new AbortController().signal;

async function confirmationAndOpen(): Promise<void> {
    const f = fixture();
    f.session.begin(other, 2);
    assert.equal(f.session.available(), false);
    f.session.begin(root, 2); f.session.begin(root, 2);
    assert.equal(f.state.ready, 1);
    const work = f.session.open("z.md", signal());
    await until(() => f.session.pending());
    assert.deepEqual(f.state.requests, [0, 1], "selection must resolve the complete snapshot");
    assert.equal(f.state.headChecks, 1);
    assert.deepEqual(f.state.opened, []);
    assert.equal(f.session.take(other), undefined);
    const request = f.session.take(root)!;
    assert.equal(request.delta.path, "z.md"); assert.equal(request.current(), true);
    f.state.verified = true;
    request.finish(true);
    await new Promise(resolve => setTimeout(resolve, 0));
    f.session.created("other.md");
    assert.deepEqual(f.state.opened, [], "a base match alone is insufficient without the host index");
    f.state.indexed = true;
    f.session.created("z.md");
    await work;
    assert.deepEqual(f.state.opened, ["z.md"], "a late create must open without a second tap");
    await f.session.open("z.md", signal());
    assert.deepEqual(f.state.opened, ["z.md", "z.md"]);
    f.session.close(); await f.session.drain();

    const unverified = fixture(); unverified.session.begin(root, 2);
    const incomplete = unverified.session.open("z.md", signal());
    await until(() => unverified.session.pending());
    const notBased = unverified.session.take(root)!;
    unverified.state.indexed = true;
    notBased.finish(true);
    await assert.rejects(incomplete, /unavailable/, "an index entry alone is insufficient without the base");
    assert.deepEqual(unverified.state.opened, []);
    unverified.session.close(); await unverified.session.drain();

    const cancelled = fixture(); cancelled.session.begin(root, 2);
    const stop = new AbortController();
    const waiting = cancelled.session.open("z.md", stop.signal);
    await until(() => cancelled.session.pending());
    cancelled.state.verified = true;
    cancelled.session.take(root)!.finish(true);
    await new Promise(resolve => setTimeout(resolve, 0));
    stop.abort();
    await assert.rejects(waiting);
    cancelled.state.indexed = true;
    cancelled.session.created("z.md");
    assert.deepEqual(cancelled.state.opened, [], "an abandoned tab must not open late");
    cancelled.session.close(); await cancelled.session.drain();

    const success = fixture(); success.session.begin(root, 2);
    const pending = success.session.open("z.md", signal());
    await until(() => success.session.pending());
    const selected = success.session.take(root)!;
    success.state.verified = success.state.indexed = true;
    assert.deepEqual(success.state.opened, [], "index/base must not open before finish");
    selected.finish(true); await pending;
    assert.deepEqual(success.state.opened, ["z.md"]);
    success.session.close(); await success.session.drain();
}

async function downloadUnsupported(): Promise<void> {
    const archive = "Archive.zip";
    const f = fixture([{ ...pages[0], deltas: [note(archive)], nextCursor: null }]);
    f.session.begin(root, 1);
    const pending = f.session.open(archive, signal());
    await until(() => f.session.pending());
    const selected = f.session.take(root)!;
    assert.equal(selected.delta.path, archive);
    f.state.verified = f.state.indexed = true;
    selected.finish(true);
    await pending;
    assert.equal(f.session.local(archive), true);
    for (const hidden of [".obsidian/secret.md", "notes/.draft.md", "notes/\u202edraft.md"]) {
        assert.equal(f.session.local(hidden), false);
        await assert.rejects(f.session.open(hidden, signal()));
    }
    assert.deepEqual(f.state.opened, [], "unsupported file must never launch a viewer");
    await f.session.open(archive, signal());
    assert.deepEqual(f.state.opened, []);
    for (const path of ["note.MD", "image.PNG", "paper.pdf", "board.canvas", "table.base", "video.mp4"]) {
        await f.session.open(path, signal());
    }
    assert.deepEqual(f.state.opened, ["note.MD", "image.PNG", "paper.pdf", "board.canvas", "table.base", "video.mp4"]);
    f.session.close(); await f.session.drain();
}

async function changedVersionAndScope(): Promise<void> {
    const f = fixture(); f.session.begin(root, 2); f.state.head = false;
    await assert.rejects(f.session.open("z.md", signal()), /changed/);
    assert.equal(f.session.take(root), undefined); assert.deepEqual(f.state.opened, []);
    f.state.head = true;
    const pending = f.session.open("z.md", signal());
    const failure = assert.rejects(pending, /saved|cancelled|inactive/i);
    await until(() => f.session.pending());
    const selected = f.session.take(root)!;
    f.state.current = false;
    assert.equal(selected.current(), false);
    selected.finish(false); await failure;
    assert.deepEqual(f.state.opened, []);
    assert.equal(f.session.available(), false);
    f.session.close(); await f.session.drain();
}

async function repeatedClicksAndClose(): Promise<void> {
    const f = fixture(); f.session.begin(root, 2);
    const first = f.session.open("a.md", signal());
    const cancelled = assert.rejects(first, /saved|cancelled/i);
    await until(() => f.session.pending());
    const old = f.session.take(root)!;
    const second = f.session.open("z.md", signal());
    assert.equal(old.current(), false);
    old.finish(true);
    await cancelled;
    await until(() => f.session.pending());
    const selected = f.session.take(root)!;
    assert.equal(selected.delta.path, "z.md");
    const stopped = assert.rejects(second, /saved|cancelled/i);
    f.session.close();
    assert.equal(selected.current(), false);
    selected.finish(true);
    await stopped; await f.session.drain();
    assert.deepEqual(f.state.opened, []);
}

async function nativeReadDrain(): Promise<void> {
    const f = fixture(); f.session.begin(root, 2);
    let release!: () => void, entered = false, nativeSignal: AbortSignal | undefined;
    const gate = new Promise<void>(resolve => { release = resolve; });
    f.setRead(async active => { nativeSignal = active; entered = true; await gate; });
    const first = f.session.page("", null, signal());
    const cancelled = assert.rejects(first, /abort|cancel/i);
    await until(() => entered);
    f.session.close();
    let drained = false;
    const drain = f.session.drain().then(() => { drained = true; });
    await Promise.resolve();
    assert.equal(nativeSignal?.aborted, true);
    assert.equal(drained, false, "native read still owns its response");
    release(); await cancelled; await drain;
    assert.equal(drained, true); assert.deepEqual(f.state.opened, []);
}

void (async () => {
    await confirmationAndOpen(); await downloadUnsupported(); await changedVersionAndScope();
    await repeatedClicksAndClose(); await nativeReadDrain();
    console.log("incoming-session: confirmation, scope, cancellation and drain passed");
})().catch(error => { console.error(error); process.exitCode = 1; });
