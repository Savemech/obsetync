import assert from "node:assert/strict";
import { LiveActivityReporter, liveClientVersion, type SyncStatusSource } from "./live-activity";
import { ObsetyncApi } from "./api";
import { ResourceBudget } from "./resource-budget";

const settle = () => new Promise<void>(resolve => setImmediate(resolve));
const decoder = new TextDecoder();
const read = (bytes: Uint8Array) => JSON.parse(decoder.decode(bytes));

async function watchedPhone(): Promise<void> {
    let now = 0, reads = 0, current = true, sendResult: boolean | null = true;
    const calls: Uint8Array[] = [];
    const reporter = new LiveActivityReporter(async body => { calls.push(body); return sendResult; }, () => now, "mobile");
    const edit = new AbortController();
    const status: SyncStatusSource = {
        vault: "vault", current: () => current,
        read() {
            reads++;
            return { sync: { state: edit.signal.aborted ? "saving" : "ready" },
                until: edit.signal.aborted ? undefined : edit.signal } as ReturnType<SyncStatusSource["read"]>;
        },
    };
    const tick = async (ms: number) => { now += ms; reporter.kick(); await settle(); };
    try {
        reporter.setStatusSource(status);
        await tick(12_000);
        assert.equal(reads, 0, "view-free telemetry inspected the device");
        reporter.realtimeDemand(true);
        await settle();
        assert.deepEqual(read(calls[0]), { vault_id: "vault", operation: "status", completed: 0, total: null,
            bytes: 0, paths: [], sync: { state: "ready" } });
        await tick(4_000);
        assert.equal(reads, 1, "idle report did not coalesce");
        assert.equal(reporter.statusAge(), 4_000);
        edit.abort();
        await settle();
        assert.equal(read(calls[1]).sync.state, "saving", "edit kept the idle deadline");
        const run = reporter.begin("vault", "push", 1)!;
        run.advance(5, "ok.md");
        run.finish();
        await tick(2_000);
        assert.equal(read(calls[2]).operation, "push");
        assert.equal(read(calls[2]).sync.state, "saving");
        reporter.setVisible(false);
        await tick(12_000);
        assert.equal(reporter.statusAge(), null);
        assert.equal(reads, 3);
        reporter.setVisible(true);
        await settle();
        assert.equal(calls[3].length, 0, "a suspended grant sent data without rechecking");
        await tick(2_000);
        assert.equal(read(calls[4]).sync.state, "saving");
        sendResult = null;
        await tick(2_000);
        assert.equal(reporter.statusAge(), null);
        sendResult = true;
        await tick(2_000);
        assert.equal(calls[6].length, 0);
        await tick(2_000);
        assert.equal(read(calls[7]).sync.state, "saving");
        reporter.realtimeDemand(false);
        await tick(6_000);
        assert.equal(calls.length, 8);
        current = false;
        reporter.realtimeDemand(true);
        await tick(10_000);
        assert.equal(calls.length, 8, "detached engine kept reporting");
    } finally { reporter.close(); }
}

async function viewerChangeCancelsPreparedData(): Promise<void> {
    let now = 0;
    const calls: Uint8Array[] = [];
    const reporter = new LiveActivityReporter(async body => { calls.push(body); return true; }, () => now);
    try {
        const run = reporter.begin("vault", "pull")!;
        reporter.realtimeDemand(true);
        run.advance(1, "before.md");
        reporter.realtimeDemand(false);
        reporter.realtimeDemand(true);
        await settle();
        assert.equal(calls.length, 0, "queued data outlived its viewer");
        now = 1000;
        run.advance(2, "after.md");
        await settle();
        assert.deepEqual(read(calls[0]).paths, ["after.md"]);
    } finally { reporter.close(); }
}

async function viewerDemandAndWireBounds(): Promise<void> {
    let now = 0;
    const calls: Uint8Array[] = [];
    const completions: Array<(yes: boolean | null) => void> = [];
    const reporter = new LiveActivityReporter(body => {
        calls.push(body);
        return new Promise(resolve => completions.push(resolve));
    }, () => now);
    const idle = reporter.begin("vault", "pull", 8)!;
    idle.advance(12, "private/BeforeViewer.md");
    idle.finish();
    await settle();
    assert.equal(calls.length, 0, "viewer-free work issued telemetry");

    const run = reporter.begin("vault", "pull", 8)!;
    reporter.hint();
    run.advance(5, "private/BeforeGrant.md");
    reporter.hint();
    await settle();
    assert.deepEqual(calls.map(body => body.byteLength), [0], "a plaintext hint authorizes only an empty probe");
    completions.shift()!(true);
    await settle();
    now = 1000;
    run.advance(7, "notes/Verified.md");
    await settle();
    assert.deepEqual(read(calls[1]), { vault_id: "vault", operation: "pull", paths: ["notes/Verified.md"],
        completed: 2, total: 8, bytes: 12 });
    for (const path of ["/absolute", "../outside", "nested\\alias", "a:drive", "bad\nname", "bad\ud800name", "💬".repeat(513)]) run.remember(path);
    for (let i = 0; i < 7; i++) run.remember("notes/" + '"'.repeat(2000) + i);
    reporter.hint();
    await settle();
    assert.equal(calls.length, 2, "reports overlapped the in-flight sample");
    completions.shift()!(true);
    await settle();
    now = 2000;
    run.finish();
    await settle();
    const last = read(calls[2]);
    assert(calls[2].length <= 16 * 1024 && last.paths.length <= 5 && last.paths.length > 0);
    assert(last.paths.every((path: string) => path.startsWith('notes/"')));
    completions.shift()!(false);
    await settle();
    now += 10_000;
    reporter.begin("vault", "push", 1)!.advance(1, "private/NoViewer.md");
    await settle();
    assert.equal(calls.length, 3, "a sealed refusal or expired grant still authorized a sample");
}

async function mobileCoalescesReports(): Promise<void> {
    let now = 0;
    const calls: Uint8Array[] = [];
    const reporter = new LiveActivityReporter(async body => { calls.push(body); return true; }, () => now, "mobile");
    reporter.demand(true);
    const run = reporter.begin("vault", "pull")!;
    run.advance(5, "first.md");
    await settle();
    now = 1_000;
    run.advance(8, "second.md");
    run.advance(4, "../unsafe.md");
    await settle();
    assert.equal(calls.length, 1, "mobile path reports should coalesce");
    now = 2_000;
    run.advance(6, "third.md");
    run.finish();
    await settle();
    assert.equal(calls.length, 2);
    assert.deepEqual(read(calls[1]).paths, ["first.md", "second.md", "third.md"]);
    assert.equal(read(calls[1]).completed, 4);
    reporter.close();
}

async function newerDemandWins(): Promise<void> {
    for (const late of [true, false, null]) {
        let now = 0;
        const calls: Uint8Array[] = [];
        let resolve!: (decision: boolean | null) => void;
        const reporter = new LiveActivityReporter(body => {
            calls.push(body);
            return new Promise(done => { resolve = done; });
        }, () => now);
        const run = reporter.begin("vault", "pull")!;
        if (late === true) reporter.demand(true); else reporter.hint();
        run.advance(1, "before.md");
        await settle();
        assert.equal(calls.length, 1);
        reporter.demand(late !== true);
        resolve(late);
        await settle();
        now = 1200;
        run.advance(1, "after.md");
        await settle();
        if (late === true) assert.equal(calls.length, 1, "late grant undid viewer departure");
        else {
            assert.deepEqual(read(calls[1]).paths, ["after.md"], "old probe overrode newer WS demand");
            resolve(true);
            await settle();
            now += 11_000;
            reporter.demand(true);
            run.advance(1, "fresh.md");
            await settle();
            assert.deepEqual(read(calls[2]).paths, ["fresh.md"], "previous window leaked paths");
        }
        reporter.close();
    }
}

async function failOpenAndScopeChange(): Promise<void> {
    let now = 0;
    const calls: Uint8Array[] = [];
    const completions: Array<(yes: boolean | null) => void> = [];
    const reporter = new LiveActivityReporter(body => {
        calls.push(body);
        return new Promise(resolve => completions.push(resolve));
    }, () => now);
    const old = reporter.begin("old-vault", "push")!;
    reporter.demand(true);
    old.advance(3, "old/path.md");
    await settle();
    old.cancel();
    const current = reporter.begin("new-vault", "pull", 2)!;
    now = 1000;
    current.advance(4, "new/path.md");
    await settle();
    assert.equal(calls.length, 1);
    completions.shift()!(true);
    await settle();
    assert.deepEqual(read(calls[1]), { vault_id: "new-vault", operation: "pull", paths: ["new/path.md"],
        completed: 1, total: 2, bytes: 4 });
    now = 2000;
    completions.shift()!(null);
    await settle();
    assert.equal(calls.length, 2, "failed telemetry retried without actual work");
    current.advance(4, "new/after-failure.md");
    await settle();
    assert.equal(calls[2].byteLength, 0, "failed report must reacquire sealed demand before sending names");
    completions.shift()!(false);
    current.finish();
    await settle();
    assert.equal(calls.length, 3);
}

async function shortCommittedPushSurvivesNoOpPull(): Promise<void> {
    let now = 0;
    const calls: Uint8Array[] = [];
    const reporter = new LiveActivityReporter(async body => { calls.push(body); return true; }, () => now);
    reporter.demand(true);
    const push = reporter.begin("vault", "push", 1)!;
    push.advance(12);
    await settle();
    push.remember("notes/Committed.md");
    push.finish();
    const noop = reporter.begin("vault", "pull", 0)!;
    noop.finish();
    now = 1000;
    reporter.kick();
    await settle();
    assert.equal(calls.length, 2);
    assert.deepEqual(read(calls[1]), { vault_id: "vault", operation: "push", paths: ["notes/Committed.md"],
        completed: 1, total: 1, bytes: 12 });
    reporter.close();
}

async function lifecycleStopsLateReports(): Promise<void> {
    let now = 0;
    const calls: Uint8Array[] = [];
    const completions: Array<(yes: boolean | null) => void> = [];
    const reporter = new LiveActivityReporter(body => {
        calls.push(body);
        return new Promise(resolve => completions.push(resolve));
    }, () => now);
    const short = reporter.begin("vault", "pull")!;
    reporter.hint();
    await settle();
    short.advance(1, "private/BeforeGrant.md");
    short.finish();
    now = 1000;
    completions.shift()!(true);
    await settle();
    assert.equal(calls.length, 1, "finished operation sent a late sample");
    const next = reporter.begin("vault", "pull")!;
    reporter.demand(true);
    next.advance(2, "private/Closing.md");
    reporter.close();
    await settle();
    assert.equal(calls.length, 1, "closed reporter sent a queued sample");
    assert.equal(reporter.begin("vault", "pull"), undefined);
}

async function stalledReportDoesNotHoldSyncMemory(): Promise<void> {
    const budget = new ResourceBudget({ capacityBytes: 32 * 1024 * 1024 });
    const createApi = () => {
        const api = new ObsetyncApi("http://fixture.invalid", "", "", undefined, "mobile", budget);
        const internal = api as any;
        internal.channel = { isStale: () => false };
        internal.nextSequence = async () => 1;
        internal.liveActivity.demand(true);
        return api;
    };
    const api = createApi();
    let release!: () => void;
    (api as any).sendEncrypted = () => new Promise(resolve => {
        release = () => resolve({ authenticated: true, status: 204 });
    });
    api.beginLiveActivity("vault", "pull")!.advance(1, "before.md");
    await settle();
    assert.equal(typeof release, "function");
    api.closeDataLane();
    assert.equal(budget.snapshot().activeReservations, 0);
    const full = await budget.reserve(32 * 1024 * 1024, { wait: false });
    full.release();
    const next = createApi();
    let requests = 0;
    (next as any).sendEncrypted = async () => { requests++; return { authenticated: true, status: 204 }; };
    next.beginLiveActivity("vault", "pull")!.advance(1, "after.md");
    await settle();
    assert.equal(requests, 0, "a second native report overlapped the stalled request");
    release();
    await settle();
    assert.equal(requests, 0, "a busy slot queued an optional report");
    next.closeDataLane();
}

/** Exercise the real HTTP bridge and sequence path with a deterministic
 * envelope port. The hint is outer HTTP metadata and the reply is sealed. */
async function authenticatedProbeIsRequiredByApi(): Promise<void> {
    const origin = "http://live-activity-fixture.invalid";
    const budget = new ResourceBudget({ capacityBytes: 16 * 1024 * 1024 });
    const api = new ObsetyncApi(origin, "", "", undefined, "desktop", budget), internal = api as any;
    const calls: Array<{ path: string; body: Uint8Array }> = [];
    let sequence = 0, rejectOuter = false;
    const channel = {
        isStale: () => false,
        async encryptRequest(_method: string, path: string, body: Uint8Array) {
            calls.push({ path, body: body.slice() });
            const wire = new Uint8Array(145 + 72 + 16);
            wire[0] = 3;
            new DataView(wire.buffer).setUint32(13, calls.length, true);
            return wire;
        },
        async decryptResponse(_method: string, _path: string, _nonce: Uint8Array, wire: Uint8Array) {
            return { status: new DataView(wire.buffer).getUint16(29, true), body: wire.subarray(31) };
        },
    };
    internal.channel = channel;
    internal.nextSequence = async () => ++sequence;
    const routes: Map<string, unknown> = (globalThis as any).__obsetyncTestRequestUrlRoutes ??= new Map();
    routes.set(origin, async (params: any) => {
        const path = new URL(params.url).pathname;
        const wire = new Uint8Array(31);
        wire[0] = 3;
        new DataView(wire.buffer).setUint16(29, path === "/api/v1/activity" ? 204 : 200, true);
        return { status: rejectOuter ? 503 : 200, arrayBuffer: wire.buffer,
            headers: { "X-Obsetync-Activity": "1" } };
    });
    try {
        const run = api.beginLiveActivity("vault", "pull", 1)!;
        await internal.sendEncrypted(channel, "POST", "/api/v1/check", new Uint8Array(), 1);
        await settle();
        assert.equal(calls.length, 1, "header triggered an activity probe without negotiated support");
        calls.length = 0;
        internal.applyCapabilityBundle({ live_activity: true });
        await internal.sendEncrypted(channel, "POST", "/api/v1/check", new Uint8Array(), 1);
        run.advance(7, "notes/BeforeProbe.md");
        await settle();
        assert.deepEqual(calls.map(call => [call.path, call.body.length]), [["/api/v1/check", 0], ["/api/v1/activity", 0]]);
        assert.equal(budget.snapshot().usedBytes, 0, "probe retained a memory reservation");
        run.finish();
        rejectOuter = true;
        const later = api.beginLiveActivity("vault", "pull", 1)!;
        await internal.sendEncrypted(channel, "POST", "/api/v1/check", new Uint8Array(), 2);
        later.advance(8, "notes/AfterRefusal.md");
        later.finish();
        await settle();
        assert.equal(calls.filter(call => call.path === "/api/v1/activity").length, 1);
    } finally { routes.delete(origin); }
}

void (async () => {
    assert.equal(liveClientVersion("2.0.1"), "2.0.1");
    for (const version of ["0.0.0-local", "2.01.0", "2.1.0-beta", "1000000000.1.0", "2.1.0+build"])
        assert.equal(liveClientVersion(version), undefined);
    await viewerDemandAndWireBounds();
    await watchedPhone();
    await viewerChangeCancelsPreparedData();
    await mobileCoalescesReports();
    await newerDemandWins();
    await failOpenAndScopeChange();
    await shortCommittedPushSurvivesNoOpPull();
    await lifecycleStopsLateReports();
    await stalledReportDoesNotHoldSyncMemory();
    await authenticatedProbeIsRequiredByApi();
    console.log("live-activity.test: sealed demand, viewer-free work, bounds, cadence and cancellation passed");
})().catch(error => { console.error(error); process.exitCode = 1; });
