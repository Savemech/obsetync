// Virtual scheduling model, 85fbcba. No network or battery measurement.
// Node >=22.18: node plugin/scripts/bench-mobile-idle.mjs
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { setImmediate } from 'node:timers/promises';
const { MaxLatencyCoalescer } = createRequire(import.meta.url)('../src/max-latency-coalescer.ts');
const I = 30_000, END = 3_600_000, SAFETY = 4 * I - 500;
class Clock {
    nowMs = 0; next = 0; events = [];
    at(t, fn, priority = 1) { const e = { t, fn, priority, id: ++this.next }; this.events.push(e); return e; }
    timers = { now: () => this.nowMs, setTimeout: (fn, delay) => this.at(this.nowMs + delay, fn),
        clearTimeout: e => { e.cancelled = true; } };
    async run(end) {
        for (;;) {
            this.events.sort((a, b) => a.t - b.t || a.priority - b.priority || a.id - b.id);
            const e = this.events.shift(); if (!e || e.t > end) break;
            if (e.cancelled) continue;
            this.nowMs = e.t; e.fn();
            await setImmediate(); // Let the real coalescer settle its promise before advancing virtual time.
        }
        this.nowMs = end;
    }
}
async function run({ adaptive, ws, outage = false, edits = false, remote = false, lostNotification = 0, roots }) {
    const clock = new Clock();
    let online = true, connected = ws, lastPull = 0, pollToken = 0, wsToken = 0;
    let backoff = 1000, dirty = 0, remoteVersion = 0, seen = 0;
    const pullTimes = [], remoteDelays = [], editTimes = [], publishTimes = [], changes = new Map();
    const n = { pollCallbacks: 0, pulls: 0, timerPulls: 0, notificationPulls: 0, successfulPolls: 0, failedPolls: 0, ping: 0, pong: 0,
        presenceCallbacks: 0, presence: 0, projectedStatusTicks: END / 1000, reconnectAttempts: 0, editEvents: 0, pushAttempts: 0, successfulPushes: 0 };
    const nextGrid = t => (Math.floor(t / I) + 1) * I;
    function schedulePoll(includeCurrentGrid = false) {
        const token = ++pollToken;
        let when = includeCurrentGrid && clock.nowMs % I === 0 ? clock.nowMs : nextGrid(clock.nowMs);
        if (adaptive && connected) when = Math.max(when, Math.ceil((lastPull + SAFETY) / I) * I);
        clock.at(when, () => {
            if (token !== pollToken) return;
            n.pollCallbacks++;
            if (!connected || clock.nowMs - lastPull >= SAFETY) pull();
            schedulePoll();
        });
    }
    function pull(reason = "timer") {
        n.pulls++; if (reason === "timer") n.timerPulls++; else n.notificationPulls++; pullTimes.push(clock.nowMs);
        if (!online) { n.failedPolls++; if (dirty) coalescer.trigger(); return; }
        n.successfulPolls++; lastPull = clock.nowMs;
        if (seen < remoteVersion) {
            for (let v = seen + 1; v <= remoteVersion; v++) remoteDelays.push(clock.nowMs - changes.get(v));
            seen = remoteVersion;
        }
        if (dirty) coalescer.trigger();
        if (adaptive && reason !== "timer") schedulePoll();
    }
    const coalescer = new MaxLatencyCoalescer({ quietMs: 750, maxLatencyMs: 2000, timers: clock.timers,
        run: () => { n.pushAttempts++; if (online && dirty) { n.successfulPushes++; publishTimes.push(clock.nowMs); dirty = 0; } },
        onError: e => { throw e; } });
    function pingFor(generation) {
        if (!connected || generation !== wsToken) return;
        n.ping++; n.pong++; clock.at(clock.nowMs + 30_000, () => pingFor(generation));
    }
    function connect() {
        n.reconnectAttempts++;
        if (!online) { const delay = backoff; backoff = Math.min(60_000, backoff * 2); clock.at(clock.nowMs + delay, connect); return; }
        connected = true; backoff = 1000; const generation = ++wsToken;
        clock.at(clock.nowMs + 30_000, () => pingFor(generation));
        if (adaptive) schedulePoll();
    }
    function disconnect() {
        connected = false; wsToken++; if (adaptive) schedulePoll(true);
        clock.at(clock.nowMs + backoff, connect); backoff = Math.min(60_000, backoff * 2);
    }
    if (ws) {
        const generation = ++wsToken; clock.at(30_000, () => pingFor(generation));
        function presence() { n.presenceCallbacks++; if (connected) n.presence++; clock.at(clock.nowMs + 45_000, presence); }
        clock.at(45_000, presence);
    }
    schedulePoll();
    if (outage) {
        clock.at(300_000, () => { online = false; if (ws) disconnect(); }, 0);
        clock.at(900_000, () => { online = true; }, 0);
    }
    if (edits) for (const t of [5_000, 5_300, 5_600, 5_900, 6_200, 6_500, 6_800, 7_100, 8_500,
        ...(outage ? [350_000, 350_400, 351_000] : [])]) {
        clock.at(t, () => { dirty++; n.editEvents++; editTimes.push(t); coalescer.trigger(); }, 0);
    }
    if (remote) for (const t of roots ?? (outage ? [200_000, 600_000, 920_000, 1_000_000] : [200_000, 1_000_000])) {
        clock.at(t, () => { changes.set(++remoteVersion, t); if (online && connected && remoteVersion !== lostNotification) pull("notification"); }, 0);
    }
    await clock.run(END); coalescer.close();
    return { ...n, pullTimes, remoteDelays, editTimes, publishTimes, pendingEdits: dirty, unseenRemote: remoteVersion - seen };
}
const cases = { idle_ws: { ws: true }, idle_no_ws: { ws: false },
    outage_return: { ws: true, outage: true, edits: true, remote: true },
    outage_no_ws: { ws: false, outage: true, edits: true, remote: true },
    lost_root_event: { ws: true, remote: true, lostNotification: 1 },
    // A successful notification pull just after the 500ms tolerance. Drop the next notification.
    lost_off_grid: { ws: true, remote: true, roots: [30_501, 30_502], lostNotification: 2 },
    edits_ws: { ws: true, edits: true, remote: true }, edits_no_ws: { ws: false, edits: true, remote: true } };
const results = {};
for (const [name, options] of Object.entries(cases)) {
    const baseline = await run({ ...options, adaptive: false });
    const adaptive = await run({ ...options, adaptive: true });
    for (const field of Object.keys(baseline)) {
        if (field !== 'pollCallbacks') assert.deepEqual(adaptive[field], baseline[field], `${name}: ${field}`);
    }
    assert(adaptive.pollCallbacks <= baseline.pollCallbacks);
    assert.equal(baseline.pendingEdits, 0); assert.equal(baseline.unseenRemote, 0);
    results[name] = { baseline, adaptive };
}
assert.equal(results.idle_ws.baseline.pollCallbacks, 120);
assert.equal(results.idle_ws.baseline.pulls, 30);
assert.equal(results.idle_ws.adaptive.pollCallbacks, 30);
assert.equal(results.idle_ws.baseline.ping, 120);
assert.equal(results.idle_ws.baseline.presence, 80);
assert.deepEqual(results.lost_root_event.baseline.remoteDelays, [40_000, 0]);
assert.deepEqual(results.lost_off_grid.baseline.remoteDelays, [0, 149_498]);
assert.equal(results.idle_no_ws.baseline.pulls, 120);
assert.equal(results.idle_no_ws.adaptive.pollCallbacks, 120);
assert(results.outage_return.baseline.remoteDelays.includes(300_000));
assert(results.outage_no_ws.baseline.failedPolls > 0);
assert(results.outage_return.baseline.reconnectAttempts > 0);
assert.deepEqual(results.edits_ws.baseline.publishTimes, [7000, 7850, 9250]);
assert.equal(results.outage_return.baseline.failedPolls, 20);
const report = { kind: 'virtual-time-model', codeReference: '85fbcba', durationMs: END,
    actualCode: 'plugin/src/max-latency-coalescer.ts', model: 'polling, connection, network, server and events; zero operation duration',
    scope: 'foreground only; initial pull and WS ready at t=0; mobile, 30s interval, presence on, auto sync on',
    adaptive: 'replace polling interval with a one-shot at the next equivalent polling grid point; rearm on WS state and successful pulls',
    excludes: ['startup', 'background timer throttling', 'disk', 'actual HTTP request count', 'concurrent work', 'silent socket transport failure', 'transport timeouts', 'durable disk writes', 'actual battery or radio cost'], results };

// Separate thought experiment: one confirmed outage, with dirty local work and
// one unseen remote version. No production transport or retry code is changed.
async function outageComparison({ coordinated, keepPollDeadline = false, signal, restoreAt }) {
    const clock = new Clock(), start = 300_000, edits = [350_000, 350_400, 351_000], remoteAt = 600_000;
    const attempts = Object.fromEntries(['poll', 'reconnect', 'push', 'probe'].map(kind => [kind, { failed: 0, succeeded: 0 }]));
    let online = false, connected = false, dirty = 0, publishedEdits = 0, seen = false, detectedAt, publishedAt, remoteAtClient;
    let reconnectToken = 0, probeToken = 0, reconnectDelay = 1000, probeDelay = 2000;
    const done = () => publishedAt !== undefined && seen && connected;
    const request = kind => {
        attempts[kind][online ? 'succeeded' : 'failed']++;
        if (online && detectedAt === undefined) detectedAt = clock.nowMs;
        return online;
    };
    const coalescer = new MaxLatencyCoalescer({ quietMs: 750, maxLatencyMs: 2000, timers: clock.timers,
        run: () => { if (!dirty || done() || (coordinated && !online)) return;
            if (request('push')) { publishedEdits += dirty; dirty = 0; publishedAt = clock.nowMs; } }, onError: e => { throw e; } });
    function pull() {
        if (done() || !request('poll')) { if (!coordinated && dirty) coalescer.trigger(); return; }
        if (clock.nowMs >= remoteAt && !seen) { seen = true; remoteAtClient = clock.nowMs; }
        if (dirty) coalescer.trigger();
    }
    function reconnect(token) {
        if (done() || token !== reconnectToken || connected) return;
        if (request('reconnect')) { connected = true; return; }
        const delay = reconnectDelay; reconnectDelay = Math.min(60_000, reconnectDelay * 2);
        clock.at(clock.nowMs + delay, () => reconnect(token));
    }
    function probe(token) {
        if (done() || token !== probeToken) return;
        if (request('probe')) {
            // One successful probe replaces this wake's ordinary poll; the
            // actual reconnect and queued push are still counted separately.
            if (clock.nowMs >= remoteAt && !seen) { seen = true; remoteAtClient = clock.nowMs; }
            reconnect(++reconnectToken); if (dirty) coalescer.trigger();
        } else {
            const delay = probeDelay; probeDelay = Math.min(60_000, probeDelay * 2);
            // The alternative never skips the next original 30 s safety check.
            const nextPoll = (Math.floor(clock.nowMs / I) + 1) * I;
            clock.at(Math.min(clock.nowMs + delay, keepPollDeadline ? nextPoll : Infinity), () => probe(token));
        }
    }
    function poll() { if (done()) return; pull(); clock.at(clock.nowMs + I, poll); }
    clock.at(start, () => {
        if (coordinated) { const token = ++probeToken; clock.at(clock.nowMs + 1000, () => probe(token)); }
        else { clock.at(start, poll); const token = ++reconnectToken;
            clock.at(start + reconnectDelay, () => reconnect(token)); reconnectDelay *= 2; }
    });
    for (const t of edits) clock.at(t, () => { dirty++; coalescer.trigger(); }, 0);
    clock.at(restoreAt, () => {
        online = true;
        if (!signal) return;
        if (coordinated) probe(++probeToken);
        else { pull(); reconnect(++reconnectToken); }
    }, 0);
    await clock.run(restoreAt + 120_000); coalescer.close();
    assert(done() && dirty === 0 && publishedEdits === edits.length && detectedAt >= restoreAt &&
        publishedAt >= restoreAt && remoteAtClient >= restoreAt);
    return { attempts, totalAttempts: Object.values(attempts).reduce((sum, item) => sum + item.failed + item.succeeded, 0),
        detectionAfterRestoreMs: detectedAt - restoreAt, remoteAfterRestoreMs: remoteAtClient - restoreAt,
        localAfterRestoreMs: publishedAt - restoreAt, localAfterLastEditMs: publishedAt - edits.at(-1),
        localEditEvents: edits.length, editEventsCoveredByFinalPush: publishedEdits, pendingEdits: dirty };
}
const outageBackoff = [];
// Sweep a full minute so an edit retry already scheduled before restoration can win.
for (let restoreAt = 900_000; restoreAt < 960_000; restoreAt += 250) for (const signal of [false, true]) {
    const baseline = await outageComparison({ coordinated: false, signal, restoreAt });
    const coordinated = await outageComparison({ coordinated: true, signal, restoreAt });
    const capped = await outageComparison({ coordinated: true, keepPollDeadline: true, signal, restoreAt });
    assert(capped.totalAttempts * 2 <= baseline.totalAttempts);
    assert(capped.remoteAfterRestoreMs <= baseline.remoteAfterRestoreMs);
    assert(capped.localAfterRestoreMs <= I + 750);
    assert(coordinated.totalAttempts < baseline.totalAttempts, `backoff did not reduce attempts: ${restoreAt}/${signal}`);
    if (restoreAt === 900_000 && !signal) {
        assert.deepEqual([baseline.attempts.poll.failed, baseline.attempts.reconnect.failed, baseline.attempts.push.failed], [20, 14, 19]);
        assert.equal(baseline.attempts.poll.failed, results.outage_return.baseline.failedPolls);
    }
    if (signal) {
        assert.equal(coordinated.detectionAfterRestoreMs, 0);
        assert.equal(capped.detectionAfterRestoreMs, 0);
    }
    outageBackoff.push({ restoreAtMs: restoreAt, externalSignal: signal, baseline, coordinated, capped });
}
assert(outageBackoff.some(({ capped, baseline }) => capped.localAfterRestoreMs > baseline.localAfterRestoreMs));
report.outage = { kind: 'virtual-confirmed-outage-comparison', model: 'one shared probe, 1s doubling to 60s, capped variant also honors the original 30s poll grid; zero request duration',
    assumptions: ['WS disconnect confirms network loss at 300s', 'remote version at 600s; three edits to one local note at 350s, 350.4s, 351s',
        'successful probe observes remote version; reconnect and 750ms quiet push follow',
        'when present, external signal arrives exactly on restoration; no jitter, host delay, HTTP, energy, or background suspension'], outageBackoff };
console.log(JSON.stringify(report));
