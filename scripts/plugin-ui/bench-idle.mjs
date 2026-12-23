// Real production bundle with the synthetic mobile host and isolated loopback
// server. Reports aggregates only; this does not measure OS wakeups or energy.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { networkInterfaces } from "node:os";
import { dirname, isAbsolute, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { createNativeRootIO } from "../../plugin/scripts/lib/native-root-io.mjs";
import { startNativeRootServer } from "../../plugin/scripts/lib/native-root-server.mjs";

const here = dirname(fileURLToPath(import.meta.url));
const repository = resolve(here, "../..");
const require = createRequire(import.meta.url);
const verifyIdle = process.argv.at(-1) === "--verify-idle";
const verifyResume = ["--verify-resume", "--verify-resume-poll"].includes(process.argv.at(-1));
const singleResume = process.argv.at(-1) === "--resume-once";
const resumeKind = singleResume || process.argv.at(-1) === "--verify-resume-poll" ? "--resume-poll" :
    process.argv.at(-1) === "--verify-resume" ? "--resume" :
    ["--resume", "--resume-poll"].includes(process.argv.at(-1)) ? process.argv.at(-1) : null;
const withResume = !!resumeKind;
const positional = process.argv.slice(2, withResume || verifyIdle ? -1 : undefined);
const [binary, chromiumPath, bundleRoot, mode = "default", secondsText = "185", webkitExec] = positional;
const seconds = Number(secondsText);
let stage = "arguments", server, browser, context, page, directory, recording = false, blocked = 0, pageErrors = 0;
let report = null, hiddenPartial = null, idlePartial = null, cleanupFailed = false;
const requests = {}, responses = {}, bodySizes = {}, sizeTasks = [];
const sockets = { realtime: { opened: 0, closed: 0, sent: 0, received: 0 },
    data: { opened: 0, closed: 0, sent: 0, received: 0 } };
const increment = (record, key) => { record[key] = (record[key] ?? 0) + 1; };
function routeClass(path) {
    if (path === "/health") return "health";
    if (path === "/api/v1/capabilities") return "capabilities";
    if (path === "/api/v1/ws-ticket") return "ws-ticket";
    if (path === "/api/v1/bulk/check") return "bulk-check";
    if (path === "/api/v1/content/check") return "content-check";
    if (path === "/api/v1/chunks/check") return "chunks-check";
    if (path === "/api/v1/content/manifests/check") return "manifests-check";
    if (path === "/api/v1/content/chunks/check") return "content-chunks-check";
    if (path.startsWith("/api/v1/diff-page/")) return "diff-page";
    if (path.startsWith("/api/v1/root/")) return "root";
    if (path.startsWith("/api/v1/root-outcome/")) return "root-outcome";
    return path.startsWith("/api/v1/") ? "other-api" : "other";
}
function ioSummary(partition) {
    const operations = Object.fromEntries(Object.entries(partition.operations)
        .filter(([, value]) => value.calls).map(([name, value]) => [name, value.calls]));
    return { calls: partition.calls, failed: partition.failed, readBytes: partition.readBytes,
        writeBytes: partition.writeBytes, operations };
}
try {
    assert(positional.length >= 3 && positional.length <= 6);
    assert([binary, chromiumPath, bundleRoot].every(value => typeof value === "string" && isAbsolute(value)));
    assert(["default", "no-presence", "no-ws", "detached", "detached-events"].includes(mode));
    if (verifyIdle) assert((mode === "default" || mode === "no-ws") && seconds === 185);
    if (singleResume || verifyResume) assert((mode === "default" || mode === "no-ws") && seconds === 1);
    assert(Number.isInteger(seconds) && seconds >= 1 && seconds <= 900);
    assert(webkitExec === undefined || isAbsolute(webkitExec));
    if (webkitExec) {
        const interfaces = Object.values(networkInterfaces()).flat();
        assert(interfaces.length && interfaces.every(address => address?.internal));
    }
    const engine = webkitExec ? require(chromiumPath).webkit : require(chromiumPath).chromium;
    const bundle = await readFile(join(bundleRoot, "plugin/main.js"), "utf8");
    const manifest = JSON.parse(await readFile(join(bundleRoot, "plugin/manifest.json"), "utf8"));
    const host = await readFile(join(here, "production-host.mjs"), "utf8");
    const shim = await readFile(join(here, "obsidian.mjs"), "utf8");
    const dom = await readFile(join(repository, "docs/audit-1.13.1/fixture/obsidian.js"), "utf8");
    stage = "fixture";
    directory = await mkdtemp("/tmp/obsetync-native-root-");
    const io = await createNativeRootIO(directory);
    server = await startNativeRootServer({ binaryPath: binary });
    stage = "browser";
    browser = await engine.launch(webkitExec ? { headless: true, executablePath: webkitExec } : {
        headless: true, args: ["--disable-background-networking",
            "--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1, EXCLUDE localhost"] });
    context = await browser.newContext({ viewport: { width: 390, height: 844 }, ...(webkitExec ? {} : { isMobile: true }) });
    await context.route("**/*", async route => {
        const request = route.request(), url = new URL(request.url());
        if (url.origin === server.syncUrl && url.protocol === "blob:") return route.continue();
        if (url.origin !== server.syncUrl || url.username || url.password || url.search || url.hash) {
            blocked++; return route.abort();
        }
        const asset = url.pathname === "/production-host.mjs" ? host : url.pathname === "/fixture-obsidian.mjs" ? shim :
            url.pathname === "/docs/audit-1.13.1/fixture/obsidian.js" ? dom : null;
        if (asset !== null && request.method() === "GET") return route.fulfill({ contentType: "text/javascript", body: asset });
        if (url.pathname === "/health" || url.pathname.startsWith("/api/v1/")) {
            if (recording) increment(requests, routeClass(url.pathname));
            return route.continue();
        }
        blocked++; return route.abort();
    });
    page = await context.newPage();
    page.on("pageerror", () => { pageErrors++; });
    page.on("requestfinished", request => {
        if (!recording) return;
        const url = new URL(request.url());
        if (url.origin !== server.syncUrl) return;
        const kind = routeClass(url.pathname);
        const task = Promise.resolve().then(() => request.sizes()).then(sizes => {
            const item = bodySizes[kind] ??= { requests: 0, requestBytes: 0, responseBytes: 0, unknown: 0 };
            item.requests++;
            if (sizes.requestBodySize < 0 || sizes.responseBodySize < 0) item.unknown++;
            else { item.requestBytes += sizes.requestBodySize; item.responseBytes += sizes.responseBodySize; }
        }).catch(() => {
            const item = bodySizes[kind] ??= { requests: 0, requestBytes: 0, responseBytes: 0, unknown: 0 };
            item.unknown++;
        });
        sizeTasks.push(task);
    });
    page.on("response", response => {
        if (!recording) return;
        const url = new URL(response.url());
        if (url.origin === server.syncUrl) increment(responses, `${routeClass(url.pathname)}:${Math.floor(response.status() / 100)}xx`);
    });
    page.on("websocket", ws => {
        const path = new URL(ws.url()).pathname;
        const group = path === "/api/v1/ws" ? "realtime" : path === "/api/v1/ws-data" ? "data" : null;
        if (!group) { blocked++; return; }
        if (recording) sockets[group].opened++;
        ws.on("framesent", () => { if (recording) sockets[group].sent++; });
        ws.on("framereceived", () => { if (recording) sockets[group].received++; });
        ws.on("close", () => { if (recording) sockets[group].closed++; });
    });
    await page.exposeFunction("__fixtureIO", async (op, input) => {
        try {
            assert(["exists", "stat", "mkdir", "read", "write", "readBinary", "writeBinary", "appendBinary", "rename", "copy", "remove", "list"].includes(op));
            const values = [...input];
            if (op === "writeBinary" || op === "appendBinary") {
                const bytes = Buffer.from(values[1], "base64");
                values[1] = bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
            }
            const value = await io.adapter[op](...values);
            return { ok: true, value: op === "readBinary" ? Buffer.from(value).toString("base64") : value ?? null };
        } catch (error) {
            return { ok: false, code: ["ENOENT", "EEXIST", "EISDIR", "ENOTDIR", "EACCES", "EINVAL"].includes(error?.code) ? error.code : "EIO" };
        }
    });
    await page.goto(server.syncUrl + "/health");
    await page.setContent('<!doctype html><meta charset="utf-8"><main></main><script type="module" src="/production-host.mjs"></script>');
    await page.waitForFunction(() => document.documentElement.dataset.hostReady === "1", null, { timeout: 10000 });
    await page.evaluate(() => {
        const native = window.setInterval;
        const data = window.__idleTimer = { enabled: false, registered: {}, fired: {}, statusTimerChanges: 0 };
        window.setInterval = function(fn, ms, ...args) {
            const delay = Number.isFinite(Number(ms)) ? String(ms) : "other";
            const source = typeof fn === "function" ? Function.prototype.toString.call(fn) : "";
            const kind = source.includes("lastPullDoneMs") || source.includes("requestMobilePull") ? "poll" : source.includes("sendSealed") ? "ping" :
                source.includes("advertisePresence") ? "presence" : source.includes("renderStatusBar") ? "status" : "other";
            const key = `${kind}:${delay}`;
            data.registered[key] = (data.registered[key] ?? 0) + 1;
            return native.call(this, function(...inner) {
                if (data.enabled) data.fired[key] = (data.fired[key] ?? 0) + 1;
                const watch = data.enabled && kind === "status";
                const before = watch ? window.plugin?.statusBarEl?.textContent : undefined;
                try { return fn.apply(this, inner); }
                finally {
                    if (watch && before !== window.plugin?.statusBarEl?.textContent) data.statusTimerChanges++;
                }
            }, ms, ...args);
        };
    });
    await page.addScriptTag({ content: bundle });
    await page.evaluate(version => {
        const { app, files } = window.__fixture;
        app.workspace.getActiveFile = () => files.get("Synthetic.md") ?? null;
        return window.__fixture.start(version);
    }, manifest.version);
    await page.evaluate(async ({ origin, mode }) => {
        Object.assign(window.plugin.settings, { serverUrl: origin, serverUrlPolicy: 1, vaultId: "idle-synthetic",
            deviceName: "idle-device", realtimeWs: mode !== "no-ws", sharePresence: mode !== "no-presence", autoSync: true });
        await window.plugin.saveSettings();
        await window.__fixture.seed();
    }, { origin: server.syncUrl, mode });
    stage = "enrollment";
    const code = await server.issueCode("idle-device");
    await page.evaluate(code => window.plugin.enroll(code, true), code);
    await page.evaluate(async () => { const plan = await window.plugin.reviewFirstSync(); await window.plugin.reviewFirstSync(plan); });
    await page.waitForFunction(() => !!window.plugin.syncEngine && !window.plugin.settings.firstSyncPending, null, { timeout: 20000 });
    await page.evaluate(() => window.plugin.syncNow());
    await page.waitForFunction(() => {
        const e = window.plugin?.syncEngine;
        return e && !e.isBusy() && e.getPendingChangeCount() === 0 && window.plugin.journal?.unsyncedCount() === 0;
    }, null, { timeout: 30000 });
    if (!await page.evaluate(() => window.plugin.syncEngine.hasConfirmedMatch())) await page.evaluate(() => window.plugin.syncNow());
    await page.waitForFunction(requireWs => {
        const e = window.plugin?.syncEngine;
        return e && !e.isBusy() && e.hasConfirmedMatch() && (!requireWs || e.wsChannel?.isConnected()) &&
            e.getPendingChangeCount() === 0 && window.plugin.journal?.unsyncedCount() === 0;
    }, mode !== "no-ws", { timeout: 30000 });
    const detached = mode === "detached" || mode === "detached-events";
    if (detached) {
        stage = "detached-warmup";
        await page.waitForFunction(() => {
            const p = window.plugin, e = p.syncEngine;
            return e && !e.isBusy() && e.hasConfirmedMatch() && p.activityStatus() === "sync ✓";
        }, null, { timeout: 15000 });
        await page.evaluate(mode => {
            const p = window.plugin;
            window.__idleActivityBefore = p.activityStatus();
            p.statusBarEl?.remove();
            p.statusBarEl = null;
            if (mode === "detached-events") {
                window.clearInterval(p.statusRefreshTimer);
                p.statusRefreshTimer = null;
            }
        }, mode);
    }
    stage = "instrument";
    const setup = await page.evaluate(requireWs => {
        const p = window.plugin, e = p.syncEngine, c = e.wsChannel;
        if (typeof e.pullRemote !== "function" || (requireWs && (!c?.session || typeof c.sendSealed !== "function" || typeof c.session.open !== "function"))) throw Error("instrumentation unavailable");
        const m = window.__idleMetrics = { statusRenders: 0, statusChanges: 0, hostLocalSaves: 0, pluginDataSaves: 0, pulls: 0, sent: {}, received: {}, unknownSent: 0, unknownReceived: 0 };
        const render = p.renderStatusBar.bind(p); p.renderStatusBar = (...args) => {
            m.statusRenders++; const before = p.statusBarEl?.textContent;
            const result = render(...args); if (before !== p.statusBarEl?.textContent) m.statusChanges++;
            return result;
        };
        const localSave = p.app.saveLocalStorage.bind(p.app); p.app.saveLocalStorage = (...args) => { m.hostLocalSaves++; return localSave(...args); };
        const dataSave = p.saveData.bind(p); p.saveData = (...args) => { m.pluginDataSaves++; return dataSave(...args); };
        const pull = e.pullRemote.bind(e); e.pullRemote = (...args) => { m.pulls++; return pull(...args); };
        if (requireWs) {
            const send = c.sendSealed.bind(c); c.sendSealed = frame => { const t = frame?.t;
                if (["ping", "presence", "sub"].includes(t)) m.sent[t] = (m.sent[t] ?? 0) + 1; else m.unknownSent++;
                return send(frame); };
            const open = c.session.open.bind(c.session); c.session.open = async (...args) => {
                const data = await open(...args);
                try { const t = JSON.parse(data)?.t;
                    if (["ready", "pong", "root", "presence", "bye"].includes(t)) m.received[t] = (m.received[t] ?? 0) + 1; else m.unknownReceived++;
                } catch { m.unknownReceived++; }
                return data;
            };
        }
        window.__idleTimer.enabled = true;
        return { visible: document.visibilityState, focused: document.hasFocus(), mobile: !window.process,
            activeFile: !!window.__fixture.app.workspace.getActiveFile(), auto: p.settings.autoSync,
            realtime: p.settings.realtimeWs, presence: p.settings.sharePresence,
            intervalMs: p.settings.syncIntervalMs, ws: c?.getState() ?? "off", timers: { ...window.__idleTimer.registered } };
    }, mode !== "no-ws");
    assert(setup.visible === "visible" && setup.focused && setup.mobile && setup.activeFile && setup.auto);
    assert.equal(setup.realtime, mode !== "no-ws");
    assert.equal(setup.presence, mode !== "no-presence");
    io.resetCounters(); recording = true;
    stage = "measurement";
    const start = performance.now();
    await new Promise(resolve => setTimeout(resolve, seconds * 1000));
    recording = false;
    const elapsedMs = Math.round(performance.now() - start);
    const measured = await page.evaluate(() => {
        const e = window.plugin.syncEngine;
        return { counts: window.__idleMetrics, timerFired: window.__idleTimer.fired,
            statusTimerChanges: window.__idleTimer.statusTimerChanges,
            visible: document.visibilityState, focused: document.hasFocus(), state: e.getState(),
            confirmed: e.hasConfirmedMatch(), pending: e.getPendingChangeCount(),
            journal: window.plugin.journal.unsyncedCount(), ws: e.wsChannel?.getState() ?? "off", error: !!e.getLastError() };
    });
    const activity = detached ? await page.evaluate(() => {
        const p = window.plugin, before = window.__idleActivityBefore, after = p.activityStatus();
        return { unchanged: before === after, beforeConfirmed: before === "sync ✓",
            afterConfirmed: after === "sync ✓" && p.syncEngine.hasConfirmedMatch() };
    }) : undefined;
    const disk = io.snapshot();
    stage = "assertions";
    assert.equal(measured.visible, "visible"); assert(measured.focused);
    assert.equal(measured.state, "idle"); assert(measured.confirmed && !measured.pending && !measured.journal && !measured.error);
    assert.equal(measured.ws, mode === "no-ws" ? "off" : "connected");
    if (detached) {
        assert(activity?.beforeConfirmed && activity?.afterConfirmed);
        if (mode === "detached-events") assert.equal(measured.timerFired["status:1000"] ?? 0, 0);
        if (seconds === 185) {
            assert.equal(measured.counts.pulls, 1);
            assert.equal(requests["diff-page"], 1); assert.equal(requests.root, 1);
        }
    }
    assert.equal(blocked, 0); assert.equal(pageErrors, 0);
    assert.equal(sockets.realtime.opened, 0); assert.equal(sockets.realtime.closed, 0);
    assert(Object.keys(responses).every(key => key.endsWith(":2xx")));
    for (const part of [disk.vaultSource, disk.mixed]) {
        assert.equal(part.writeBytes, 0);
        for (const op of ["write", "writeBinary", "appendBinary", "rename", "remove", "copy"]) assert.equal(part.operations[op].calls, 0);
    }
    if (verifyIdle) {
        stage = "verify-stock-idle";
        idlePartial = structuredClone({ measured, requests, responses,
            io: { clientState: ioSummary(disk.clientState), vaultSource: ioSummary(disk.vaultSource), mixed: ioSummary(disk.mixed) } });
        const polls = measured.counts.pulls;
        assert(polls > 0);
        assert.equal(requests["diff-page"] ?? 0, polls);
        assert.equal(requests.root ?? 0, 0);
        assert.equal(sockets.data.opened, 0);
        assert.equal(sockets.data.closed, 0);
        for (const [kind, count] of Object.entries(requests)) {
            if (!["diff-page", "capabilities"].includes(kind)) assert.equal(count, 0, kind);
        }
        assert.equal(disk.clientState.writeBytes, 0);
        for (const op of ["write", "writeBinary", "appendBinary", "rename", "remove", "copy"])
            assert.equal(disk.clientState.operations[op].calls, 0, op);
        assert.equal(measured.timerFired["status:1000"] ?? 0, 0);
        assert.equal(measured.statusTimerChanges, 0);
    }
    report = { schema: 1, mode, elapsedMs, bundleSha256: createHash("sha256").update(bundle).digest("hex"),
        browserEngine: webkitExec ? "webkit" : "chromium", browserVersion: browser.version(), setup, measured,
        ...(activity ? { activity } : {}), http: { requests, responses }, sockets,
        io: { clientState: ioSummary(disk.clientState), vaultSource: ioSummary(disk.vaultSource), mixed: ioSummary(disk.mixed) },
        blocked, pageErrors, limitations: ["headless browser mobile host; no physical battery or OS wakeups",
            "settings persistence is in-memory", "active file comes from the synthetic host shim",
            "WS semantic counters cover the established session, not a later reconnect",
            "no-ws disables realtime notifications, not the independent WS data lane"] };
    await Promise.allSettled(sizeTasks.splice(0));
    if (withResume) {
        report = structuredClone(report);
        const resetPhase = async () => {
            for (const object of [requests, responses, bodySizes]) for (const key of Object.keys(object)) delete object[key];
            for (const group of Object.values(sockets)) for (const key of Object.keys(group)) group[key] = 0;
            io.resetCounters();
            await page.evaluate(() => { window.__resumeCounts = { lifecycle: 0, force: 0, forceResume: 0,
                forceManual: 0, forceInner: 0, forceInnerBusy: 0, pullInner: 0, pullInnerBusy: 0,
                reconcile: 0, reconcileInner: 0, reconcileInnerBusy: 0, checkContent: 0, checkChunks: 0,
                checkManifests: 0, checkContentChunks: 0 };
                if (window.__resumePollMode) {
                    window.__idleTimer.fired = {}; window.__idleTimer.statusTimerChanges = 0;
                    for (const [key, value] of Object.entries(window.__idleMetrics)) {
                        if (typeof value === "number") window.__idleMetrics[key] = 0;
                        else for (const nested of Object.keys(value)) delete value[nested];
                    }
                }
            });
        };
        await page.evaluate(() => {
            const e = window.plugin.syncEngine, api = window.plugin.api;
            const hook = (object, name, cb) => {
                if (typeof object[name] !== "function") throw Error("resume instrumentation unavailable");
                const original = object[name];
                object[name] = function(...args) { cb(...args); return original.apply(this, args); };
            };
            hook(e, "resumeMobileLifecycle", () => window.__resumeCounts.lifecycle++);
            hook(e, "forceSync", reason => { const m = window.__resumeCounts; m.force++;
                if (reason === "resume") m.forceResume++; else if (reason === "manual" || reason === undefined) m.forceManual++; });
            hook(e, "forceSyncInner", () => { const m = window.__resumeCounts; m.forceInner++; if (e.syncing) m.forceInnerBusy++; });
            hook(e, "pullRemoteInner", () => { const m = window.__resumeCounts; m.pullInner++; if (e.syncing) m.pullInnerBusy++; });
            hook(e, "reconcileContent", () => window.__resumeCounts.reconcile++);
            hook(e, "reconcileContentInner", () => { const m = window.__resumeCounts; m.reconcileInner++; if (e.syncing) m.reconcileInnerBusy++; });
            for (const method of ["checkContent", "checkChunks", "checkManifests", "checkContentChunks"]) {
                hook(api, method, () => window.__resumeCounts[method]++);
            }
        });
        const quiet = async () => {
            await page.waitForTimeout(1000);
            await page.waitForFunction(requireWs => {
                const e = window.plugin.syncEngine;
                const idle = !e.isBusy() && !e.lifecycleResume && !e.getPendingChangeCount() &&
                    !window.plugin.journal.unsyncedCount() && (!requireWs || e.wsChannel?.isConnected());
                if (!idle) { window.__resumeQuietSince = 0; return false; }
                window.__resumeQuietSince ||= Date.now();
                return Date.now() - window.__resumeQuietSince >= 1500;
            }, mode !== "no-ws", { timeout: 20000 });
            await Promise.allSettled(sizeTasks.splice(0));
        };
        const readPhase = async () => {
            recording = false;
            const metrics = await page.evaluate(() => {
                const e = window.plugin.syncEngine;
                return { ...window.__resumeCounts, busy: e.isBusy(), pending: e.getPendingChangeCount(),
                    journal: window.plugin.journal.unsyncedCount(), confirmed: e.hasConfirmedMatch(),
                    error: !!e.getLastError(), ws: e.wsChannel?.getState() ?? "off" };
            });
            const current = io.snapshot();
            assert(metrics.confirmed && !metrics.pending && !metrics.journal && !metrics.error && !metrics.busy);
            assert.equal(blocked, 0); assert.equal(pageErrors, 0);
            assert(Object.keys(responses).every(key => key.endsWith(":2xx")));
            for (const part of [current.vaultSource, current.mixed]) {
                assert.equal(part.writeBytes, 0);
                for (const op of ["write", "writeBinary", "appendBinary", "rename", "remove", "copy"]) assert.equal(part.operations[op].calls, 0);
            }
            return structuredClone({ metrics, requests, responses, bodySizes, sockets,
                io: { clientState: ioSummary(current.clientState), vaultSource: ioSummary(current.vaultSource), mixed: ioSummary(current.mixed) } });
        };
        if (resumeKind === "--resume-poll") await page.evaluate(() => { window.__resumePollMode = true; });
        if (verifyResume) await page.evaluate(() => {
            window.__priorRepair = window.plugin.syncEngine.lastRepairSummary;
        });
        if (singleResume) await page.evaluate(() => {
            const p = window.plugin, e = p.syncEngine, pull = e.pullRemote.bind(e);
            window.__priorRepair = e.lastRepairSummary;
            window.__joined = { hidden: 0, foreground: 0 };
            // Only a quiet fixture with one poll and no remote changes. Keep both
            // socket invalidations and let the existing resume cycle own the pull.
            e.pullRemote = (...args) => {
                if (args[0] !== false) {
                    if (p.visibilityGate.isPaused()) { window.__joined.hidden++; return Promise.resolve(); }
                    if (e.lifecycleResume) { window.__joined.foreground++; return Promise.resolve(); }
                }
                return pull(...args);
            };
        });
        stage = "synthetic-resume";
        await resetPhase();
        recording = true;
        await page.evaluate(() => {
            window.__resumeQuietSince = 0;
            window.dispatchEvent(new Event("pagehide"));
            if (!window.__resumePollMode) window.dispatchEvent(new Event("pageshow"));
        });
        if (resumeKind === "--resume-poll") {
            stage = "hidden-poll";
            const started = performance.now();
            await new Promise(resolve => setTimeout(resolve, 32000));
            const hidden = await page.evaluate(() => {
                const p = window.plugin, e = p.syncEngine;
                return { gatePaused: p.visibilityGate.isPaused(), syncing: e.syncing, busy: e.isBusy(),
                    lifecycleInFlight: !!e.lifecycleResume, pending: e.getPendingChangeCount(),
                    journal: p.journal.unsyncedCount(), confirmed: e.hasConfirmedMatch(),
                    visibility: document.visibilityState, ws: e.wsChannel?.getState() ?? "off",
                    timerFired: { ...window.__idleTimer.fired }, counts: structuredClone(window.__idleMetrics),
                    metrics: { ...window.__resumeCounts } };
            });
            recording = false;
            await Promise.allSettled(sizeTasks.splice(0));
            const current = io.snapshot();
            hiddenPartial = report.resumeHidden = structuredClone({ elapsedMs: Math.round(performance.now() - started),
                ...hidden, requests, responses, bodySizes, sockets,
                io: { clientState: ioSummary(current.clientState), vaultSource: ioSummary(current.vaultSource), mixed: ioSummary(current.mixed) },
                note: "synthetic pagehide; JS runs; events counted at phase boundary; document visibility is unchanged" });
            await resetPhase();
            recording = true;
            stage = "synthetic-resume";
        }
        if (resumeKind === "--resume-poll") await page.evaluate(() => window.dispatchEvent(new Event("pageshow")));
        await quiet();
        report.resume = await readPhase();
        if (resumeKind === "--resume-poll") report.resume.phase = await page.evaluate(() => ({
            timerFired: { ...window.__idleTimer.fired }, counts: structuredClone(window.__idleMetrics) }));
        assert(report.resume.metrics.lifecycle > 0);
        if (verifyResume) {
            stage = "verify-stock-resume";
            const checked = await page.evaluate(() => {
                const e = window.plugin.syncEngine, repair = e.lastRepairSummary;
                return repair !== window.__priorRepair && !!repair?.result &&
                    !repair.result.skipped && repair.result.deferred === 0 && !repair.incomplete && e.hasConfirmedMatch();
            });
            report.resume.completedReconcile = checked;
            assert(checked);
            for (const key of ["lifecycle", "forceResume", "forceInner", "pullInner", "reconcile", "reconcileInner", "checkContent", "checkChunks"])
                assert.equal(report.resume.metrics[key], 1, key);
            for (const key of ["forceInnerBusy", "pullInnerBusy", "reconcileInnerBusy"])
                assert.equal(report.resume.metrics[key], 0, key);
            assert.equal(report.resume.requests["diff-page"], 1);
            const realtime = mode === "no-ws" ? 0 : 1;
            assert.equal(report.resume.sockets.realtime.opened, realtime);
            assert.equal(report.resume.sockets.data.opened, 1);
            assert.equal(report.resume.requests["ws-ticket"], realtime + 1);
            if (resumeKind === "--resume-poll") {
                assert(report.resumeHidden.gatePaused);
                assert.equal(report.resumeHidden.sockets.realtime.opened, 0);
                assert.equal(report.resumeHidden.sockets.data.opened, 0);
                assert.equal(report.resumeHidden.timerFired["poll:30000"], 1);
                assert.equal(report.resumeHidden.metrics.pullInner, 0);
                assert.deepEqual(report.resumeHidden.requests, {});
                assert.equal(report.resumeHidden.io.clientState.writeBytes, 0);
            }
        }
        if (singleResume) {
            stage = "single-resume";
            report.joined = await page.evaluate(() => {
                const repair = window.plugin.syncEngine.lastRepairSummary;
                return { ...window.__joined, checked: repair !== window.__priorRepair && repair?.result?.deferred === 0 && !repair.incomplete };
            });
            assert.deepEqual(report.joined, { hidden: Number(mode === "no-ws"), foreground: Number(mode === "default"), checked: true });
            assert.equal(report.resumeHidden.timerFired["poll:30000"], 1);
            assert.equal(report.resumeHidden.io.clientState.writeBytes, 0);
            assert.deepEqual(report.resumeHidden.requests, {});
            for (const key of ["lifecycle", "forceResume", "pullInner", "checkContent", "checkChunks"])
                assert.equal(report.resume.metrics[key], 1);
            for (const key of ["diff-page", "root"]) assert.equal(report.resume.requests[key], 1);
        }
        report.resume.note = "synthetic pagehide/pageshow without real sleep; not iOS lifecycle scheduling";
        if ((resumeKind === "--resume-poll" || mode !== "no-ws") && report.resume.metrics.checkContent === 0) {
            stage = "manual-control";
            await resetPhase();
            recording = true;
            await page.evaluate(() => { window.__resumeQuietSince = 0; });
            await page.evaluate(() => window.plugin.syncNow());
            await quiet();
            report.manualControl = await readPhase();
            assert(report.manualControl.metrics.checkContent > 0);
        }
    }
} catch {
    report = { schema: 1, mode: ["default", "no-presence", "no-ws", "detached", "detached-events"].includes(mode) ? mode : "invalid", failedAt: stage, blocked, pageErrors, ...(hiddenPartial ? { resumeHidden: hiddenPartial } : {}), ...(idlePartial ? { idle: idlePartial } : {}), ...(verifyResume && report?.resume ? { resume: report.resume } : {}) };
    process.exitCode = 1;
} finally {
    try { await page?.evaluate(() => window.__fixture?.close()); } catch { cleanupFailed = true; }
    try { await context?.close(); } catch { cleanupFailed = true; }
    try { await browser?.close(); } catch { cleanupFailed = true; }
    try { await server?.close(); } catch { cleanupFailed = true; }
    try { if (directory) await rm(directory, { recursive: true, force: true }); } catch { cleanupFailed = true; }
    if (cleanupFailed) { report.cleanupFailed = true; process.exitCode = 1; }
    if (blocked || pageErrors) { report.safetyFailure = true; process.exitCode = 1; }
    console.log(JSON.stringify(report));
}
