// Optional real-bundle smoke test with a synthetic mobile host and private
// loopback server. See README.md for inputs and limits. Never prints transport
// errors or credentials. Nothing outside the owned fixture origins is allowed.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname, isAbsolute, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { longNotePath, noteBytes, shortNotePath } from "../../plugin/scripts/lib/synthetic-vault.mjs";
import { createNativeRootIO } from "../../plugin/scripts/lib/native-root-io.mjs";
import { startNativeRootServer } from "../../plugin/scripts/lib/native-root-server.mjs";

const here = dirname(fileURLToPath(import.meta.url));
const repository = resolve(here, "../..");
const require = createRequire(import.meta.url);
const args = process.argv.slice(2);
const fractional = args.includes("--fractional");
const soak = args.includes("--soak");
const typingRequested = args.includes("--typing");
const interrupt = args.includes("--interrupt");
const incoming = args.includes("--incoming");
const editIncoming = incoming && typingRequested;
const typing = typingRequested && !incoming;
const incomingEditText = "Local revision saved during first pull.\n";
const interruptedText = "Local revision saved before shutdown.\n";
const desktopFallback = args.includes("--desktop-fallback");
const probeFlag = args.find(arg => ["--measure-pull", "--measure-pull-128", "--measure-pull-ramp", "--measure-mobile"].includes(arg));
const sizes = [128, 1024, 10000, 33807];
const sampleSize = sizes.find(size => args.includes("--sample=" + size)) ?? 0;
const longSample = sampleSize === 33807 || sampleSize === 1024;
const sampleTimeout = sampleSize === 33807 ? 3600000 : sampleSize === 10000 ? 1200000 : sampleSize === 1024 ? 300000 : 60000;
const pullProbe = probeFlag ?? (incoming || sampleSize === 1024 ? "--measure-mobile" : undefined);
const target = incoming ? (longSample ? longNotePath : shortNotePath)(sampleSize - 1) : null;
const word = "abcde", typingSaves = 120;
const flags = [probeFlag, "--interrupt", "--incoming", "--fractional", "--soak", "--typing", "--desktop-fallback",
    ...sizes.map(size => "--sample=" + size)];
const modeArgs = args.filter(arg => !flags.includes(arg));
const [serverPath, chromiumPath, webkitPath, webkitExec, bundleRoot = repository] = modeArgs;
const results = [];
let stage = "arguments", server, cleanupFailed = false;

// Bound both the host bridge payload and concurrent directory operations.
async function sampleFiles(page, create) {
    const path = longSample ? longNotePath : shortNotePath;
    const decoder = new TextDecoder();
    const counts = await page.evaluate(() => window.__fixture.files.size);
    assert.equal(counts, create ? 0 : sampleSize + Number(typing));
    if (create) await page.evaluate(() => window.__fixture.vault.adapter.mkdir("notes"));
    for (let i = 0; i < sampleSize; i += 100) {
        const rows = Array.from({ length: Math.min(100, sampleSize - i) }, (_, offset) =>
            [path(i + offset), editIncoming && !create && i + offset === sampleSize - 1 ? incomingEditText :
                interrupt && !create && i + offset === 0 ? interruptedText : decoder.decode(noteBytes(i + offset))]);
        await page.evaluate(async ({ rows, create }) => {
            const { vault, files } = window.__fixture;
            if (create) await vault.adapter.mkdir(rows[0][0].split("/").slice(0, -1).join("/"));
            for (let j = 0; j < rows.length; j += 8) {
                await Promise.all(rows.slice(j, j + 8).map(async ([path, text]) => {
                    if (create) await vault.create(path, text);
                    else if (!files.has(path) || await vault.adapter.read(path) !== text) throw Error("Sample mismatch");
                }));
            }
        }, { rows, create });
    }
}

async function approveSample(page) {
    const plan = await page.evaluate(async () => {
        const engine = window.plugin.syncEngine;
        if (!engine.isBulkChangeReviewRequired()) throw Error("Missing first scan review");
        const review = window.__changes = await engine.reviewFullScan(() => window.plugin.syncEngine === engine);
        return { created: review.created, modified: review.modified, deleted: review.deleted,
            paths: review.components.map(row => row.path).sort() };
    });
    assert.deepEqual(plan, { created: sampleSize, modified: 0, deleted: 0,
        paths: Array.from({ length: sampleSize }, (_, i) => shortNotePath(i)) });
    await page.evaluate(() => window.plugin.syncEngine.confirmFullScan(window.__changes));
}

// Exercise the actual command, ItemView, search and row click. Only the host's
// file-open event counts as success, never a preview or a fulfilled click.
async function chooseIncoming(page) {
    const timeout = Math.min(sampleTimeout, 300000);
    try {
        await page.waitForFunction(() => !!window.__incoming?.release &&
            !!window.plugin.syncEngine?.incomingFiles?.(), null, { timeout });
        await page.evaluate(() => window.plugin._commands.get("incoming-files").callback());
        const panel = page.locator(".obsetync-incoming");
        const rows = panel.locator(".obsetync-incoming-row");
        await rows.first().waitFor({ timeout });
        assert.equal(await rows.count(), 40);
        assert(await page.evaluate(() => {
            const w = window.__fixture.app.workspace;
            return !w.leftSplit.collapsed && w.getLeavesOfType("obsetync-incoming").length === 1 &&
                w.getLeavesOfType("file-explorer").length === 1;
        }));
        if (editIncoming) {
            // Browse to the last page without a search or cached lookup.
            const next = panel.getByRole("button", { name: "Next", exact: true });
            for (let offset = 40; offset < sampleSize; offset += 40) await next.click();
        } else {
            await panel.getByRole("searchbox").fill(target.split("/").at(-1));
            await panel.getByRole("button", { name: "Search", exact: true }).click();
        }
        const row = rows.filter({ hasText: target });
        await row.waitFor({ timeout });
        assert.equal(await rows.count(), editIncoming ? 8 : 1);
        assert.equal(await row.locator(".obsetync-incoming-path").textContent(), target);
        assert.equal(await row.locator(".obsetync-incoming-availability").getAttribute("data-state"), "pending");
        await row.evaluate((button, path) => {
            const { app, files } = window.__fixture;
            const run = window.__incoming, metrics = window.__receive;
            button.addEventListener("click", () => { run.clicked = performance.now(); }, { once: true, capture: true });
            run.ref = app.workspace.on("file-open", file => {
                if (file.path !== path || app.workspace.getActiveFile() !== files.get(path)) return;
                metrics.clickToOpenMs = performance.now() - run.clicked;
                metrics.filesAtOpen = files.size;
                metrics.openedDuringPull = window.plugin.syncEngine.getState() === "pulling";
            });
        }, target);
        await row.click();
        await page.waitForFunction(() => window.plugin.syncEngine?.incomingFiles()?.pending() ||
            !document.querySelector(".obsetync-incoming-row:disabled"), null, { timeout });
        assert(await page.evaluate(async path => window.plugin.syncEngine.incomingFiles()?.pending() &&
            !window.__fixture.files.size && !await window.__fixture.vault.adapter.exists(path), target));
        await page.evaluate(() => window.__incoming.release());
        await page.waitForFunction(() => window.__receive.filesAtOpen ||
            !document.querySelector(".obsetync-incoming-row:disabled"), null, { timeout });
        const m = await page.evaluate(() => window.__receive);
        assert(m.openedDuringPull && m.filesAtOpen < sampleSize && m.clickToOpenMs > 0);
        assert(await page.evaluate(() => window.__fixture.app.workspace.leftSplit.collapsed));
        assert.equal(m.selectedCreateNumber, 1, "selection should preempt queued writes while the first download is in flight");
        assert.equal(await page.evaluate(path => window.__fixture.vault.adapter.read(path), target),
            new TextDecoder().decode(noteBytes(sampleSize - 1)));
        if (editIncoming) {
            assert(await page.evaluate(async ({ path, change, count }) => {
                const { files, vault } = window.__fixture;
                if (window.plugin.syncEngine.getState() !== "pulling") return false;
                await vault.modify(files.get(path), change);
                return window.plugin.syncEngine.getState() === "pulling" && files.size < count;
            }, { path: target, change: incomingEditText, count: sampleSize }));
        }
    } finally {
        await page.evaluate(() => {
            window.__incoming?.release();
            if (window.__incoming?.ref) window.__fixture.app.workspace.offref(window.__incoming.ref);
        });
    }
}

async function verifyIncomingRoot(page) {
    assert(await page.evaluate(edited => {
        const engine = window.plugin.syncEngine, approved = window.__review.root;
        const root = engine.getTreeRootHash();
        return !!approved && engine.hasConfirmedMatch() && (edited ? root !== approved : root === approved) &&
            engine.getTreeBaseRoot() === root && window.plugin.journal.unsyncedCount() === 0;
    }, editIncoming));
}

async function typeDuringPull(page, name) {
    await page.waitForFunction(() => window.__fixture.files.size > 0 &&
        window.plugin.syncEngine?.getState() === "pulling", null, { timeout: 60000 });
    await page.evaluate(() => window.__fixture.seed());
    const received = () => page.evaluate(() => window.__fixture.files.size - 1);
    const before = await received();
    await typeInEditor(page, name, "receiving");
    const after = await received();
    console.error(JSON.stringify({ engine: name, before, after }));
    assert(before > 0 && after > before && after < sampleSize);
    assert.equal(await page.evaluate(() => window.plugin.syncEngine.getState()), "pulling");
    assert.equal(await page.evaluate(() => window.__fixture.vault.adapter.read("Synthetic.md")), word.repeat(typingSaves));
}

async function verifyLostReceipt(writer, peer, settled, readNote) {
    const accepted = "Published before receipt\n", newer = "Newer local version held for review\n";
    await writer.evaluate(async text => {
        const p = window.plugin;
        p.settings.autoSync = false;
        p.syncEngine.setAutoSync(false);
        await p.saveSettings();
        await window.__fixture.edit(text);
    }, accepted);
    await writer.waitForFunction(() => {
        const e = window.plugin.syncEngine;
        return !e.isBusy() && e.getPendingChangeCount() === 1;
    }, null, { timeout: 12000 });
    const recovered = await writer.evaluate(async ({ accepted, newer }) => {
        const { api, syncEngine: e, settings, syncBase, wasm, journal } = window.plugin;
        const commit = api.commitRootOutcome, query = api.queryRootOutcome;
        const uncertain = () => e.hasPendingRootWork() && e.isBulkChangeReviewRequired() && !e.hasConfirmedMatch();
        const history = async () => (await api.getHistory(settings.vaultId)).length;
        const before = await history();
        const plan = await e.reviewFullScan(() => true);
        const offline = new Error("Offline during recovery");
        let commits = 0, queries = 0;
        api.commitRootOutcome = async (...args) => {
            if (++commits !== 1) throw Error("Duplicate commit");
            await commit.apply(api, args);
            await window.__fixture.edit(newer);
            throw new Error("Dropped successful response");
        };
        try {
            const rejected = await e.confirmFullScan(plan).then(() => false, err => /review again/i.test(err?.message));
            if (!rejected || commits !== 1 || !uncertain()) throw Error("Lost receipt was not held");

            api.queryRootOutcome = async () => { queries++; throw offline; };
            const held = await window.plugin.syncNow().then(() => false, err => err === offline);
            if (!held || queries !== 1 || !uncertain()) throw Error("Premature recovery");
            api.queryRootOutcome = query;
            await window.plugin.syncNow();
        } finally {
            api.queryRootOutcome = query;
            api.commitRootOutcome = commit;
        }
        return { commits, publications: await history() - before, pending: e.hasPendingRootWork(),
            review: e.isBulkChangeReviewRequired(), match: e.hasConfirmedMatch(), journal: journal.unsyncedCount(),
            base: syncBase.getHash("Synthetic.md") === wasm.wasm_hash(new TextEncoder().encode(accepted)),
            kept: await window.__fixture.vault.adapter.read("Synthetic.md") === newer };
    }, { accepted, newer });
    assert.deepEqual(recovered, { commits: 1, publications: 1, pending: false, review: true,
        match: false, journal: 1, base: true, kept: true });
    await peer.evaluate(() => window.plugin.syncNow());
    await settled(peer);
    assert.equal(await readNote(peer), accepted);
    await writer.evaluate(async () => {
        const e = window.plugin.syncEngine;
        const plan = await e.reviewFullScan(() => true);
        if (plan.created || plan.deleted || plan.modified !== 1 || plan.components[0]?.path !== "Synthetic.md")
            throw Error("Unexpected review");
        await e.confirmFullScan(plan);
    });
    for (const page of [writer, peer]) {
        await page.evaluate(() => window.plugin.syncNow());
        await settled(page);
        await page.evaluate(() => window.__fixture.restart());
        await page.evaluate(() => window.plugin.syncNow());
        await settled(page);
        assert.equal(await readNote(page), newer);
    }
}

async function typeInEditor(page, engine, phase) {
    await page.bringToFront();
    if (desktopFallback && phase !== "control") {
        const profile = await page.evaluate(() => {
            const plugin = window.plugin;
            const { family, profile } = plugin.resourceGovernor.snapshot();
            return { family, profile, worker: plugin.hashWorkerDiagnostic?.reason, hasPool: !!plugin.hashWorkers };
        });
        assert.equal(profile.family, "x86-desktop");
        assert.equal(profile.worker, "WORKER_THREADS_UNAVAILABLE");
        assert(!profile.hasPool);
        console.error(JSON.stringify(profile));
    }
    assert(await page.evaluate(() => {
        const editor = document.body.appendChild(document.createElement("textarea"));
        editor.className = "cm-editor";
        editor.focus();
        window.plugin.toggleTypingLatencyCapture();
        return window.plugin.typingLatencySnapshot().state === "running";
    }));
    for (let i = 0; i < typingSaves; i++) {
        await page.keyboard.type(word, { delay: 104 });
        await page.evaluate(() => window.__fixture.edit(document.querySelector("textarea.cm-editor").value));
    }
    await page.waitForTimeout(300);
    const sample = await page.evaluate(() => {
        window.plugin.toggleTypingLatencyCapture();
        return window.plugin.typingLatencySnapshot();
    });
    assert.equal(sample.stopReason, "manual");
    assert.equal(sample.samples + sample.discarded, word.length * typingSaves);
    assert(sample.qualificationEligible);
    const { samples, discarded, elapsedMs, p50Ms, p95Ms, p99Ms } = sample;
    console.error(JSON.stringify({ engine, phase, samples, discarded, elapsedMs, p50Ms, p95Ms, p99Ms }));
}

try {
    assert(!editIncoming || sampleSize === 128);
    assert(!longSample || (pullProbe === "--measure-mobile" && !typing));
    assert(!incoming || ((sampleSize === 128 || longSample) && pullProbe === "--measure-mobile" && !interrupt));
    assert(!interrupt || (sampleSize === 128 && !pullProbe));
    assert(!desktopFallback || typing);
    assert(!pullProbe || (sampleSize && !desktopFallback));
    assert(!soak || (!typing && !sampleSize));
    assert(!sampleSize || (!fractional && (!typing || sampleSize === 10000)));
    assert((modeArgs.length === 4 || modeArgs.length === 5) &&
        modeArgs.every(isAbsolute) && args.length === modeArgs.length +
        [soak, typingRequested, fractional, desktopFallback, sampleSize, probeFlag, interrupt, incoming].filter(Boolean).length);
    const chromium = require(chromiumPath).chromium;
    const engines = [["chromium", chromium]];
    if (!desktopFallback) engines.push(["webkit", require(webkitPath).webkit]);
    const bundle = await readFile(join(bundleRoot, "plugin/main.js"), "utf8");
    const manifest = JSON.parse(await readFile(join(bundleRoot, "plugin/manifest.json"), "utf8"));
    assert(typeof manifest.version === "string" && manifest.version.length > 0);
    const host = await readFile(join(here, "production-host.mjs"), "utf8");
    const sampleModule = longSample ? await readFile(join(repository, "plugin/scripts/lib/synthetic-vault.mjs"), "utf8") : null;
    const hostShim = await readFile(join(here, "obsidian.mjs"), "utf8");
    const domShim = await readFile(join(repository, "docs/audit-1.13.1/fixture/obsidian.js"), "utf8");
    const hash = createHash("sha256").update(bundle).digest("hex");
    stage = "server";
    server = await startNativeRootServer({ binaryPath: serverPath });

    for (const [name, engine] of engines) {
        let browser, currentStage = "browser";
        const clients = [], passed = [];
        let blocked = 0, requests = 0, wsDataSocketsWithFrames = 0, pageErrors = 0;
        try {
            browser = await engine.launch({ headless: true, ...(name === "webkit" ? { executablePath: webkitExec } : {}) });
            async function boot(page, state) {
                // A mocked top-level page can be classified as public and lose loopback WebSockets.
                await page.goto(server.syncUrl + "/health");
                if (desktopFallback) await page.evaluate(() => { window.__fixtureDesktop = true; });
                await page.setContent('<!doctype html><meta charset="utf-8"><main></main><script type="module" src="/production-host.mjs"></script>');
                await page.waitForFunction(() => document.documentElement.dataset.hostReady === "1", null, { timeout: 10000 });
                if (state) {
                    const paths = Array.from({ length: sampleSize }, (_, i) => shortNotePath(i));
                    assert.equal(await page.evaluate(([saved, paths]) => window.__fixture.restore(saved, paths), [state, paths]), 65);
                }
                await page.addScriptTag({ content: bundle });
                await page.evaluate(version => window.__fixture.start(version), manifest.version);
            }
            async function client(device) {
                // The existing adapter intentionally accepts only private /tmp roots.
                const directory = await mkdtemp("/tmp/obsetync-native-root-");
                const owner = { directory, context: null, page: null };
                clients.push(owner);
                owner.io = await createNativeRootIO(directory);
                const { adapter } = owner.io;
                owner.context = await browser.newContext(desktopFallback
                    ? { viewport: { width: 1280, height: 900 } }
                    : { viewport: { width: 390, height: 844 }, isMobile: name === "chromium" });
                await owner.context.route("**/*", async route => {
                    const request = route.request(), url = new URL(request.url());
                    if (url.origin !== server.syncUrl || url.username || url.password) { blocked++; return route.abort(); }
                    if (url.protocol === "blob:") return route.continue();
                    if (url.search || url.hash) { blocked++; return route.abort(); }
                    const asset = url.pathname === "/production-host.mjs" ? host :
                        url.pathname === "/synthetic-vault.mjs" ? sampleModule :
                        url.pathname === "/fixture-obsidian.mjs" ? hostShim :
                        url.pathname === "/docs/audit-1.13.1/fixture/obsidian.js" ? domShim : null;
                    if (asset !== null && request.method() === "GET") return route.fulfill({ contentType: "text/javascript", body: asset });
                    if (url.pathname === "/health" || url.pathname.startsWith("/api/v1/")) {
                        requests++;
                        if (owner.probe) owner.probe.http++;
                        return route.continue();
                    }
                    blocked++; return route.abort();
                });
                const page = owner.page = await owner.context.newPage();
                page.on("pageerror", () => pageErrors++);
                page.on("websocket", ws => {
                    if (new URL(ws.url()).pathname === "/api/v1/ws-data") {
                        ws.once("framereceived", () => wsDataSocketsWithFrames++);
                        if (pullProbe) {
                            ws.on("framesent", () => { if (owner.probe) owner.probe.wsOut++; });
                            ws.on("framereceived", () => { if (owner.probe) owner.probe.wsIn++; });
                        }
                    }
                });
                await page.exposeFunction("__fixtureIO", async (op, input) => {
                    try {
                        const allowed = ["exists", "stat", "mkdir", "read", "write", "readBinary", "writeBinary", "appendBinary", "rename", "copy", "remove", "list"];
                        assert(allowed.includes(op));
                        const values = [...input];
                        if (op === "writeBinary" || op === "appendBinary") {
                            const data = Buffer.from(values[1], "base64");
                            values[1] = data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength);
                        }
                        let result = await adapter[op](...values);
                        // Only the synthetic note is adjusted. Internal storage
                        // keeps the adapter's unmodified timestamps.
                        if (op === "stat" && values[0] === "Synthetic.md" && result) {
                            result = { ...result, mtime: Math.floor(result.mtime) + (fractional ? 0.125 : 0) };
                        }
                        return { ok: true, value: op === "readBinary" ? Buffer.from(result).toString("base64") : result ?? null };
                    } catch (error) {
                        const allowedCodes = ["ENOENT", "EEXIST", "EISDIR", "ENOTDIR", "EACCES", "EINVAL"];
                        return { ok: false, code: allowedCodes.includes(error?.code) ? error.code : "EIO" };
                    }
                });
                await boot(page);
                await page.evaluate(async ({ origin, device, vault }) => {
                    Object.assign(window.plugin.settings, { serverUrl: origin, serverUrlPolicy: 1,
                        vaultId: vault, deviceName: device, realtimeWs: false, sharePresence: false, autoSync: false });
                    await window.plugin.saveSettings();
                }, { origin: server.syncUrl, device, vault: "fixture-" + name });
                return owner;
            }
            async function enroll(owner, device) {
                const code = await server.issueCode(device);
                await owner.page.evaluate(code => window.plugin.enroll(code, true), code);
                assert(await owner.page.evaluate(() => window.plugin.settings.enrolled && window.plugin.settings.firstSyncPending && !window.plugin.syncEngine));
            }
            async function settled(page) {
                await page.waitForFunction(() => {
                    const engine = window.plugin?.syncEngine;
                    return engine && !engine.isBusy() && engine.getPendingChangeCount() === 0 &&
                        window.plugin.journal?.unsyncedCount() === 0;
                }, null, { timeout: sampleSize ? sampleTimeout : 12000 });
                // A just-published first root still needs a fresh pull to
                // confirm the server. Never infer confirmation from ACK alone.
                if (!await page.evaluate(() => window.plugin.syncEngine.hasConfirmedMatch())) {
                    await page.evaluate(() => window.plugin.syncNow());
                }
                await page.waitForFunction(() => {
                    const engine = window.plugin?.syncEngine;
                    return engine && !engine.isBusy() && engine.getPendingChangeCount() === 0 &&
                        window.plugin.journal?.unsyncedCount() === 0 && engine.hasConfirmedMatch();
                }, null, { timeout: sampleSize ? sampleTimeout : 12000 });
                assert(await page.evaluate(() => !window.plugin.syncEngine.getLastError()));
            }
            currentStage = "first profile";
            const first = await client(name + "first");
            const uploadFiles = longSample ? 0 : sampleSize;
            if (uploadFiles) await sampleFiles(first.page, true);
            await enroll(first, name + "first");
            const before = requests;
            await first.page.evaluate(() => window.plugin.syncNow());
            assert.equal(requests, before);
            await first.page.evaluate(() => window.__fixture.restart());
            assert(await first.page.evaluate(() => window.plugin.settings.enrolled && window.plugin.settings.firstSyncPending && !window.plugin.syncEngine));
            const afterRestart = requests;
            await first.page.evaluate(() => window.plugin.syncNow());
            assert.equal(requests, afterRestart); passed.push("pre-review gate and restart");
            currentStage = "review";
            const preview = await first.page.evaluate(async () => {
                window.__review = await window.plugin.reviewFirstSync();
                return { local: window.__review.localFiles, remote: window.__review.remoteFiles,
                    pending: window.plugin.settings.firstSyncPending, started: !!window.plugin.syncEngine };
            });
            assert.deepEqual(preview, { local: uploadFiles, remote: 0, pending: true, started: false });
            await first.page.evaluate(() => window.plugin.reviewFirstSync(window.__review));
            await first.page.waitForFunction(() => !!window.plugin.syncEngine && !window.plugin.settings.firstSyncPending, null, { timeout: 20000 });
            passed.push("review and start");
            currentStage = "upload";
            if (sampleSize === 10000) {
                currentStage = "review all initial paths";
                await approveSample(first.page);
                passed.push("approved exactly the expected additions");
                console.error(JSON.stringify({ engine: name, approved: sampleSize }));
            } else if (!sampleSize) {
                await first.page.evaluate(() => window.__fixture.seed());
                await first.page.waitForFunction(() => window.plugin.syncEngine.getPendingChangeCount() > 0, null, { timeout: 10000 });
            }
            currentStage = "confirm upload";
            let seeded = null;
            if (longSample) {
                // Both benchmarks publish the same dated snapshot before timing the receiver.
                currentStage = "publish long sample";
                seeded = await first.page.evaluate(async count => {
                    const { publishNotes } = await import("/synthetic-vault.mjs");
                    const { wasm, api, settings } = window.plugin;
                    return publishNotes(wasm, api, settings, count);
                }, sampleSize);
                assert.match(seeded, /^[0-9a-f]{64}$/);
                // Disabling automatic uploads does not stop the writer's pull timer.
                assert.equal(await first.page.evaluate(async () => {
                    await window.__fixture.close();
                    return window.__fixture.files.size;
                }), 0);
                await first.context.close();
                first.context = first.page = null;
                passed.push("seed writer closed before receive");
            } else {
                await first.page.evaluate(() => window.plugin.syncNow());
                await settled(first.page);
            }
            if (!sampleSize) {
                const remote = await first.page.evaluate(async () => {
                    const plugin = window.plugin, history = await plugin.api.getHistory(plugin.settings.vaultId);
                    const hash = plugin.wasm.wasm_hash(new TextEncoder().encode("Synthetic browser fixture\n"));
                    const data = await plugin.api.getObjectsOwned(0, [hash]);
                    try { return { count: history.find(row => row.current)?.total_files,
                        text: new TextDecoder().decode(data.objects.get(hash)) }; }
                    finally { data.release(); }
                });
                assert(remote.count === 1 && remote.text === "Synthetic browser fixture\n");
                passed.push("upload and server bytes");
            }
            if (sampleSize) console.error(JSON.stringify({ engine: name, published: sampleSize }));
            if (typing) {
                currentStage = "control keyboard";
                const control = await client(name + "control");
                await control.page.evaluate(() => window.__fixture.seed());
                await typeInEditor(control.page, name, "control");
                assert.equal(await control.page.evaluate(() => window.__fixture.vault.adapter.read("Synthetic.md")),
                    word.repeat(typingSaves));
            }
            currentStage = "second profile";
            const second = await client(name + "second");
            await enroll(second, name + "second");
            const secondPreview = await second.page.evaluate(async () => {
                window.__review = await window.plugin.reviewFirstSync();
                return { local: window.__review.localFiles, remote: window.__review.remoteFiles };
            });
            assert.deepEqual(secondPreview, { local: 0, remote: sampleSize || 1 });
            if (longSample) assert.equal(await second.page.evaluate(() => window.__review.root), seeded);
            if (pullProbe) {
                currentStage = "measure receive";
                second.io.resetCounters();
                second.probe = { http: 0, wsOut: 0, wsIn: 0 };
            }
            if (pullProbe === "--measure-mobile" && (sampleSize === 128 || longSample)) {
                await second.page.addStyleTag({ path: join(bundleRoot, "plugin/styles.css") });
                if (!incoming) await second.page.evaluate(() => window.plugin.settingTab.display());
            }
            if (interrupt) {
                currentStage = "interrupt first sync";
                await second.page.evaluate(() => {
                    const { vault } = window.__fixture;
                    const create = vault.createBinary.bind(vault), read = vault.adapter.readBinary.bind(vault.adapter);
                    let count = 0, pendingPath;
                    vault.createBinary = (path, data) => {
                        if (++count > 65) return new Promise(() => {});
                        if (count === 65) pendingPath = path;
                        return create(path, data);
                    };
                    vault.adapter.readBinary = path => {
                        if (path !== pendingPath) return read(path);
                        window.__heldRead = path;
                        return new Promise(() => {});
                    };
                });
            }
            const receive = second.page.evaluate(({ mode, target }) => {
                let pull;
                if (mode) {
                    const p = window.plugin, host = window.__fixture.vault;
                    const profile = p.resourceGovernor.current();
                    if (profile.family !== "ios-arm64" || profile.tuning.maxBatchFiles !== 64) throw Error("unexpected profile");
                    const stock = mode === "--measure-mobile";
                    const m = window.__receive = { batch: stock ? "stock" : mode === "--measure-pull" ? 64 : 128,
                        widenAfter: mode === "--measure-pull-ramp" ? 64 : 0, created: 0, recovery: false };
                    if (stock) {
                        // Only observe real calls. Neither the file cap nor the governor is replaced.
                        const api = p.createSyncApi.bind(p);
                        p.createSyncApi = (...args) => {
                            const a = api(...args), get = a.getObjectsOwned.bind(a);
                            a.getObjectsOwned = (kind, hashes, ...opts) => {
                                if (kind === 0) {
                                    if (!m.startupMs && opts[0]?.kind === "pull") pull ??= opts[0];
                                    m.firstBatch ??= hashes.length;
                                    m.maxBatch = Math.max(m.maxBatch ?? 0, hashes.length);
                                    m.downloads = (m.downloads ?? 0) + 1;
                                    // Hold just the first ordinary content batch, before admission.
                                    // The catalogue, head check and the preview use separate reads.
                                    if (target && !window.__incoming && hashes.length > 1) {
                                        return new Promise(release => { window.__incoming = { release }; })
                                            .then(() => get(kind, hashes, ...opts));
                                    }
                                }
                                return get(kind, hashes, ...opts);
                            };
                            return a;
                        };
                        const panel = document.querySelector(".obsetync-note-preview");
                        if (panel) {
                            if (!panel.hidden || panel.textContent) throw Error("unapproved preview");
                            const observer = new MutationObserver(() => {
                                const text = panel.querySelector("pre");
                                if (!text || panel.hidden) return;
                                observer.disconnect();
                                panel.querySelector("summary").click();
                                const match = /note-(\d{6})(?:-x{18})?\.md$/.exec(panel.querySelector("summary").textContent);
                                if (match) m.noteIndex = Number(match[1]);
                                m.previewMs = performance.now() - m.start;
                                m.readable = panel.open && !!match && text.tabIndex === 0 && !text.childElementCount &&
                                    text.textContent === "Synthetic file " + Number(match[1]) + "\n" + "abc123xyz\n".repeat(12) &&
                                    text.clientWidth > 0 && text.scrollWidth <= text.clientWidth + 1;
                            });
                            observer.observe(panel, { childList: true });
                        }
                    } else {
                        // Override only this receiver's file cap. Keep adaptive reductions and all byte limits.
                        const apply = p.applyResourceProfile.bind(p);
                        p.applyResourceProfile = (next, reason) => {
                            if (next.tuning.maxBatchFiles < 64) m.recovery = true;
                            const wide = next.tuning.maxBatchFiles === 64 && m.batch === 128 && m.created >= m.widenAfter;
                            const result = apply(wide ? { ...next, tuning: { ...next.tuning, maxBatchFiles: 128 } } : next, reason);
                            if (wide) m.widenedAt ??= m.created;
                            return result;
                        };
                        p.applyResourceProfile(profile, "synthetic receiver");
                    }
                    const create = host.createBinary.bind(host);
                    host.createBinary = async (path, data) => {
                        const file = await create(path, data);
                        if (path !== "Synthetic.md") {
                            m.created++;
                            if (path === target) m.selectedCreateNumber = m.created;
                            m.lastMs = performance.now() - m.start;
                            m.firstMs ??= m.lastMs;
                            if (m.created === m.widenAfter) p.applyResourceProfile(p.resourceGovernor.current(), "synthetic ramp");
                        }
                        return file;
                    };
                    m.start = performance.now();
                }
                const start = window.plugin.reviewFirstSync(window.__review);
                if (!mode) return start;
                return start.then(() => {
                    window.__receive.startupMs = performance.now() - window.__receive.start;
                    window.__receive.phases = pull?.snapshot?.().phases;
                    pull = undefined;
                    const panel = document.querySelector(".obsetync-note-preview");
                    if (panel) window.__receive.closed = panel.hidden && !panel.textContent;
                });
            }, { mode: pullProbe, target });
            if (interrupt) {
                // Leave one journalled create between its write and verification, plus one actual edit.
                void receive.catch(() => {});
                const { page } = second;
                const path = shortNotePath(0);
                await page.waitForFunction(path => window.__heldRead && window.plugin.journal?.unsyncedCount() === 1 &&
                    window.plugin.syncEngine?.syncBase.getEntry(path), path, { timeout: sampleTimeout });
                await page.evaluate(({ path, change }) => window.__fixture.vault.modify(window.__fixture.files.get(path), change),
                    { path, change: interruptedText });
                await page.waitForFunction(() => window.plugin.journal.unsyncedCount() === 2 &&
                    window.plugin.syncEngine.getPendingChangeCount() === 1, null, { timeout: sampleTimeout });
                const held = await page.evaluate(() => window.__heldRead);
                const state = await page.evaluate(() => window.__fixture.snapshot());
                await boot(page, state);
                await receive.catch(() => {});
                assert(await page.evaluate(() => window.plugin.settings.enrolled && !window.plugin.syncEngine));
                currentStage = "recover edit and interrupted create";
                await page.evaluate(() => window.plugin.syncNow());
                await page.evaluate(async ({ path, held, change }) => {
                    const engine = window.plugin.syncEngine;
                    if (engine.hasConfirmedMatch() || await window.__fixture.vault.adapter.read(path) !== change ||
                        window.plugin.journal.unsyncedCount() !== 2) throw Error("missing pending changes");
                    const review = await engine.reviewFirstSyncConflict();
                    if (review.path !== held || review.copyPath || review.localText !== review.remoteText)
                        throw Error("refuse unexpected comparison");
                    await engine.confirmFirstSyncConflict(review);
                    if (window.plugin.journal.unsyncedCount() !== 1) throw Error("unrelated journal cut retired");
                }, { path, held, change: interruptedText });
                await page.evaluate(() => window.plugin.syncNow());
                await settled(page);
                passed.push(currentStage);
            } else if (incoming) {
                currentStage = "choose a pending note in the incoming view";
                await Promise.all([receive, chooseIncoming(second.page)]);
                assert.equal(await second.page.locator(".obsetync-incoming-row").count(), 0, "retained an expired file list");
                assert.equal(await second.page.getByRole("searchbox").count(), 0, "retained an expired lookup");
                passed.push(currentStage);
                if (editIncoming) {
                    await sampleFiles(second.page, false);
                    assert(await second.page.evaluate(() => window.plugin.journal.unsyncedCount() === 1 &&
                        window.plugin.syncEngine.getPendingChangeCount() === 1));
                    passed.push("edited bytes preserved after first pull");
                }
            } else if (sampleSize && typing) {
                currentStage = "type during first receive";
                await Promise.all([receive, typeDuringPull(second.page, name)]);
                passed.push("editor active during pull");
            } else await receive;
            if (sampleSize) {
                await second.page.waitForFunction(n => window.__fixture.files.size === n, sampleSize + Number(typing), { timeout: sampleTimeout });
                let receiveMetrics;
                if (pullProbe) {
                    const { clientState: state, vaultSource: vault } = second.io.snapshot();
                    const m = await second.page.evaluate(() => {
                        const { start, ...metrics } = window.__receive;
                        return { ...metrics, returnedMs: performance.now() - start,
                            confirmed: window.plugin.syncEngine.hasConfirmedMatch(),
                            managedPeak: window.plugin.syncMemory.snapshot().peakUsedBytes };
                    });
                    assert(m.created === sampleSize && m.firstMs > 0 && m.firstMs <= m.lastMs && m.lastMs <= m.returnedMs);
                    assert(m.startupMs <= m.returnedMs);
                    if (pullProbe === "--measure-mobile") {
                        assert(m.firstBatch > 0 && m.firstBatch <= 64 && m.maxBatch <= 128);
                        if (!incoming && (sampleSize === 128 || longSample) && manifest.version.startsWith("2.")) {
                            currentStage = "read verified preview in first sync";
                            assert(m.readable && m.closed && m.previewMs < m.lastMs);
                            if (longSample) assert.equal(m.noteIndex, sampleSize - 1);
                            passed.push(currentStage);
                        }
                    }
                    if (m.batch === 128 && !m.recovery) assert.equal(m.widenedAt, m.widenAfter);
                    receiveMetrics = { ...m, ...second.probe, stateWrites: state.operations.write.calls +
                        state.operations.writeBinary.calls + state.operations.appendBinary.calls,
                        stateBytes: state.writeBytes, reads: vault.operations.readBinary.calls, stats: vault.operations.stat.calls };
                    second.probe = null;
                }
                for (const owner of longSample ? [second] : [second, first]) {
                    currentStage = owner === second ? "verify reopened peer" : "verify reopened source";
                    await owner.page.evaluate(() => window.plugin.syncNow());
                    await settled(owner.page);
                    if (pullProbe && owner === second)
                        receiveMetrics.confirmedMs = await owner.page.evaluate(() => performance.now() - window.__receive.start);
                    if (incoming && owner === second) {
                        await verifyIncomingRoot(owner.page);
                        await sampleFiles(owner.page, false);
                        passed.push((editIncoming ? "new" : "approved") + " root, drained journal and all bytes before restart");
                    }
                    await owner.page.evaluate(() => window.__fixture.restart());
                    await owner.page.evaluate(() => window.plugin.syncNow());
                    await settled(owner.page);
                    if (incoming && owner === second) await verifyIncomingRoot(owner.page);
                    await sampleFiles(owner.page, false);
                    if (typing) {
                        assert.equal(await owner.page.evaluate(() => window.__fixture.vault.adapter.read("Synthetic.md")),
                            word.repeat(typingSaves));
                        passed.push(currentStage + " typed text");
                    }
                    passed.push(currentStage + " " + sampleSize);
                    console.error(JSON.stringify({ engine: name, stage: currentStage, checked: sampleSize }));
                }
                results.push({ engine: name, browserVersion: browser.version(), passed, blockedRequests: blocked, receiveMetrics });
                continue;
            }
            await second.page.waitForFunction(() => window.__fixture.files.has("Synthetic.md"), null, { timeout: 20000 });
            const received = await second.page.evaluate(async () => new TextDecoder().decode(await window.__fixture.vault.adapter.readBinary("Synthetic.md")));
            assert(received === "Synthetic browser fixture\n");
            await second.page.evaluate(() => window.plugin.syncNow());
            await settled(second.page); passed.push("independent receive");
            currentStage = "restart";
            await first.page.evaluate(() => window.__fixture.restart());
            assert(await first.page.evaluate(() => window.plugin.settings.enrolled && !window.plugin.settings.firstSyncPending));
            await first.page.evaluate(() => window.plugin.syncNow());
            await settled(first.page);
            const local = await first.page.evaluate(async () => new TextDecoder().decode(await window.__fixture.vault.adapter.readBinary("Synthetic.md")));
            assert(local === "Synthetic browser fixture\n" && blocked === 0);
            passed.push("restart and confirmed sync");
            currentStage = "automatic saves";
            await first.page.evaluate(async () => {
                window.plugin.settings.autoSync = true;
                window.plugin.syncEngine.setAutoSync(true);
                await window.plugin.saveSettings();
            });
            const rounds = soak ? 30 : 1, saves = soak ? 120 : 4;
            const readNote = page => page.evaluate(async () => {
                const { vault } = window.__fixture;
                if (vault.getFiles().length !== 1 || window.plugin.syncEngine.getLastError()) throw Error("unexpected state");
                return vault.adapter.read("Synthetic.md");
            });
            const startedAt = performance.now();
            let generation = 0;
            for (let round = 1; round <= rounds; round++) {
                currentStage = "automatic saves " + round;
                let text;
                if (typing) {
                    currentStage = "keyboard with automatic saves";
                    await typeInEditor(first.page, name, "active");
                    text = word.repeat(typingSaves);
                    generation = typingSaves;
                } else {
                    for (let i = 0; i < saves; i++) {
                        text = "Edit " + String(++generation).padStart(6, "0") + "\n" + "Второй абзац 🔎\n".repeat(12);
                        await first.page.evaluate(value => window.__fixture.edit(value), text);
                        if (i + 1 < saves) await new Promise(resolve => setTimeout(resolve, 500));
                    }
                }
                const savedAt = performance.now();
                // Require the last generation before any manual sync can help the writer.
                await first.page.waitForFunction(value => {
                    const { syncEngine, syncBase, journal, wasm } = window.plugin;
                    return !syncEngine.isBusy() && syncEngine.getPendingChangeCount() === 0 &&
                        journal.unsyncedCount() === 0 &&
                        syncBase.getHash("Synthetic.md") === wasm.wasm_hash(new TextEncoder().encode(value));
                }, text, { timeout: 12000 });
                const waitedMs = Math.round(performance.now() - savedAt);
                assert.equal(await readNote(first.page), text);
                currentStage = "receive edits " + round;
                await second.page.evaluate(() => window.plugin.syncNow());
                await settled(second.page);
                assert.equal(await readNote(second.page), text);
                if (round % 10 === 0 || round === rounds) {
                    currentStage = "reopen edits " + round;
                    for (const { page } of [first, second]) {
                        await page.evaluate(() => window.__fixture.restart());
                        await page.evaluate(() => window.plugin.syncNow());
                        await settled(page);
                        assert.equal(await readNote(page), text);
                    }
                }
                if (soak) console.error(JSON.stringify({ engine: name, round, generation, requests, waitedMs,
                    elapsedMs: Math.round(performance.now() - startedAt) }));
            }
            if (typing) passed.push("control and active keyboard");
            passed.push("automatic saves and reopened devices " + generation);
            if (!typing && !soak) {
                currentStage = "recover a reviewed publication while a later edit waits";
                await verifyLostReceipt(first.page, second.page, settled, readNote);
                passed.push("lost receipt and retry offline before review");
            }
            results.push({ engine: name, browserVersion: browser.version(), passed, blockedRequests: blocked });
        } catch {
            // Only fixed-shape state, never exception/transport text.
            let diagnostics = null;
            try {
                diagnostics = await clients[0]?.page?.evaluate(() => {
                    const e = window.plugin?.syncEngine;
                    if (!e) return null;
                    const check = e.getLocalCheck();
                    const state = e.getState();
                    return { state: ["idle", "error", "pushing", "pulling", "scanning"].includes(state) ? state : "other",
                        pending: e.getPendingChangeCount(), journal: window.plugin.journal?.unsyncedCount(),
                        busy: e.isBusy(), confirmed: e.hasConfirmedMatch(),
                        checking: check?.remaining ?? 0, failed: check?.failed ?? 0,
                        needsCheck: e.getIncomingStatus()?.needsCheck === true };
                });
            } catch { /* diagnostic owner may already be gone */ }
            results.push({ engine: name, failedAt: currentStage, passed, blockedRequests: blocked, diagnostics });
        } finally {
            for (const owner of clients.reverse()) {
                try {
                    if (owner.page) {
                        let timer;
                        try {
                            await Promise.race([
                                owner.page.evaluate(() => window.__fixture?.close()),
                                new Promise((_, reject) => { timer = setTimeout(() => reject(new Error("close timeout")), 5000); }),
                            ]);
                        } finally { clearTimeout(timer); }
                    }
                } catch { cleanupFailed = true; }
                try { await owner.context?.close(); } catch { cleanupFailed = true; }
                try { await rm(owner.directory, { recursive: true, force: true }); } catch { cleanupFailed = true; }
            }
            try { await browser?.close(); } catch { cleanupFailed = true; }
            // Include any request attempted during teardown in the final result.
            const result = results.at(-1);
            if (result?.engine === name) {
                result.blockedRequests = blocked;
                result.wsDataSocketsWithFrames = wsDataSocketsWithFrames;
                if (pageErrors && !result.failedAt) result.failedAt = "uncaught page error";
                if (blocked && !result.failedAt) result.failedAt = "network policy";
            }
        }
    }
    stage = "complete";
    console.log(JSON.stringify({ bundleSha256: hash, fractionalMtime: fractional, desktopFallback, results }));
} catch {
    console.log(JSON.stringify({ failedAt: stage }));
    process.exitCode = 1;
} finally {
    try { await server?.close(); } catch { cleanupFailed = true; }
    if (cleanupFailed) console.log(JSON.stringify({ cleanupFailed: true }));
    if (cleanupFailed || results.some(result => result.failedAt)) process.exitCode = 1;
}
