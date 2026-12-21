// Isolated real-server admin UI check. All browser traffic is GET-only and
// authenticated on the owned loopback address. Only the live stream bypasses buffering.
// Only Node requests the purge preview, disk measurement and a synthetic enrollment code.
// Usage: node scripts/test-admin-ui.mjs <trusted-server-bin> <released-wasm-dir>
//   <chromium-playwright-core-dir> <webkit-playwright-core-dir> <webkit-bin> <axe-js>
// For a trusted local build, append the expected sync_core.js and sync_core_bg.wasm SHA-256 values.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { isAbsolute, join } from "node:path";
import { startNativeRootServer } from "../plugin/scripts/lib/native-root-server.mjs";
import { bundleClient, cleanupClientDirectories } from "../plugin/scripts/lib/native-client.mjs";

const args = process.argv.slice(2, 8), pins = process.argv.slice(8);
assert.equal(args.length, 6, "Expected trusted server, released WASM, Chromium module, WebKit module, WebKit binary and axe.js paths");
assert(args.every(isAbsolute), "All six dependency paths must be absolute");
assert(!pins.length || pins.length === 2 && pins.every(pin => /^[0-9a-f]{64}$/.test(pin)), "Expected both SHA-256 values");
const [binaryPath, wasmPath, chromiumPath, webkitPath, webkitBinary, axePath] = args;
const require = createRequire(import.meta.url);
const chromium = require(chromiumPath).chromium;
const webkit = require(webkitPath).webkit;
const wasmPins = pins.length ? pins : ["2feda0699454d1302887bb098c00b140196987dd0c3c5adc322809142aab21d2",
    "b1af9cf359f31f32d5ba179708fec1c998593b9ab73274fd2e6a6c597fa4b6a9"];
async function localWasm() {
    const files = await Promise.all(["sync_core.js", "sync_core_bg.wasm"].map(async (name, i) => {
        const bytes = await readFile(join(wasmPath, name));
        assert.equal(createHash("sha256").update(bytes).digest("hex"), wasmPins[i], name);
        return bytes;
    }));
    const module = await import("data:text/javascript;base64," + files[0].toString("base64"));
    module.initSync({ module: files[1] });
    return module;
}
const wasm = await localWasm();
async function publish(wasm, api, vault, deviceId, expected, revision, parent) {
    const entries = [], records = [];
    for (const [path, text] of Object.entries(expected)) {
        const data = new TextEncoder().encode(text), hash = wasm.wasm_hash(data);
        entries.push({ path, hash, size: data.length, mtime_ms: 1740500000000 + revision });
        records.push({ kind: 0, hash, data });
    }
    await api.putObjects(records);
    const tree = new wasm.WasmTree(vault, deviceId);
    try {
        tree.rebuild_from_entries_in_version(1, JSON.stringify(entries));
        await api.putObjects(wasm.wasm_tree_committed_chunk_hashes(tree).map(hash => ({
            kind: 2, hash, data: wasm.wasm_tree_get_chunk(tree, hash),
        })));
        await api.putRoot(vault, tree.root_bytes(), parent);
        const root = tree.root_hash_hex();
        assert.equal(wasm.wasm_root_hash_from_bytes(await api.getRoot(vault)), root);
        return { root, expected };
    } finally { tree.free(); }
}
const artifacts = await mkdtemp("/tmp/obsetync-admin-ui-");
globalThis.WebSocket = undefined;
const vault = "fixture-vault";
const report = { schema: 1, fixture: "synthetic two-version vault on owned IPv4 loopback",
    browserTraffic: "authenticated fixture bridge, GET only; all other browser requests blocked",
    limitations: ["headless browser and synthetic data; not a native device test",
        "prefers-color-scheme emulation is not an operating-system theme audit",
        "WebKit bridge mirrors declared HTML UTF-8 via BOM because intercepted WebKit responses may discard the charset",
        "axe rules are a subset and do not establish accessibility conformance"],
    versions: { node: process.version, chromiumPlaywright: require(join(chromiumPath, "package.json")).version,
        webkitPlaywright: require(join(webkitPath, "package.json")).version,
        axe: require(join(axePath, "../package.json")).version, browsers: {} },
    wasm: pins.length ? { jsSHA256: pins[0], wasmSHA256: pins[1] } : "published 1.13.1",
    binary: null, pages: [], browserFailures: [], checks: {} };
let server, api;
const browsers = [];

function safeTarget(node) {
    const target = Array.isArray(node.target) ? node.target[0] : "";
    // Targets may contain dynamic IDs or attributes. Only fixed CSS classes
    // and generic tags are reported, never page data, HTML, paths or values.
    const allowed = new Set([".btn", ".btn-small", ".btn-danger", ".hint", ".kpi-label", ".kpi-val", ".kpi-sub",
        ".footer", ".vstat", ".tot", ".when", ".cur", ".count", ".fhead", ".chc", ".st", ".fp", ".l-a", ".l-d"]);
    if (typeof target !== "string") return "element";
    const classes = target.match(/\.[a-zA-Z][a-zA-Z0-9_-]*/g) ?? [];
    return classes.reverse().find(name => allowed.has(name)) ??
        (target.match(/(?:^|[>\s])(?:html|body|main|h1|h2|h3|p|a|button|table|input)(?=$|[.#:\s>])/)?.[0].trim() ?? "element");
}
async function keyboardSequence(page) {
    await page.evaluate(() => document.activeElement?.blur());
    const steps = [];
    for (let i = 0; i < 12; i++) {
        await page.keyboard.press("Tab");
        steps.push(await page.evaluate(() => {
            const el = document.activeElement;
            if (!el || el === document.body) return { tag: "body" };
            const css = getComputedStyle(el), r = el.getBoundingClientRect();
            return { tag: el.tagName.toLowerCase(), kind: el.matches(".ver") ? "version" : el.matches(".frow") ? "file" : "other",
                role: el.getAttribute("role"),
                type: el.getAttribute("type"), focusVisible: el.matches(":focus-visible"),
                outline: css.outlineStyle !== "none" && parseFloat(css.outlineWidth) > 0,
                visibleInViewport: r.width > 0 && r.height > 0 && r.bottom > 0 && r.top < innerHeight };
        }));
    }
    return steps;
}

// Keep the initial incomplete results. A pass here must belong to this exact
// visible node, not merely to a descendant in the same table.
async function recheckContrast(page, target) {
    return page.evaluate(async selector => {
        const nodes = document.querySelectorAll(selector);
        if (nodes.length !== 1) return { passed: false };
        const el = nodes[0], table = el.closest("table");
        const position = () => {
            const r = el.getBoundingClientRect(), t = table?.getBoundingClientRect();
            const x = r.left + r.width / 2, y = r.top + r.height / 2;
            const hit = document.elementFromPoint(x, y);
            return { left: r.left, right: r.right, top: r.top, bottom: r.bottom, centerVisible: el.contains(hit),
                tableLeft: t?.left, tableRight: t?.right, tableScroll: table?.scrollLeft };
        };
        const before = position();
        el.scrollIntoView({ block: "center", inline: "center", behavior: "instant" });
        await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));
        const after = position();
        const result = await window.axe.run(el, { elementRef: true, runOnly: { type: "rule", values: ["color-contrast"] } });
        const row = group => result[group].find(rule => rule.id === "color-contrast")?.nodes.find(node => node.element === el);
        const status = ["violations", "incomplete", "passes"].find(group => row(group)) ?? "missing";
        const data = status === "missing" ? null : row(status).any.find(check => check.id === "color-contrast")?.data;
        const ratio = data?.contrastRatio, required = parseFloat(data?.expectedContrastRatio);
        return { tag: el.tagName.toLowerCase(), cell: el.closest("td, th")?.cellIndex, before, after, status,
            foreground: data?.fgColor, background: data?.bgColor, ratio, required,
            passed: after.centerVisible && after.top >= 0 && after.bottom <= innerHeight &&
                after.left >= Math.max(0, after.tableLeft ?? 0) && after.right <= Math.min(innerWidth, after.tableRight ?? innerWidth) &&
                status === "passes" && ratio >= required };
    }, target[0]);
}

try {
    server = await startNativeRootServer({ binaryPath, guardForReview: true });
    report.binary = server.snapshot().binary;
    const { ObsetyncApi } = await bundleClient("desktop");
    globalThis.__nativeRootRequestUrl = server.requestUrl;
    const enrollment = await server.enroll("Fixture", ObsetyncApi);
    const transport = { wireVersion: enrollment.wire_version, esPub: enrollment.Es_pub_initial,
        esPubValidUntil: enrollment.Es_pub_valid_until, lastOutgoingSeq: 0 };
    api = new ObsetyncApi(server.syncUrl, enrollment.server_box_pub, enrollment.bearer_token,
        { get: () => ({ ...transport }), update: async patch => { Object.assign(transport, patch); } }, "desktop");
    await api.negotiateTreeVersion(vault);
    const first = await publish(wasm, api, vault, enrollment.device_id,
        { "Archive/Keep.txt": "Same\n", "Notes/Alpha.md": "First synthetic version\n", "Notes/Old.txt": "Old synthetic text\n",
            "Projects/Long synthetic filename for responsive layout.md": "Before\n" }, 0, "");
    const current = await publish(wasm, api, vault, enrollment.device_id,
        { "Archive/Keep.txt": "Same\n", "Notes/Alpha.md": "Second synthetic version\nChanged line\n", "Notes/New.txt": "New synthetic text\n",
            "Projects/Long synthetic filename for responsive layout.md": "After\n" }, 1, first.root);

    await assert.rejects(publish(wasm, api, vault, enrollment.device_id, { "Notes/Alpha.md": "A third version\n" },
        2, current.root), /409/);
    const previews = new Map();
    for (const [path, body] of [[`/admin/vaults/${vault}/purge`, "patterns=*.txt"], ["/admin/maintenance/scan", ""]]) {
        const response = await server.requestUrl({ url: server.adminUrl + path, method: "POST",
            contentType: "application/x-www-form-urlencoded", body });
        assert.equal(response.status, 200);
        previews.set(path, response);
    }
    // Keep the synthetic issuance response for GET-only browser inspection;
    // no browser form submits or real device consumes this code.
    const codePage = await server.requestUrl({ url: `${server.adminUrl}/admin/devices/new`, method: "POST",
        contentType: "application/x-www-form-urlencoded", body: "device_name=LayoutFixture" });
    assert.equal(codePage.status, 200);
    previews.set("/admin/fixture-enrollment-code", codePage);
    assert.equal(wasm.wasm_root_hash_from_bytes(await api.getRoot(vault)), current.root);

    const surfaces = [
        ["dashboard", "/admin"], ["maintenance", "/admin/maintenance"],
        ["measurement", "/admin/maintenance/scan"], ["purge-review", `/admin/vaults/${vault}/purge`],
        ["devices", "/admin/devices"], ["device-new", "/admin/devices/new"], ["device-code", "/admin/fixture-enrollment-code"],
        ["device", `/admin/devices/${enrollment.device_id}`], ["vaults", "/admin/vaults"],
        ["vault", `/admin/vaults/${vault}`],
        ["rollback-review", `/admin/vaults/${vault}/rollback/${first.root}`],
        ["explorer", `/admin/vaults/${vault}/explorer`],
    ];
    const viewports = [[320, 844], [390, 844], [768, 1024], [1280, 800]];
    for (const [name, engine, launch] of [
        ["chromium", chromium, { headless: true }],
        ["webkit", webkit, { headless: true, executablePath: webkitBinary }],
    ]) {
        let browser;
        try { browser = await engine.launch(launch); browsers.push(browser); }
        catch (error) { report.browserFailures.push({ browser: name, stage: "launch", name: error?.name ?? "Error" }); continue; }
        report.versions.browsers[name] = browser.version();
        for (const [width, height] of viewports) for (const theme of ["light", "dark"]) {
            const context = await browser.newContext({ viewport: { width, height }, colorScheme: theme,
                serviceWorkers: "block", reducedMotion: "reduce" });
            let blocked = 0;
            const requests = { stats: 0, diff: 0, filediff: 0, live: 0 };
            await context.route("**/*", async route => {
                const request = route.request();
                let url;
                try { url = new URL(request.url()); } catch { blocked++; await route.abort(); return; }
                if (url.origin !== server.adminUrl || request.method() !== "GET") {
                    blocked++; await route.abort(); return;
                }
                if (url.pathname.endsWith("/api/stats")) requests.stats++;
                else if (url.pathname.includes("/api/filediff/")) requests.filediff++;
                else if (url.pathname.includes("/api/diff/")) requests.diff++;
                try {
                    if (url.pathname === "/admin/api/live") {
                        requests.live++;
                        return await server.continueAdminLive(route);
                    }
                    const response = previews.get(url.pathname) ?? await server.requestUrl({ url: url.href, method: "GET", throw: false });
                    const contentType = response.headers["content-type"] || "application/octet-stream";
                    const original = Buffer.from(response.arrayBuffer);
                    // Playwright 1.48 WebKit passes only the MIME type to the intercepted renderer.
                    // Preserve the server's declared charset without changing the markup.
                    const body = name === "webkit" && /^text\/html;\s*charset=utf-8$/i.test(contentType)
                        ? Buffer.concat([Buffer.from("\ufeff"), original]) : original;
                    await route.fulfill({ status: response.status, contentType, headers: { "cache-control": "no-store" }, body });
                } catch { blocked++; await route.abort(); }
            });
            const page = await context.newPage();
            for (const [surface, path] of surfaces) {
                let stage = "navigate";
                try {
                    const statsBeforePage = requests.stats;
                    const response = await page.goto(server.adminUrl + path, { waitUntil: "domcontentloaded", timeout: 15000 });
                    assert.equal(response?.status(), 200, "admin page did not return 200");
                    stage = "review";
                    if (surface === "dashboard") {
                        await page.locator("#stream.live").waitFor({ timeout: 5000 });
                        assert.match(await page.locator("#build").innerText(), /^v\d+\.\d+\.\d+ .*Wire \d+/);
                        assert.match(await page.locator("#devices article").innerText(), /Fixture/);
                        assert.match(await page.locator("#devices .seen").innerText(), /^Seen .+\d/);
                        assert.match(await page.locator("#devices .version").innerText(), / · Enrolled .+\d/);
                        assert.notEqual(await page.locator("#push-total").innerText(), "0 B total");
                        assert.equal(requests.live, 1);
                        if (theme === "light" && width === 390) {
                            const path = "Notes/" + "тест".repeat(32) + "<img src=x>.md";
                            await api.negotiateTreeVersion(vault, undefined, true);
                            const activity = api.beginLiveActivity(vault, "pull", 3);
                            const data = await api.getContent(wasm.wasm_hash(new TextEncoder().encode("Same\n")));
                            activity.advance(data.length, path);
                            activity.finish();
                            await page.locator(".files li").waitFor({ timeout: 5000 });
                            assert.equal(await page.locator(".files li").innerText(), path);
                            assert.equal(await page.locator(".files img").count(), 0);
                            assert.match(await page.locator(".progress").innerText(), /1 \/ 3 files/);
                            assert.match(await page.locator(".status").innerText(), /Pulling/);
                            assert.notEqual(await page.locator("#pull-total").innerText(), "0 B total");
                            await page.evaluate(() => window.dispatchEvent(new Event("pagehide")));
                            assert.equal(await page.locator(".files li").count(), 0);
                            assert.equal(await page.locator("#stream").innerText(), "Paused");
                            assert.equal(await page.locator("#activity").innerText(), "Last snapshot");
                            await page.evaluate(() => window.dispatchEvent(new Event("pageshow")));
                            await page.locator("#stream.live").waitFor({ timeout: 5000 });
                            assert.equal(requests.live, 2);
                        }
                    } else if (surface === "device" || surface === "purge-review") {
                        const text = await page.locator("main").innerText();
                        assert.match(text, surface === "device" ? /3 removed · 1 replaced/ : /Files to remove: 2/);
                        const ack = page.locator('input[name="acknowledged"]');
                        assert.equal(await ack.evaluate(input => input.form.checkValidity()), false);
                        await ack.check();
                        assert.equal(await ack.evaluate(input => input.form.checkValidity()), true);
                        await ack.uncheck();
                    } else if (surface === "measurement") {
                        assert.match(await page.locator("main").innerText(), /Vault root objects/);
                        assert.equal(await page.locator('a[href="/admin/maintenance"]').count(), 1);
                    } else if (surface === "maintenance") {
                        assert.equal(await page.locator('form[method="POST"][action="/admin/maintenance/scan"]').count(), 1);
                    }
                    if (surface === "explorer") await page.locator(".ver").first().waitFor({ state: "visible", timeout: 10000 });
                    stage = "keyboard";
                    const initialFocus = await keyboardSequence(page);
                    let explorer = null;
                    if (surface === "explorer") {
                        stage = "explorer";
                        await page.waitForLoadState("networkidle", { timeout: 10000 });
                        const statsBeforeSelection = requests.stats - statsBeforePage, diffBeforeSelection = requests.diff;
                        const version = page.locator(".ver").first(); await version.focus();
                        const statsBefore = await version.locator(".vstat").textContent();
                        await page.keyboard.press("Enter");
                        await page.locator(".frow").first().waitFor({ state: "visible", timeout: 10000 });
                        const versionSelected = await version.getAttribute("aria-pressed");
                        const versionFocusRetained = await version.evaluate(node => document.activeElement === node);
                        const statsAfter = await version.locator(".vstat").textContent();
                        let fileReachedWithTab = false;
                        for (let tab = 0; tab < 12 && !fileReachedWithTab; tab++) {
                            await page.keyboard.press("Tab");
                            fileReachedWithTab = await page.evaluate(() => !!document.activeElement?.matches(".frow"));
                        }
                        const file = fileReachedWithTab ? page.locator(".frow:focus") : page.locator(".frow").first();
                        if (!fileReachedWithTab) await file.focus();
                        await page.keyboard.press("Enter");
                        await page.waitForFunction(() => {
                            const diff = document.querySelector("#diff");
                            return !!diff?.querySelector(".diffbox") || (!!diff?.textContent && !/loading|select a file/i.test(diff.textContent));
                        }, null, { timeout: 10000 });
                        explorer = { versions: await page.locator(".ver").count(), files: await page.locator(".frow").count(),
                            versionReachableByTab: initialFocus.some(step => step.kind === "version"),
                            fileReachedWithTab, versionSelected, versionFocusRetained, fileSelected: await file.getAttribute("aria-pressed"),
                            fileFocusRetained: await file.evaluate(node => document.activeElement === node),
                            statsBeforeSelection, diffRequestsForSelection: requests.diff - diffBeforeSelection,
                            preselectionShowsChangedSummary: /\bfiles? changed\b/i.test(statsBefore ?? ""),
                            selectedShowsChangedSummary: /\bfiles? changed\b/i.test(statsAfter ?? ""),
                            selectedShowsByteSize: /\b\d+(?:\.\d+)?\s*(?:B|KB|MB)\b/.test(statsAfter ?? ""),
                            diffTextPresent: await page.locator("#diff .diffbox").count() > 0 };
                    }
                    stage = "geometry";
                    const headings = await page.locator("h1,h2,h3,h4,h5,h6")
                        .evaluateAll(nodes => nodes.map(node => ({ level: Number(node.tagName[1]), text: node.textContent.trim() })));
                    assert.equal(headings.filter(heading => heading.level === 1).length, 1, "expected one page heading");
                    assert(headings.every((heading, index) => heading.text && (index === 0
                        ? heading.level === 1 : heading.level <= headings[index - 1].level + 1)), "invalid heading hierarchy");
                    const geometry = await page.evaluate(() => {
                        const root = document.documentElement, body = document.body;
                        const style = getComputedStyle(body);
                        const tables = [...document.querySelectorAll("table")].map(table => ({
                            client: table.clientWidth, scroll: table.scrollWidth, focusable: table.tabIndex >= 0 }));
                        return { encoding: document.characterSet, viewportWidth: innerWidth, rootClient: root.clientWidth, rootScroll: root.scrollWidth,
                            bodyScroll: body.scrollWidth, foreground: style.color, background: style.backgroundColor,
                            metaRefresh: !!document.querySelector('meta[http-equiv="refresh" i]'), tables };
                    });
                    stage = "axe-load";
                    await page.addScriptTag({ path: axePath });
                    stage = "axe-run";
                    const accessibility = await page.evaluate(async () => {
                        const result = await window.axe.run(document, { runOnly: { type: "rule", values: ["color-contrast", "label",
                            "button-name", "link-name", "document-title", "html-has-lang", "landmark-one-main", "region", "meta-viewport"] } });
                        const rows = collection => collection.map(v => ({ id: v.id, impact: v.impact,
                            targets: v.nodes.map(n => {
                                const data = n.any.find(check => check.id === "color-contrast")?.data;
                                return { target: n.target, ratio: typeof data?.contrastRatio === "number" ? data.contrastRatio : null,
                                    foreground: /^#[0-9a-f]{6}$/i.test(data?.fgColor ?? "") ? data.fgColor : null,
                                    background: /^#[0-9a-f]{6}$/i.test(data?.bgColor ?? "") ? data.bgColor : null };
                            }) }));
                        return { violations: rows(result.violations), incomplete: rows(result.incomplete) };
                    });
                    const summarize = items => items.map(v => ({ id: v.id, impact: v.impact,
                        count: v.targets.length, targets: v.targets.slice(0, 6).map(target => ({
                            element: safeTarget(target), ratio: target.ratio, foreground: target.foreground, background: target.background })) }));
                    const violations = summarize(accessibility.violations);
                    const contrastRechecks = [];
                    let screenshot = null;
                    let screenshotFailure = false;
                    const sensitive = page.locator("code, .code, input[type=password], img, canvas, svg");
                    if (["dashboard", "vault", "explorer", "measurement", "purge-review", "device"].includes(surface)) {
                        stage = "screenshot";
                        screenshot = `${name}-${width}-${theme}-${surface}.png`;
                        const mask = await sensitive.count() ? [sensitive] : [];
                        try { await page.screenshot({ path: join(artifacts, screenshot), fullPage: true, mask }); }
                        catch { screenshot = null; screenshotFailure = true; }
                    }
                    stage = "contrast-recheck";
                    for (const node of accessibility.incomplete.find(rule => rule.id === "color-contrast")?.targets ?? []) {
                        const check = await recheckContrast(page, node.target);
                        const evidence = `${name}-${width}-${theme}-${surface}-contrast-${contrastRechecks.length}.png`;
                        await page.screenshot({ path: join(artifacts, evidence), mask: [sensitive] });
                        contrastRechecks.push({ ...check, evidence });
                    }
                    // Limited extra check: approximate 200% text at 320px,
                    // without changing the existing matrix or submitting forms.
                    let text200 = null;
                    if (name === "chromium" && width === 320 && theme === "light") {
                        stage = "text-200";
                        await page.evaluate(() => {
                            const nodes = [...document.querySelectorAll("body *")];
                            const sizes = nodes.map(node => parseFloat(getComputedStyle(node).fontSize));
                            nodes.forEach((node, i) => { if (sizes[i]) node.style.setProperty("font-size", `${sizes[i] * 2}px`, "important"); });
                        });
                        const root = await page.evaluate(() => ({ client: document.documentElement.clientWidth, scroll: document.documentElement.scrollWidth }));
                        assert(root.scroll <= root.client + 1, "200% text caused horizontal document overflow");
                        const controls = page.locator('button:visible, input[type="submit"]:visible, a.btn:visible');
                        let tested = 0;
                        for (const control of await controls.all()) {
                            if (!await control.isEnabled()) continue;
                            await control.scrollIntoViewIfNeeded();
                            const box = await control.boundingBox();
                            assert(box && box.x >= -1 && box.x + box.width <= 321, "200% text control outside viewport");
                            await control.click({ trial: true, timeout: 5000 });
                            tested++;
                        }
                        text200 = { documentOverflow: false, actionableControls: tested };
                    }
                    report.pages.push({ browser: name, width, height, theme, surface, status: response.status(), geometry,
                        headings: headings.map(heading => heading.level), text200, keyboard: initialFocus, explorer, violations, incomplete: summarize(accessibility.incomplete),
                        contrastRechecks, screenshot, screenshotFailure, blocked });
                } catch (error) {
                    report.browserFailures.push({ browser: name, width, theme, surface, stage, name: error?.name ?? "Error" });
                }
            }
            await context.close();
        }
        await browser.close();
        browsers.splice(browsers.indexOf(browser), 1);
    }
} finally {
    for (const browser of browsers) await browser.close().catch(() => {});
    api?.closeDataLane();
    await server?.close();
    await cleanupClientDirectories();
    const explorers = report.pages.filter(page => page.surface === "explorer");
    const dashboards = report.pages.filter(page => page.surface === "dashboard");
    const complete = report.pages.length === 12 * 16 && report.browserFailures.length === 0;
    report.checks = {
        allPages: complete,
        noUnexpectedRequests: complete && report.pages.every(page => page.blocked === 0),
        noSelectedAxeViolations: complete && report.pages.every(page => !page.violations.length),
        text200: complete && report.pages.filter(page => page.text200).length === 12,
        allPagesUTF8: complete && report.pages.every(page => page.geometry.encoding === "UTF-8"),
        selectedScreenshots: complete && !report.pages.some(page => page.screenshotFailure),
        contrastRechecked: complete && report.pages.every(page =>
            !page.violations.some(rule => rule.id === "color-contrast") && page.contrastRechecks.every(row => row.passed)),
        noDashboardAutoRefresh: dashboards.length === 16 && dashboards.every(page => !page.geometry.metaRefresh),
        noAutomaticStats: explorers.length === 16 && explorers.every(page => page.explorer.statsBeforeSelection === 0),
        oneDiffPerSelection: explorers.length === 16 && explorers.every(page => page.explorer.diffRequestsForSelection === 1),
        selectedChangeSummary: explorers.length === 16 && explorers.every(page =>
            !page.explorer.preselectionShowsChangedSummary && page.explorer.selectedShowsChangedSummary && page.explorer.selectedShowsByteSize),
        keyboardAndFocus: explorers.length === 16 && explorers.every(page => page.explorer.versionReachableByTab &&
            page.explorer.fileReachedWithTab && page.explorer.versionFocusRetained && page.explorer.fileFocusRetained &&
            page.explorer.versionSelected === "true" && page.explorer.fileSelected === "true" && page.explorer.diffTextPresent),
        noDocumentHorizontalOverflow: complete && report.pages.every(page =>
            page.geometry.rootScroll <= page.geometry.rootClient + 1),
    };
    await writeFile(join(artifacts, "report.json"), JSON.stringify(report, null, 2));
    console.log(JSON.stringify({ report: join(artifacts, "report.json"), pages: report.pages.length,
        failures: report.browserFailures.length, screenshotFailures: report.pages.filter(page => page.screenshotFailure).length,
        checks: report.checks, artifacts }));
}
if (Object.values(report.checks).some(value => !value)) process.exitCode = 1;
