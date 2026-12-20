// Isolated real-server admin UI check. All browser traffic is GET-only and
// fulfilled through the fixture's authenticated, loopback-only request bridge.
// Usage: node scripts/test-admin-ui.mjs <trusted-server-bin> <released-wasm-dir>
//   <chromium-playwright-core-dir> <webkit-playwright-core-dir> <webkit-bin> <axe-js>
import assert from "node:assert/strict";
import { mkdtemp, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { isAbsolute, join } from "node:path";
import { startNativeRootServer } from "../plugin/scripts/lib/native-root-server.mjs";
import { deviceApi, publish, publishedWasm } from "../docs/audit-1.13.1/native.mjs";

const args = process.argv.slice(2);
assert.equal(args.length, 6, "Expected trusted server, released WASM, Chromium module, WebKit module, WebKit binary and axe.js paths");
assert(args.every(isAbsolute), "All six dependency paths must be absolute");
const [binaryPath, wasmPath, chromiumPath, webkitPath, webkitBinary, axePath] = args;
const require = createRequire(import.meta.url);
const chromium = require(chromiumPath).chromium;
const webkit = require(webkitPath).webkit;
const artifacts = await mkdtemp("/tmp/obsetync-admin-ui-");
const wasm = await publishedWasm(wasmPath);
globalThis.WebSocket = undefined;
const vault = "fixture-vault";
const report = { schema: 1, fixture: "synthetic two-version vault on owned IPv4 loopback",
    browserTraffic: "authenticated fixture bridge, GET only; all other browser requests blocked",
    limitations: ["headless browser and synthetic data; not a native device test",
        "prefers-color-scheme emulation is not an operating-system theme audit",
        "axe rules are a subset and do not establish accessibility conformance"],
    versions: { node: process.version, chromiumPlaywright: require(join(chromiumPath, "package.json")).version,
        webkitPlaywright: require(join(webkitPath, "package.json")).version,
        axe: require(join(axePath, "../package.json")).version, browsers: {} },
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

try {
    server = await startNativeRootServer({ binaryPath });
    report.binary = server.snapshot().binary;
    const enrollment = await server.enroll("Fixture");
    api = deviceApi(server, enrollment, {});
    await api.negotiateTreeVersion(vault);
    const first = await publish(wasm, api, vault, enrollment.device_id,
        { "Notes/Alpha.md": "First synthetic version\n", "Notes/Old.txt": "Old synthetic text\n",
            "Projects/Long synthetic filename for responsive layout.md": "Before\n" }, 0, "");
    await publish(wasm, api, vault, enrollment.device_id,
        { "Notes/Alpha.md": "Second synthetic version\nChanged line\n", "Notes/New.txt": "New synthetic text\n",
            "Projects/Long synthetic filename for responsive layout.md": "After\n" }, 1, first.root);

    const surfaces = [
        ["dashboard", "/admin"], ["maintenance", "/admin/maintenance"],
        ["devices", "/admin/devices"], ["device-new", "/admin/devices/new"],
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
            const requests = { stats: 0, diff: 0, filediff: 0 };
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
                    const response = await server.requestUrl({ url: url.href, method: "GET", throw: false });
                    await route.fulfill({ status: response.status, contentType: response.headers["content-type"] || "application/octet-stream",
                        headers: { "cache-control": "no-store" }, body: Buffer.from(response.arrayBuffer) });
                } catch { blocked++; await route.abort(); }
            });
            const page = await context.newPage();
            for (const [surface, path] of surfaces) {
                let stage = "navigate";
                try {
                    const statsBeforePage = requests.stats;
                    const response = await page.goto(server.adminUrl + path, { waitUntil: "domcontentloaded", timeout: 15000 });
                    assert.equal(response?.status(), 200, "admin page did not return 200");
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
                    const geometry = await page.evaluate(() => {
                        const root = document.documentElement, body = document.body;
                        const style = getComputedStyle(body);
                        const tables = [...document.querySelectorAll("table")].map(table => ({
                            client: table.clientWidth, scroll: table.scrollWidth, focusable: table.tabIndex >= 0 }));
                        return { viewportWidth: innerWidth, rootClient: root.clientWidth, rootScroll: root.scrollWidth,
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
                    let screenshot = null;
                    let screenshotFailure = false;
                    if (["dashboard", "vault", "explorer"].includes(surface)) {
                        stage = "screenshot";
                        screenshot = `${name}-${width}-${theme}-${surface}.png`;
                        const sensitive = page.locator("code, .code, input[type=password], img, canvas, svg");
                        const mask = await sensitive.count() ? [sensitive] : [];
                        try { await page.screenshot({ path: join(artifacts, screenshot), fullPage: true, mask }); }
                        catch { screenshot = null; screenshotFailure = true; }
                    }
                    report.pages.push({ browser: name, width, height, theme, surface, status: response.status(), geometry,
                        keyboard: initialFocus, explorer, violations, incomplete: summarize(accessibility.incomplete), screenshot, screenshotFailure, blocked });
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
    const explorers = report.pages.filter(page => page.surface === "explorer");
    const dashboards = report.pages.filter(page => page.surface === "dashboard");
    report.checks = {
        allPages: report.pages.length === 144 && report.browserFailures.length === 0,
        allScreenshots: report.pages.length === 144 && !report.pages.some(page => page.screenshotFailure),
        noDashboardAutoRefresh: dashboards.length === 16 && dashboards.every(page => !page.geometry.metaRefresh),
        noAutomaticStats: explorers.length === 16 && explorers.every(page => page.explorer.statsBeforeSelection === 0),
        oneDiffPerSelection: explorers.length === 16 && explorers.every(page => page.explorer.diffRequestsForSelection === 1),
        selectedChangeSummary: explorers.length === 16 && explorers.every(page =>
            !page.explorer.preselectionShowsChangedSummary && page.explorer.selectedShowsChangedSummary && page.explorer.selectedShowsByteSize),
        keyboardAndFocus: explorers.length === 16 && explorers.every(page => page.explorer.versionReachableByTab &&
            page.explorer.fileReachedWithTab && page.explorer.versionFocusRetained && page.explorer.fileFocusRetained &&
            page.explorer.versionSelected === "true" && page.explorer.fileSelected === "true" && page.explorer.diffTextPresent),
        noDocumentHorizontalOverflow: report.pages.length === 144 && report.pages.every(page =>
            page.geometry.rootScroll <= page.geometry.rootClient + 1),
    };
    await writeFile(join(artifacts, "report.json"), JSON.stringify(report, null, 2));
    console.log(JSON.stringify({ report: join(artifacts, "report.json"), pages: report.pages.length,
        failures: report.browserFailures.length, screenshotFailures: report.pages.filter(page => page.screenshotFailure).length,
        checks: report.checks, artifacts }));
}
if (Object.values(report.checks).some(value => !value)) process.exitCode = 1;
