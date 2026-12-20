// Shared, offline synthetic host for the matrix and contrast diagnostics.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { isAbsolute, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const require = createRequire(import.meta.url);
const root = fileURLToPath(new URL("./", import.meta.url));

export function browserDependencies(args) {
    assert.equal(args.length, 4, "Expected Chromium module, WebKit module, WebKit executable and axe.js absolute paths");
    assert(args.every(isAbsolute), "Dependency paths must be absolute");
    const [chromiumPath, webkitPath, webkitBinary, axePath] = args;
    return { chromium: require(chromiumPath).chromium, webkit: require(webkitPath).webkit, webkitBinary, axePath,
        versions: { node: process.version, chromiumPlaywright: require(join(chromiumPath, "package.json")).version,
            webkitPlaywright: require(join(webkitPath, "package.json")).version,
            axe: require(join(axePath, "../package.json")).version } };
}

export async function buildFixture() {
    const { build } = createRequire(resolve("plugin/package.json"))("esbuild");
    // The engine is mocked, but this message must track the actual main.ts.
    // Refuse to run if its structure changes rather than display stale copy.
    const main = await readFile("plugin/src/main.ts", "utf8");
    const capacity = main.match(/throw new Error\(`([^`]*\$\{count\}[^`]*\$\{limit\}[^`]*)`\s*\+\s*"([^"]+)"\s*\)/);
    assert(capacity, "First-sync capacity message changed; update the synthetic fixture extractor");
    const capacityMessage = capacity[1].replace("${count}", "65,537").replace("${limit}", "65,536") + capacity[2];
    const app = await build({ entryPoints: [join(root, "app.mjs")], absWorkingDir: resolve("."),
        alias: { obsidian: join(root, "obsidian.mjs") }, bundle: true, write: false,
        define: { __FIXTURE_FIRST_SYNC_CAPACITY_ERROR__: JSON.stringify(capacityMessage) },
        format: "iife", platform: "browser", target: "es2022" });
    const hostCSS = await readFile("docs/audit-1.13.1/fixture/host.css", "utf8");
    const pluginCSS = await readFile("plugin/styles.css", "utf8");
    const fixtureCSS = await readFile(join(root, "fixture.css"), "utf8");
    const digest = value => createHash("sha256").update(value).digest("hex");
    return { assets: new Map([["/ui.js", { body: app.outputFiles[0].text, contentType: "application/javascript" }],
        ["/host.css", { body: hostCSS, contentType: "text/css" }],
        ["/plugin.css", { body: pluginCSS, contentType: "text/css" }],
        ["/fixture.css", { body: fixtureCSS, contentType: "text/css" }]]),
        identity: { uiBundleSha256: digest(app.outputFiles[0].text), pluginCssSha256: digest(pluginCSS),
            syntheticHostCssSha256: digest(hostCSS), syntheticThemeCssSha256: digest(fixtureCSS) } };
}

export async function installFixtureRoutes(context, fixture, states) {
    const allowed = new Set(states.map(state => `/${state}.html`));
    let blocked = 0;
    await context.route("**/*", async route => {
        const request = route.request(); let url;
        try { url = new URL(request.url()); } catch { blocked++; await route.abort(); return; }
        if (url.origin !== "http://fixture.invalid" || request.method() !== "GET") { blocked++; await route.abort(); return; }
        const asset = fixture.assets.get(url.pathname);
        if (asset) { await route.fulfill({ status: 200, contentType: asset.contentType, body: asset.body }); return; }
        if (!allowed.has(url.pathname)) { blocked++; await route.abort(); return; }
        const html = '<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">' +
            '<title>Synthetic plugin UI</title><link rel="stylesheet" href="/host.css"><link rel="stylesheet" href="/plugin.css">' +
            '<link rel="stylesheet" href="/fixture.css"></head><body><main></main><script src="/ui.js"></script></body></html>';
        await route.fulfill({ status: 200, contentType: "text/html; charset=utf-8", body: html });
    });
    return { get blocked() { return blocked; } };
}
