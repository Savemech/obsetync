// Standalone characterization of 1.13.1. The admin fixture exits before the browser starts.
// Usage: node docs/audit-1.13.1/check-original.mjs <chromium|webkit|impeccable> <obsetync/> <server>
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { resolve } from "node:path";
import { promisify } from "node:util";
import { startNativeRootServer } from "../../plugin/scripts/lib/native-root-server.mjs";
import { deviceApi, publish, publishedWasm } from "./native.mjs";

const [, , engine, directory, binary] = process.argv;
assert(["chromium", "webkit", "impeccable"].includes(engine) && directory && binary);
const require = createRequire(import.meta.url);
const { build } = createRequire(resolve("plugin/package.json"))("esbuild");
const files = new Map(), expected = new Map();
const input = file => readFile(new URL(file, import.meta.url), "utf8");
const table = (await input("surfaces.tsv")).trim().split("\n");
for (const row of table.slice(1)) {
    const [name, ...values] = row.split("\t");
    expected.set("/" + name + ".html", values);
}
assert.equal(expected.size, 21);

async function pluginScreens() {
    const src = await readFile("plugin/src/main.ts", "utf8");
    const start = src.indexOf("class ObsidianLegacyDowngradeModal");
    const end = src.indexOf("function formatDebugBytes", start);
    assert(start >= 0 && end > start);
    const ui = await build({ bundle: true, write: false, format: "iife", target: "es2022",
        alias: { obsidian: resolve(import.meta.dirname, "fixture/obsidian.js") },
        stdin: { contents: src.slice(start, end) + "\n" + await input("fixture/state.js"),
            resolveDir: resolve("plugin/src"), loader: "ts" },
    });
    files.set("/ui.js", ui.outputFiles[0].text);
    files.set("/plugin.css", await readFile("plugin/styles.css", "utf8"));
    files.set("/host.css", await input("fixture/host.css"));
    for (const name of ["settings-error", "settings-ok", "settings-history", "onboarding", "activity", "conflict",
        "compare", "deleted", "history", "debug", "handoff", "settings-paused"]) {
        files.set("/" + name + ".html", '<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">' +
            '<meta name="viewport" content="width=device-width, initial-scale=1"><title>ObsetyNC test • ' + name +
            '</title><link rel="stylesheet" href="host.css"><link rel="stylesheet" href="plugin.css"></head>' +
            '<body><main></main><script src="ui.js"></script></body></html>');
    }
}

async function adminScreens() {
    const wasm = await publishedWasm(directory);
    const server = await startNativeRootServer({ binaryPath: resolve(binary) });
    globalThis.WebSocket = undefined;
    async function save(suffix, page, options = {}) {
        const response = await server.requestUrl({ url: server.adminUrl + suffix, ...options });
        assert.equal(response.status, 200);
        assert(!response.text.includes("bearer_token"));
        files.set(page ? "/" + page + ".html" : suffix, response.text.replace(/[A-Z]{4}-[0-9]{4}/g, "DEMO-0000"));
    }
    try {
        await save("/admin", "admin-empty");
        await save("/admin/devices/new", "device-new");
        const en = await server.enroll("Laptop"), api = deviceApi(server, en);
        const vault = "sample-notes", v = "/admin/vaults/" + vault, name = "Планы/Лето.md";
        const paths = [v + "/api/stats"];
        assert((await api.ping()).ok);
        await api.negotiateTreeVersion(vault);
        let parent = "", previous;
        for (let n = 0; n < 3; n++) {
            const notes = { [name]: "Day " + n + "\nWalk on a river bank\n", "Projects/Personal notes/Walks.md": "Entry",
                [n === 2 ? "Home.md" : "Travel.md"]: "List " + n };
            const { root } = await publish(wasm, api, vault, en.device_id, notes, n, parent);
            const hash = wasm.wasm_hash(new TextEncoder().encode(notes[name]));
            paths.push(v + "/api/diff/" + (parent || "0".repeat(64)) + "/" + root);
            if (previous) paths.push(v + "/api/filediff/" + previous + "/" + hash);
            parent = root;
            previous = hash;
        }
        await server.enroll("iPhone");
        await save("/admin/devices/new", "device-code", { method: "POST",
            contentType: "application/x-www-form-urlencoded", body: "device_name=iPad" });
        await save("/admin", "admin");
        await save("/admin/devices", "devices");
        await save("/admin/devices/" + en.device_id, "device");
        await save("/admin/vaults", "vaults");
        await save(v, "vault");
        await save(v + "/explorer", "explorer");
        for (const path of paths) await save(path);
        api.closeDataLane();
    } finally { await server.close(); }
}

const changes = [];
async function measure(origin) {
    const axe = require("axe-core");
    const browser = await require("playwright-core")[engine].launch({ executablePath: process.env.AUDIT_BROWSER_BINARY });
    const offset = engine === "webkit" ? 1 : 0;
    try {
        console.log(engine, browser.version(), "axe", axe.version);
        for (const [width, height] of [[390, 844], [768, 1024], [1366, 920]]) {
            const page = await browser.newPage({ viewport: { width, height }, isMobile: width <= 768,
                hasTouch: width <= 768, deviceScaleFactor: 1, locale: "en-GB" });
            page.setDefaultTimeout(5000);
            page.on("pageerror", e => changes.push(e.message));
            await page.route("**/*", r => r.request().method() === "GET" && r.request().url().startsWith(origin + "/")
                ? r.continue() : r.abort());
            for (const [path, row] of expected) {
                await page.goto(origin + path);
                await page.waitForFunction(() => document.body.innerText.trim().length > 0);
                if (width === 390) {
                    await page.addScriptTag({ content: axe.source });
                    const actual = await page.evaluate(async () => {
                        const d = document.documentElement;
                        const result = await axe.run(document, { runOnly: { type: "tag",
                            values: ["wcag2a", "wcag2aa", "wcag21a", "wcag21aa", "wcag22aa"] } });
                        return [String(d.clientWidth), String(d.scrollHeight),
                            result.violations.map(v => v.id).sort().join(",") || "-"];
                    });
                    const recorded = [3, 5, 7].map(i => row[i + offset]);
                    if (actual.join("|") !== recorded.join("|")) changes.push({ path, recorded, actual });
                }
                if (path === "/explorer.html") {
                    await page.locator(".ver").first().click();
                    await page.locator(".frow").filter({ hasText: "Лето.md" }).click();
                    await page.waitForFunction(() => document.querySelector("#diff").innerText.includes("Day 2"));
                    console.log(width, "diff width", await page.locator(".pane.diff").evaluate(e => e.clientWidth));
                }
            }
            await page.close();
        }
    } finally { await browser.close(); }
}

async function detect(origin) {
    const exe = process.env.IMPECCABLE_BIN;
    assert(exe, "Point IMPECCABLE_BIN at the verified Impeccable engine");
    for (const [i, size] of ["390x844", "768x1024", "1280x800"].entries()) {
        const { stdout } = await promisify(execFile)(exe, ["detect", "--json", "--viewport", size,
            ...Array.from(expected.keys(), path => origin + path)], { timeout: 180000 })
            .catch(error => {
                if (error.code === 2 && !error.stderr) return error; // Detector reports findings via exit 2.
                throw error;
            });
        const hits = JSON.parse(stdout);
        for (const hit of hits) assert(expected.has(new URL(hit.file).pathname));
        for (const [path, row] of expected) {
            const matches = hits.filter(h => h.file === origin + path);
            const advice = matches.filter(h => h.advisory).length;
            const actual = (matches.length - advice) + "/" + advice;
            if (actual !== row[i]) changes.push({ path, size, recorded: row[i], actual });
        }
        console.log(size, hits.length, "findings including advisory");
    }
}

await pluginScreens();
await adminScreens();
for (const path of expected.keys()) assert(files.has(path));
const server = createServer((req, res) => {
    const path = req.url, body = files.get(path);
    if (!body || req.method !== "GET") return res.writeHead(404).end();
    const type = path.endsWith(".html") ? "text/html" : path.endsWith(".js") ? "application/javascript"
        : path.endsWith(".css") ? "text/css" : "application/json";
    res.writeHead(200, { "content-type": type + "; charset=utf-8", "cache-control": "no-store" }).end(body);
});
server.listen(0, "127.0.0.1");
await once(server, "listening");
try {
    const origin = "http://127.0.0.1:" + server.address().port;
    await (engine === "impeccable" ? detect : measure)(origin);
    console.log("Compared", expected.size, "screens with surfaces.tsv");
    assert.deepEqual(changes, []);
} finally { server.close(); }
