// Linux Node probe for the exact published worker. Never load the Obsidian plugin.
// Hash the public bundle itself so this cannot accidentally scan a vault.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { readFile, stat } from "node:fs/promises";
import { createRequire } from "node:module";
import { resolve } from "node:path";
import { Worker } from "node:worker_threads";

const engine = process.argv[3];
assert(process.argv.length === 3 || (process.argv.length === 4 && ["chromium", "webkit"].includes(engine)),
    "Pass the unpacked 1.13.1 obsetync/ directory and optionally chromium or webkit");
const input = resolve(process.argv[2], "main.js");
const bytes = await readFile(input);
assert.equal(createHash("sha256").update(bytes).digest("hex"),
    "7d2c117bd7b3d5cb231b322cfc8cea313c70a58d5eb7f65de5bfa31a0679dae9");
const require = createRequire(resolve("plugin/package.json"));
const ts = require("typescript");
const { blake3 } = require("@noble/hashes/blake3");
const hash = data => Buffer.from(blake3(data)).toString("hex");
const bundle = bytes.toString("utf8");
function workerSource(text) {
    const marker = bundle.indexOf(text);
    assert(marker > 0 && marker === bundle.lastIndexOf(text));
    const scan = ts.createScanner(ts.ScriptTarget.Latest, true, ts.LanguageVariant.Standard, bundle);
    scan.setTextPos(bundle.lastIndexOf("'", marker));
    assert.equal(scan.scan(), ts.SyntaxKind.StringLiteral);
    assert(scan.getTextPos() > marker);
    return scan.getTokenValue();
}
const { size, mtimeMs } = await stat(input);
const worker = new Worker(workerSource("hash worker requires a worker_threads parent port"), { eval: true, name: "audit" });
const receive = async () => (await once(worker, "message", { signal: AbortSignal.timeout(15000) }))[0];
try {
    assert.deepEqual(await receive(), { type: "ready", wasm_mode: "simd" });
    for (const id of ["hash", "manifest", "drift"]) {
        const mode = id === "manifest" ? id : "hash";
        const pending = receive();
        worker.postMessage({ type: "job", job_id: id, mode, absolute_path: input,
            feed_bytes: 512 * 1024, expected_size: id === "drift" ? size + 1 : size, expected_mtime: mtimeMs });
        const result = await pending;
        assert.equal(result.job_id, id);
        if (id === "drift") {
            assert.equal(result.type, "error");
            assert.equal(result.code, "FILE_DRIFT");
            continue;
        }
        assert.equal(result.type, "result");
        assert.equal(result.size, bytes.length);
        if (id === "hash") assert.equal(result.hash, hash(bytes));
        else {
            assert.equal(result.manifest.file_hash, hash(bytes));
            let offset = 0;
            for (const chunk of result.manifest.chunks) {
                assert.equal(chunk.offset, offset);
                assert(chunk.size > 0);
                assert.equal(chunk.hash, hash(bytes.subarray(offset, offset + chunk.size)));
                offset += chunk.size;
            }
            assert.equal(offset, bytes.length);
        }
    }
    console.log("ready/simd, BLAKE3, manifest and FILE_DRIFT verified", bytes.length);
} finally { await worker.terminate(); }

// Optional browser test. The browser host comes from the tag and the worker body from the ZIP.
if (engine) {
    const host = await require("esbuild").build({
        entryPoints: ["plugin/src/browser-hash-workers.ts"], platform: "browser", bundle: true,
        write: false, format: "iife", globalName: "auditHost",
    });
    async function moduleBytes(file, sha256) {
        const data = await readFile(resolve(process.argv[2], file));
        assert.equal(createHash("sha256").update(data).digest("hex"), sha256);
        return data.toString("base64");
    }
    const source = workerSource("worker heap exceeded bound");
    const scalar = await moduleBytes("sync_core_bg.wasm", "b1af9cf359f31f32d5ba179708fec1c998593b9ab73274fd2e6a6c597fa4b6a9");
    const simd = await moduleBytes("sync_core_simd_bg.wasm", "d9c40bddf6a20332a4519e40f99d9cdd4734b322bfc45e658f1fff02f2ca27cb");
    const browser = await require("playwright-core")[engine].launch({ executablePath: process.env.AUDIT_BROWSER_BINARY });
    try {
        for (const fallback of [false, true]) {
            // The WebKit offline emulator blocks even Blob workers. Refuse external URLs at the route instead.
            const page = await browser.newPage();
            const refused = [];
            await page.route("**/*", route => {
                if (route.request().url().startsWith("blob:")) return route.continue();
                refused.push(route.request().resourceType());
                return route.abort();
            });
            await page.addScriptTag({ content: host.outputFiles[0].text });
            const report = await page.evaluate(async ({ source, scalar, simd, fallback }) => {
                const decode = s => Uint8Array.from(atob(s), c => c.charCodeAt(0)).buffer;
                const pool = auditHost.createBrowserHashWorkerPool(source, {
                    scalarWasm: decode(scalar), simdWasm: fallback ? new ArrayBuffer(8) : decode(simd),
                });
                try {
                    try { await pool.ready(); }
                    catch (e) { throw new Error("Blob worker startup: " + e.code); }
                    const size = 8 * 1024 * 1024, feedBytes = 128 * 1024;
                    const abort = new AbortController();
                    const input = new Uint8Array(size);
                    const cancelled = () => pool.run(input.slice(), { feedBytes, signal: abort.signal })
                        .then(() => "unexpected completion", e => e.name);
                    const active = cancelled(), queued = cancelled();
                    const full = pool.stats();
                    const extra = pool.run(new Uint8Array(1), { feedBytes }).then(() => "unexpected admission", e => e.code);
                    abort.abort();
                    const outcomes = await Promise.all([active, queued, extra]);
                    const task = pool.run(input.fill(65), { feedBytes });
                    const detached = input.byteLength === 0;
                    const { hash, returnedBytes } = await task;
                    return { outcomes, detached, full, stats: pool.stats(), diagnostics: pool.diagnostics(), hash,
                        intact: returnedBytes.length === size && returnedBytes.every(value => value === 65) };
                } finally { pool.close(); }
            }, { source, scalar, simd, fallback });
            await page.close();
            assert.deepEqual(refused, []);
            const { stats, full, diagnostics } = report;
            assert.equal(stats.wasmMode, fallback ? "scalar" : "simd");
            assert.deepEqual([full.active, full.queued, full.ownedBytes], [1, 1, 16 * 1024 * 1024]);
            assert.deepEqual(report.outcomes, ["AbortError", "AbortError", "UNAVAILABLE"]);
            assert.deepEqual([stats.active, stats.queued, stats.ownedBytes, stats.quarantinedPayloadBytes], [0, 0, 0, 0]);
            assert.deepEqual([diagnostics.failureCount, diagnostics.cancelledJobs, diagnostics.completedJobs], [0, 2, 1]);
            assert(report.intact && report.detached);
            assert.equal(report.hash, hash(Buffer.alloc(8 * 1024 * 1024, 65)));
            console.log("PASS browser qualification, queue limit, cancellation, BLAKE3 and return", engine, stats.wasmMode);
        }
    } finally { await browser.close(); }
}
