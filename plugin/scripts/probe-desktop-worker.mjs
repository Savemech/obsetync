// Run from plugin/. Synthetic Node-only startup; no vault, file jobs, or network.
import { createRequire } from "node:module";
import { resolve } from "node:path";
const require = createRequire(resolve("package.json"));
const { build } = require("esbuild");
const timeout = (ms, value) => new Promise(resolve => {
    const timer = setTimeout(() => resolve(value), ms);
    timer.unref?.();
});
try {
    const worker = await build({ entryPoints: ["src/hash-worker-entry.ts"], bundle: true, platform: "node",
        format: "cjs", target: "node18", loader: { ".wasm": "binary" }, write: false, minify: true,
        define: { "import.meta.url": "undefined" },
        keepNames: true, logLevel: "silent" });
    const host = await build({ entryPoints: ["src/desktop-hash-workers.ts"], bundle: true, platform: "node",
        format: "esm", write: false, logLevel: "silent" });
    const { createDesktopHashWorkerPool } = await import("data:text/javascript;base64," + Buffer.from(host.outputFiles[0].text).toString("base64"));
    const minimal = 'const {parentPort}=require("node:worker_threads"); parentPort.on("message",()=>{}); parentPort.postMessage({type:"ready",wasm_mode:"simd"});';
    console.log(JSON.stringify({ host: "node", platform: process.platform, arch: process.arch, node: process.versions.node,
        electron: process.versions.electron ?? null }));
    for (const [probe, source] of [["minimal", minimal], ["bundled", worker.outputFiles[0].text]]) {
        let settle;
        const outcome = new Promise(resolve => { settle = resolve; });
        const pool = createDesktopHashWorkerPool(source, { initialWorkers: 1, maxWorkers: 1, runtimeRequire: require,
            onDiagnostic: event => { if (event.kind === "ready" || event.kind === "unavailable" || event.kind === "failure") settle(event); } });
        const observed = await Promise.race([outcome, timeout(16000, { kind: "failure", reason: "PROBE_TIMEOUT" })]);
        let cleanup = "not-started";
        if (pool) {
            cleanup = await Promise.race([pool.closeAndDrainNative().then(() => "confirmed"), timeout(6000, "unconfirmed")]);
        }
        console.log(JSON.stringify({ probe, stage: observed.reason, constructorFailure: observed.constructorFailure ?? null, cleanup }));
        if (cleanup === "unconfirmed") { process.exitCode = 1; break; }
        if (observed.kind !== "ready") process.exitCode = 1;
    }
} catch {
    console.error("PROBE_BUILD_OR_HOST_FAILURE");
    process.exitCode = 1;
}
