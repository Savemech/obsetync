import { strict as assert } from "node:assert";
import { test } from "node:test";
import { build } from "esbuild";
import { fileURLToPath } from "node:url";
import { drainReviewedNativeRoot } from "./lib/native-root-review-scenario.mjs";

const directory = fileURLToPath(new URL("../src/", import.meta.url));
const bundle = await build({ stdin: { resolveDir: directory, contents:
    'export { fixture, pathAt, hashFor } from "./engine-root-test-fixture";' },
    bundle: true, platform: "node", format: "esm", write: false, plugins: [{ name: "obsidian-fixture", setup(b) {
        b.onResolve({ filter: /^obsidian$/ }, () => ({ path: "obsidian", namespace: "fixture" }));
        b.onLoad({ filter: /.*/, namespace: "fixture" }, () => ({ loader: "js", contents: `
            export class TAbstractFile {} export class TFile extends TAbstractFile {}
            export const Platform = {};
            export class Notice { constructor() {} }
            export function requestUrl() { throw new Error("offline fixture"); }
        ` }));
    } }] });
const { fixture, pathAt, hashFor } = await import("data:text/javascript;base64," +
    Buffer.from(bundle.outputFiles[0].text + "\n//# sourceURL=native-root-review-fixture.mjs").toString("base64"));

test("real engine requires and completes a second review after an injected path", async () => {
    const f = await fixture(400), a = await f.create("review-fixture");
    let injected = false, retried = 0;
    try {
        for (let index = 0; index < 100; index++) f.source.delete(pathAt(index));
        f.control.beforeRootAnswer = async () => {
            if (injected) return;
            injected = true;
            await f.queue(a.engine, [pathAt(200)], 2);
        };
        const result = await drainReviewedNativeRoot(a.engine, { scopeIsCurrent: () => true,
            onStale: async () => { retried++; } });
        assert.equal(result.reviewCalls, 2); assert.equal(result.confirmations, 2);
        assert.equal(result.staleStops, 1); assert.equal(retried, 1);
        assert.equal(f.server.requests.length, 2);
        assert.equal(f.base.getHash(pathAt(200)), hashFor(2));
        assert.equal(f.base.entryCount(), 300);
        assert.equal(f.base.bulkChangeApproval, null);
        const lastError = a.engine.getLastError();
        if (lastError !== null) {
            assert.equal(lastError.origin, "push");
            assert.equal(lastError.message, "Pending changes differ from the reviewed scan candidates");
        }
        assert.equal(a.engine.isBulkChangeReviewRequired(), false);
    } finally { f.control.beforeRootAnswer = undefined; await f.close(); }
});

test("audit wave at the first 256-path cut cannot publish before fresh review", async () => {
    const f = await fixture(512), a = await f.create("audit-review-fixture");
    const heavy = a.engine.waitForHeavyWork.bind(a.engine), stat = a.engine.io.stat.bind(a.engine.io);
    const review = a.engine.reviewFullScan.bind(a.engine);
    const materialize = a.engine.materializeDirtyChanges.bind(a.engine);
    let injected = false, retried = 0, stats = 0, reviews = 0, materializing = false;
    try {
        await f.queue(a.engine, Array.from({ length: 512 }, (_, index) => pathAt(index)), 2);
        a.engine.io.stat = async (...args) => { if (materializing) stats++; return stat(...args); };
        a.engine.materializeDirtyChanges = async (...args) => {
            materializing = true;
            try { return await materialize(...args); } finally { materializing = false; }
        };
        a.engine.reviewFullScan = (...args) => { reviews++; return review(...args); };
        a.engine.waitForHeavyWork = async (...args) => {
            await heavy(...args);
            if (injected || args[0] !== "push metadata") return;
            injected = true; assert.equal(stats, 256); assert.equal(f.server.requests.length, 0);
            for (let index = 0; index < 70; index++) await f.event(a.engine, `live-${index}.md`, 3);
        };
        f.control.beforeRootAnswer = async () => {
            const cuts = f.server.cuts.at(-1);
            if (cuts.some(cut => cut.path.startsWith("live-"))) assert(reviews >= 2);
        };
        const result = await drainReviewedNativeRoot(a.engine, { scopeIsCurrent: () => true,
            onStale: async () => { retried++; } });
        assert(injected); assert(result.staleStops >= 1); assert.equal(result.staleStops, retried);
        assert.equal(result.reviewCalls, reviews); assert.equal(f.base.entryCount(), 582);
        assert.equal(f.server.cuts.flat().filter(cut => cut.path.startsWith("live-")).length, 70);
        assert.equal(f.base.bulkChangeApproval, null);
    } finally { a.engine.waitForHeavyWork = heavy; a.engine.io.stat = stat;
        a.engine.materializeDirtyChanges = materialize; f.control.beforeRootAnswer = undefined; await f.close(); }
});
