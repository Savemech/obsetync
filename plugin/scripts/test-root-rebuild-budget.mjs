// Synthetic Node/WASM regression. Pass the directory from a fresh scalar and SIMD build.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { setImmediate } from "node:timers/promises";
import { build } from "esbuild";
import { exerciseMutationMatrix } from "./test-root-rebuild-mutations.mjs";

const [directory, option] = process.argv.slice(2);
assert(directory && (process.argv.length === 3 || (process.argv.length === 4 && option === "--updates-only")),
    "Usage: node plugin/scripts/test-root-rebuild-budget.mjs <wasm-dir> [--updates-only]");
const source = resolve(import.meta.dirname, "../src");
const built = await build({ stdin: { resolveDir: source, contents: `
    export { rebuildRootTreeFromBase } from "./root-tree-repair";
    export { TransientMemoryBudget } from "./transient-memory";
    export { RootTreeResidentAdmission } from "./root-tree-resident-admission";
    export { resourceProfilesFor } from "./resource-governor";
    export { beginTreeCandidate } from "./tree-candidate-job";
    export { applyTreeCandidateMutation } from "./tree-candidate-mutation-job";
    export { admitCandidateOpenRoot } from "./candidate-open-root-admission";
    export { admitCandidateMutationOutput } from "./candidate-mutation-output-admission";
    export { settleTreeCandidateOutputWithAdmission } from "./tree-output-settlement";
` }, platform: "node", bundle: true, format: "esm", write: false });
const code = built.outputFiles[0].text + "\n//# sourceURL=root-rebuild-budget-bundle.mjs";
const api = await import("data:text/javascript;base64," + Buffer.from(code).toString("base64"));
const profile = api.resourceProfilesFor({ runtime: "mobile", os: "ios", architecture: "arm64",
    hardwareConcurrency: 4, simdAvailable: true }).profiles.find(p => p.name === "recovery");
assert(profile);
assert.equal(profile.tuning.transientBudgetBytes, 32 * 1024 * 1024);

// Node hashes are from the independently published 1.13.1 graph, not this build.
const oracle = {
    33807: {
        1: ["86452f52b23c0ab22ecac1b83cfdc1223a54ca52b483ff28c3c5d4ced2dbdc55", "5ae747332a3f0a6c2bfd203a7826a8ed34fe4348aeacf9fa8d7570e74356a7dc"],
        2: ["3034b3cf44b6d5a9cb74e014441e5a0dbbe5f22c7323bac620ef4d0f068338fb", "fdb735582edfd966b225c53c0ce4d321d6b9ad3d9b99c23f54ba77790bbf346d"],
    },
    38000: {
        1: ["8b2536a3f47ab4871d54b63955fee383dfc750af8cda9d943cb3ff83adf04040", "adf878feb76344e85ec9c420a7ba6e22169b8eb9f9a75ef1410c7dcdfd23fa33"],
        2: ["ae210566887f6c05668f4ceaaee080fbdb76c7bef7178581f4a5c6b20c8ca8dc", "3e243b40ecb1ad2248b91ceab65c378a680e10af2529dccfa4a176c56262a707"],
    },
};
function capture(count) {
    return { entryCount: count, treeBaseRoot: null, isCurrent: () => true, *entries() {
        for (let i = 0; i < count; i++) {
            const folder = String(Math.floor(i / 100)).padStart(4, "0"), group = Math.floor(i / 10) % 10;
            const name = "long-directory-name-".repeat(4) + "note-" + String(i).padStart(6, "0") + "-" + "x".repeat(18);
            yield { path: `folder-${folder}/group-${group}/${name}.md`, hash: i.toString(16).padStart(64, "0"),
                mtime_ms: 1700000000000 + i, size: i % 10000 };
        }
    } };
}
function graph(wasm, tree) {
    const digest = createHash("sha256");
    for (const hash of [...wasm.wasm_tree_committed_chunk_hashes(tree)].sort()) {
        digest.update(hash); digest.update(wasm.wasm_tree_get_chunk(tree, hash));
    }
    return [tree.root_hash_hex(), digest.digest("hex")];
}
async function exercise(wasm, variant, version, count) {
    const tree = new wasm.WasmTree("audit-synthetic", "device");
    const budget = new api.TransientMemoryBudget(); budget.configure(profile.tuning);
    const admission = new api.RootTreeResidentAdmission({ capacityBytes: profile.tuning.transientBudgetBytes });
    const run = n => api.rebuildRootTreeFromBase({ captureTreeEntries: () => capture(n) }, tree, version,
        undefined, { budget, residentAdmission: admission, cooperate: () => setImmediate() });
    try {
        await run(count);
        assert.equal(tree.total_files(), count);
        assert.deepEqual(graph(wasm, tree), oracle[count][version]);
        const firstResident = admission.snapshot().ledger.usedBytes;
        // Exhaust the output ledger with the live tree, then retry at the real recovery limit.
        admission.setCapacity(firstResident);
        await assert.rejects(run(count), error => error.code === "ROOT_TREE_OUTPUT_ADMISSION_DENIED");
        assert.deepEqual(graph(wasm, tree), oracle[count][version]);
        assert.equal(admission.snapshot().ledger.usedBytes, firstResident);
        admission.setCapacity(profile.tuning.transientBudgetBytes);
        await run(count);
        assert.deepEqual(graph(wasm, tree), oracle[count][version]);
        assert.equal(admission.snapshot().ledger.usedBytes, firstResident);
        if (count === 33807) {
            await assert.rejects(run(65536), error => error.name === "ResourceBudgetOversizedError");
            await assert.rejects(run(65537), error => error.code === "LIMIT");
            const invalidPath = path => ({ entryCount: 1, treeBaseRoot: null, isCurrent: () => true,
                *entries() { yield { path, hash: "0".repeat(64), mtime_ms: 1, size: 1 }; } });
            const runPath = path => api.rebuildRootTreeFromBase({ captureTreeEntries: () => invalidPath(path) },
                tree, version, undefined, { budget, residentAdmission: admission, cooperate: () => setImmediate() });
            await assert.rejects(runPath("x".repeat(4097)), error => error.code === "INVALID_BASE");
            if (version === 2) await assert.rejects(runPath("é".repeat(2048) + "x"), error => error.code === "LIMIT");
            assert.deepEqual(graph(wasm, tree), oracle[count][version]);
            assert.equal(admission.snapshot().ledger.usedBytes, firstResident);
        }
        assert.equal(budget.snapshot().usedBytes, 0);
        console.log(JSON.stringify({ variant, version, count, inputPeak: budget.snapshot().peakUsedBytes,
            outputPeak: admission.snapshot().ledger.peakUsedBytes, resident: firstResident,
            repeat: "ok", refusal: "old tree retained" }));
    } finally {
        tree.free(); admission.releaseResidentAfterFree(tree); budget.close();
    }
}
for (const [variant, prefix] of [["scalar", "sync_core"], ["simd", "sync_core_simd"]]) {
    const glue = await readFile(resolve(directory, `${prefix}.js`));
    const binary = await readFile(resolve(directory, `${prefix}_bg.wasm`));
    const wasm = await import("data:text/javascript;base64," + glue.toString("base64"));
    wasm.initSync({ module: binary });
    if (option !== "--updates-only") {
        for (const version of [1, 2]) for (const count of [33807, 38000]) await exercise(wasm, variant, version, count);
    }
    await exerciseMutationMatrix({ wasm, variant, profile, api, capture, graph });
}
