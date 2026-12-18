// Replays the 1.13.1 baseline only. A refusal here is an observed outcome, not a desired invariant.
// Run from the checkout root with the unpacked official plugin and optionally the compiled native verifier.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { pipeline } from "node:stream/promises";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { resolve } from "node:path";
import { setImmediate } from "node:timers/promises";

const require = createRequire(resolve("plugin/package.json"));
const { build } = require("esbuild");
assert.equal(require("./package.json").version, "1.13.1");
assert([3, 4].includes(process.argv.length), "Pass the 1.13.1 obsetync/ directory and optionally verify-tree or --updates");

async function checked(file, digest) {
    const bytes = await readFile(resolve(process.argv[2], file));
    assert.equal(createHash("sha256").update(bytes).digest("hex"), digest, file);
    return bytes;
}
const main = await checked("main.js", "7d2c117bd7b3d5cb231b322cfc8cea313c70a58d5eb7f65de5bfa31a0679dae9");
const glue = await checked("sync_core_simd.js", "a75c618ddcc3486b08842895ec8fb7b592752de8d3ffbb91535f0437c6d66c26");
const bytes = await checked("sync_core_simd_bg.wasm", "d9c40bddf6a20332a4519e40f99d9cdd4734b322bfc45e658f1fff02f2ca27cb");
assert(main.includes("859db71fbeda3afbc736ce73896b7389505c6ff0"));
assert(main.includes(bytes.toString("base64")));
const wasm = await import("data:text/javascript;base64," + glue.toString("base64"));
wasm.initSync({ module: bytes });

const bundle = await build({
    stdin: { resolveDir: resolve("plugin/src"), contents: `
        export { rebuildRootTreeFromBase } from "./root-tree-repair";
        export { TransientMemoryBudget } from "./transient-memory";
        export { RootTreeResidentAdmission } from "./root-tree-resident-admission";
        export { beginTreeCandidate } from "./tree-candidate-job";
        export { applyTreeCandidateMutation } from "./tree-candidate-mutation-job";
        export { admitCandidateOpenRoot } from "./candidate-open-root-admission";
        export { admitCandidateMutationOutput } from "./candidate-mutation-output-admission";
        export { settleTreeCandidateOutputWithAdmission } from "./tree-output-settlement";
        export { resourceProfilesFor } from "./resource-governor";
    ` },
    platform: "node", bundle: true, format: "esm", write: false,
});
const code = bundle.outputFiles[0].text + "\n//# sourceURL=audit-rebuild.mjs";
const api = await import("data:text/javascript;base64," + Buffer.from(code).toString("base64"));
const profiles = [
    ...api.resourceProfilesFor({ runtime: "mobile", os: "ios", architecture: "arm64", hardwareConcurrency: 4, simdAvailable: true }).profiles,
    ...api.resourceProfilesFor({ runtime: "desktop", os: "win32", architecture: "x64", hardwareConcurrency: 8, simdAvailable: true }).profiles
        .filter(p => p.name === "balanced"),
];

function snapshot(entryCount) {
    return { entryCount, treeBaseRoot: null, isCurrent: () => true, *entries() {
        for (let i = 0; i < entryCount; i++) {
            const folder = String(Math.floor(i / 100)).padStart(4, "0");
            const group = Math.floor(i / 10) % 10;
            const name = "long-directory-name-".repeat(4) + "note-" + String(i).padStart(6, "0") + "-" + "x".repeat(18);
            yield { path: `folder-${folder}/group-${group}/${name}.md`, hash: i.toString(16).padStart(64, "0"),
                mtime_ms: 1700000000000 + i, size: i % 10000 };
        }
    } };
}

// The independent native reader runs after admission, outside the measured budgets.
async function verify(tree, n, v) {
    if (!process.argv[3]) return;
    const blocks = [];
    function append(data) {
        const length = Buffer.alloc(4);
        length.writeUInt32LE(data.length);
        blocks.push(length, data);
    }
    append(tree.root_bytes());
    for (const hash of wasm.wasm_tree_committed_chunk_hashes(tree)) {
        append(wasm.wasm_tree_get_chunk(tree, hash));
    }
    append(Buffer.alloc(0));
    const child = spawn(resolve(process.argv[3]), [String(n), String(v), tree.root_hash_hex()], {
        timeout: 30000, stdio: ["pipe", "ignore", "inherit"],
    });
    const [[code]] = await Promise.all([once(child, "close"), pipeline(blocks, child.stdin)]);
    assert.equal(code, 0, "native verification failed");
}

async function measure(n, v, profile) {
    const tree = new wasm.WasmTree("audit-synthetic", "device");
    const budget = new api.TransientMemoryBudget();
    budget.configure(profile.tuning);
    const residentAdmission = new api.RootTreeResidentAdmission({ capacityBytes: profile.tuning.transientBudgetBytes });
    const base = { captureTreeEntries: () => snapshot(n) };
    let inputRequest = "-", outputRequest = "-";
    const run = async () => {
        try {
            const result = await api.rebuildRootTreeFromBase(base, tree, v, undefined, {
                budget, residentAdmission, cooperate: () => setImmediate(),
            });
            assert.equal(tree.total_files(), n);
            assert.equal(tree.tree_version(), v);
            assert.equal(tree.root_hash_hex(), result.rebuiltRoot);
            await verify(tree, n, v);
            return "ok";
        } catch (e) {
            if (e.code === "ROOT_TREE_OUTPUT_ADMISSION_DENIED") {
                outputRequest = e.requestedBytes;
                return "output";
            }
            if (e.name === "ResourceBudgetOversizedError") {
                inputRequest = e.requestedBytes;
                return "input";
            }
            if (e.code === "LIMIT" && n === 65537) return "entries";
            throw e;
        } finally {
            assert.equal(budget.snapshot().usedBytes, 0);
        }
    };
    try {
        const first = await run();
        const ledger = residentAdmission.snapshot().ledger;
        if (first === "ok" || first === "output") inputRequest = budget.snapshot().peakUsedBytes;
        if (first === "ok") outputRequest = ledger.peakUsedBytes;
        const hash = tree.root_hash_hex();
        const again = first === "ok" && n === 33807 ? await run() : "-";
        assert.equal(tree.root_hash_hex(), hash);
        assert.equal(residentAdmission.snapshot().ledger.usedBytes, ledger.usedBytes);
        if (again === "output") {
            assert.equal(outputRequest, ledger.peakUsedBytes);
            await verify(tree, n, v);
        }
        console.log([n, v, profile.family, profile.name, inputRequest, outputRequest,
            budget.snapshot().peakUsedBytes, ledger.peakUsedBytes,
            tree.chunk_memory_snapshot().resident.payload_bytes, first, again].join("\t"));
        return first + "/" + again;
    } finally {
        tree.free();
        residentAdmission.releaseResidentAfterFree(tree);
        assert.equal(residentAdmission.snapshot().ledger.usedBytes, 0);
    }
}

// Change only existing metadata. Abort once, then retry and commit on a disposable tree.
async function update(profile, layout, count) {
    const n = 33807, rows = [...snapshot(n).entries()];
    if (layout === "all-same") {
        for (const row of rows) row.path = row.path.replace(/^folder-\d+/, "folder-0000");
        rows.sort((a, b) => a.path < b.path ? -1 : a.path > b.path ? 1 : 0);
    }
    const base = { captureTreeEntries: () => ({ ...snapshot(n), *entries() { yield* rows; } }) };
    const tree = new wasm.WasmTree("audit-synthetic", "device");
    const budget = new api.TransientMemoryBudget();
    budget.configure(profile.tuning);
    const admission = new api.RootTreeResidentAdmission({ capacityBytes: profile.tuning.transientBudgetBytes });
    const cooperate = () => setImmediate();
    const slices = { cooperate, cooperateRetirement: cooperate, requireIncremental: true };
    try {
        await api.rebuildRootTreeFromBase(base, tree, 1, undefined, { budget, residentAdmission: admission, cooperate });
        const before = tree.root_hash_hex();
        const edits = Array.from({ length: count }, (_, j) => rows[j * (layout === "across" ? 100 : 1)]);
        for (const row of edits) row.hash = "f".repeat(64);
        const initial = admission.snapshot().residentBytes;
        let previousCharge = initial;
        for (const action of ["abort", "commit"]) {
            await api.beginTreeCandidate(tree, { ...slices, onCandidateOpened() {},
                onOpenMemoryPlan: plan => api.admitCandidateOpenRoot(admission, tree, plan) });
            const available = admission.snapshot().ledger.availableBytes;
            let peak, denied = false;
            try {
                await api.applyTreeCandidateMutation(tree, "update", JSON.stringify(edits), {
                    ...slices, onCandidateMutated() {}, legacy: () => assert.fail("legacy path"),
                    onOutputMemoryPlan(plan) {
                        peak = plan.peakAdmissionBytes;
                        return api.admitCandidateMutationOutput(admission, tree, plan);
                    },
                });
                assert.notEqual(tree.candidate_root_hash_hex(), before);
            } catch (e) {
                if (e.code !== "CANDIDATE_MUTATION_OUTPUT_ADMISSION_DENIED") throw e;
                denied = true;
                assert.deepEqual([e.requestedBytes, e.capacityBytes - e.usedBytes], [peak, available]);
            }
            assert.equal(denied, action === "abort" && profile.name === "conservative" && layout !== "one-of-many");
            api.settleTreeCandidateOutputWithAdmission(tree, action, admission);
            assert.equal(tree.has_candidate(), false);
            const state = admission.snapshot();
            assert.deepEqual([state.privateAttempts, state.retiringOwners], [0, 0]);
            if (action === "abort") {
                assert.equal(tree.root_hash_hex(), before);
                assert(state.residentBytes < initial);
            } else {
                // Out-of-band oracle, not part of admission or a supported on-device fallback.
                const oracle = new wasm.WasmTree("audit-synthetic", "device");
                try {
                    oracle.rebuild_from_entries_in_version(1, JSON.stringify(rows));
                    assert.equal(tree.root_hash_hex(), oracle.root_hash_hex());
                } finally { oracle.free(); }
            }
            console.log([profile.family, profile.name, layout, count, previousCharge, peak, available,
                denied ? "denied" : "ok", action, state.residentBytes].join("\t"));
            previousCharge = state.residentBytes;
        }
    } finally {
        tree.free();
        admission.releaseResidentAfterFree(tree);
        assert.equal(admission.snapshot().ledger.usedBytes, 0);
    }
}

if (process.argv[3] === "--updates") {
    console.log("family\tprofile\tlayout\tcount\tstartB\trequestB\tavailableB\tresult\taction\tsettledB");
    for (const profile of profiles.filter(p => p.name !== "recovery")) {
        for (const [layout, count] of [["one-of-many", 1], ["one-of-many", 64], ["across", 64], ["all-same", 1], ["all-same", 64]]) {
            await update(profile, layout, count);
        }
    }
} else {
    console.log("entries\ttree\tfamily\tprofile\tinputRequestB\toutputRequestB\tinputPeakB\tfirstGrantedPeakB\tchunkPayloadB\tfirst\tagain");
    for (const [n, v, expected] of [
        [33807, 1, ["output/-", "ok/output", "ok/output", "ok/ok"]],
        [33807, 2, ["ok/ok", "ok/ok", "ok/ok", "ok/ok"]],
        [38000, 1, ["output/-", "output/-", "ok/-", "ok/-"]],
        [38000, 2, ["ok/-", "ok/-", "ok/-", "ok/-"]],
        [65536, 1, ["input/-", "input/-", "input/-", "ok/-"]],
        [65536, 2, ["input/-", "input/-", "input/-", "ok/-"]],
        [65537, 1, Array(4).fill("entries/-")],
        [65537, 2, Array(4).fill("entries/-")],
    ]) {
        const observed = [];
        for (const profile of profiles) observed.push(await measure(n, v, profile));
        assert.deepEqual(observed, expected, `Unexpected 1.13.1 baseline for ${n} entries, tree v${v}`);
    }
}
