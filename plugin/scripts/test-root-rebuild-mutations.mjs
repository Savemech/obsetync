// Synthetic V1 post-restart mutations for test-root-rebuild-budget.mjs.
// The full-rebuild oracle and JS FlatBuffer reader run outside the 32 MiB
// admission ledger. They are verification only, never a production fallback.
import assert from "node:assert/strict";
import { setImmediate } from "node:timers/promises";

// Minimal, independent reader for the V1 FlatBuffer ChunkEnvelope/LeafChunk
// schema. It validates every path, hash, timestamp and size, rather than only
// asking the WASM tree to compare its own root with another root.
function verifyEntries(wasm, tree, expectedRows) {
    const expected = new Map(expectedRows.map(row => [row.path, row]));
    assert.equal(expected.size, expectedRows.length);
    let seen = 0;
    for (const hash of wasm.wasm_tree_committed_chunk_hashes(tree)) {
        const bytes = Buffer.from(wasm.wasm_tree_get_chunk(tree, hash));
        const field = (table, index) => {
            assert(table >= 0 && table + 4 <= bytes.length, "invalid FlatBuffer table");
            const vtable = table - bytes.readInt32LE(table);
            assert(vtable >= 0 && vtable + 4 <= bytes.length, "invalid FlatBuffer vtable");
            const size = bytes.readUInt16LE(vtable), slot = vtable + 4 + index * 2;
            if (slot + 2 > vtable + size) return 0;
            const offset = bytes.readUInt16LE(slot);
            return offset ? table + offset : 0;
        };
        const indirect = offset => { assert(offset > 0 && offset + 4 <= bytes.length); return offset + bytes.readUInt32LE(offset); };
        const vector = offset => {
            const at = indirect(offset);
            assert(at + 4 <= bytes.length);
            return { at: at + 4, length: bytes.readUInt32LE(at) };
        };
        const envelope = bytes.readUInt32LE(0);
        const kind = field(envelope, 0);
        if (!kind || bytes.readUInt8(kind) !== 1) continue; // Internal nodes contain no file entries.
        const leaf = indirect(field(envelope, 1));
        const entries = vector(field(leaf, 1));
        assert(entries.at + entries.length * 4 <= bytes.length);
        for (let i = 0; i < entries.length; i++) {
            const entry = indirect(entries.at + i * 4);
            const path = vector(field(entry, 0)), digest = vector(field(entry, 1));
            assert(path.at + path.length <= bytes.length && digest.length === 32 && digest.at + digest.length <= bytes.length);
            const name = bytes.toString("utf8", path.at, path.at + path.length);
            const actual = { hash: bytes.subarray(digest.at, digest.at + digest.length).toString("hex"),
                mtime_ms: field(entry, 2) ? Number(bytes.readBigUInt64LE(field(entry, 2))) : 0,
                size: field(entry, 3) ? Number(bytes.readBigUInt64LE(field(entry, 3))) : 0 };
            const want = expected.get(name);
            assert(want, `unexpected or duplicate path: ${name}`);
            assert.deepEqual(actual, { hash: want.hash, mtime_ms: want.mtime_ms, size: want.size }, name);
            expected.delete(name); seen++;
        }
    }
    assert.equal(seen, expectedRows.length);
    assert.equal(expected.size, 0);
}

export async function exerciseMutationMatrix({ wasm, variant, profile, api, capture, graph }) {
    const errors = [];
    let steadyModule = null;
    for (const [layout, count] of [["one-of-many", 1], ["one-of-many", 64], ["across", 64], ["all-same", 1], ["all-same", 64]]) {
        const rows = [...capture(33807).entries()];
        if (layout === "all-same") {
            for (const row of rows) row.path = row.path.replace(/^folder-\d+/, "folder-0000");
            rows.sort((a, b) => a.path < b.path ? -1 : a.path > b.path ? 1 : 0);
        }
        const edits = Array.from({ length: count }, (_, i) => ({
            ...rows[i * (layout === "across" ? 100 : 1)], hash: "f".repeat(64),
        }));
        const byPath = new Map(edits.map(row => [row.path, row]));
        const expected = rows.map(row => byPath.get(row.path) ?? row);
        const moduleBefore = wasm.wasm_memory_snapshot();
        assert(moduleBefore.enabled && moduleBefore.counters_valid && !moduleBefore.precision_lost);
        const tree = new wasm.WasmTree("audit-synthetic", "device");
        const budget = new api.TransientMemoryBudget(); budget.configure(profile.tuning);
        const admission = new api.RootTreeResidentAdmission({ capacityBytes: profile.tuning.transientBudgetBytes });
        const cooperate = () => setImmediate();
        const slices = { cooperate, cooperateRetirement: cooperate, requireIncremental: true };
        let openPlan, mutationPlan;
        const open = () => api.beginTreeCandidate(tree, { ...slices, onCandidateOpened() {},
            onOpenMemoryPlan: plan => { openPlan = plan; return api.admitCandidateOpenRoot(admission, tree, plan); } });
        const mutate = () => api.applyTreeCandidateMutation(tree, "update", JSON.stringify(edits), {
            ...slices, onCandidateMutated() {}, legacy: () => assert.fail("mutation used the legacy path"),
            onOutputMemoryPlan: plan => { mutationPlan = plan; return api.admitCandidateMutationOutput(admission, tree, plan); },
        });
        const settled = () => {
            assert.equal(tree.has_candidate(), false);
            const state = admission.snapshot();
            assert.equal(state.privateAttempts, 0); assert.equal(state.retiringOwners, 0);
            assert.equal(state.ledger.usedBytes, state.residentBytes);
            const nodes = tree.chunk_memory_snapshot().resident;
            const metadata = tree.metadata_memory_snapshot().resident, root = metadata.committed;
            const observed = nodes.payload_bytes + root.strings.capacity_bytes +
                root.v1_children_backing_capacity_bytes + metadata.tree_ids.capacity_bytes;
            assert.equal(state.residentBytes, observed, "settlement does not match the live V1 output buffers");
            assert.equal(budget.snapshot().usedBytes, 0);
            return state.residentBytes;
        };
        const abort = () => {
            if (tree.has_candidate()) api.settleTreeCandidateOutputWithAdmission(tree, "abort", admission);
            return settled();
        };
        let first = "ok", firstFailure, forced, start, afterAbort, afterCommit;
        let firstOpenRequested, firstMutationRequested, firstAvailable, cancelledAfterAdmission = false;
        try {
            const base = { captureTreeEntries: () => ({ ...capture(rows.length), *entries() { yield* rows; } }) };
            await api.rebuildRootTreeFromBase(base, tree, 1, undefined,
                { budget, residentAdmission: admission, cooperate });
            assert.equal(tree.total_files(), rows.length);
            verifyEntries(wasm, tree, rows);
            const before = graph(wasm, tree);
            start = settled();
            try {
                // This is the first candidate mutation after rebuild: no warm-up abort.
                await open();
                firstOpenRequested = openPlan?.rootStringRequestedBytes;
                firstAvailable = admission.snapshot().ledger.availableBytes;
                await mutate();
                firstMutationRequested = mutationPlan?.peakAdmissionBytes;
                assert.notEqual(tree.candidate_root_hash_hex(), before[0]);
            } catch (error) {
                first = error?.code ?? error?.name ?? "error";
                firstFailure = { code: first, requested: error?.requestedBytes, used: error?.usedBytes, capacity: error?.capacityBytes };
                if (!["CANDIDATE_OPEN_ROOT_ADMISSION_DENIED", "CANDIDATE_MUTATION_OUTPUT_ADMISSION_DENIED"].includes(first)) throw error;
            }
            afterAbort = abort();
            assert.deepEqual(graph(wasm, tree), before);
            verifyEntries(wasm, tree, rows);

            // Make refusal deterministic without raising the limit. The reduced
            // capacity is test-only and reported separately from the real first attempt.
            if (first === "ok") {
                await open();
                const used = admission.snapshot().ledger.usedBytes;
                admission.setCapacity(used);
                try { await mutate(); assert.fail("forced admission refusal unexpectedly succeeded"); }
                catch (error) {
                    assert.equal(error.code, "CANDIDATE_MUTATION_OUTPUT_ADMISSION_DENIED");
                    forced = { requested: error.requestedBytes, capacity: error.capacityBytes, used: error.usedBytes };
                    assert.equal(error.capacityBytes, error.usedBytes);
                } finally { abort(); admission.setCapacity(profile.tuning.transientBudgetBytes); }
                assert.deepEqual(graph(wasm, tree), before);
            }

            if (layout === "across") {
                // Abort an in-flight mutation after its output reservation was
                // granted, then prove deferred retirement returned that charge.
                await open();
                const controller = new AbortController();
                await assert.rejects(api.applyTreeCandidateMutation(tree, "update", JSON.stringify(edits), {
                    ...slices, signal: controller.signal, onCandidateMutated() {},
                    legacy: () => assert.fail("mutation used the legacy path"),
                    onOutputMemoryPlan(plan) {
                        const owner = api.admitCandidateMutationOutput(admission, tree, plan);
                        controller.abort(); cancelledAfterAdmission = true;
                        return owner;
                    },
                }), error => error?.name === "AbortError");
                assert(cancelledAfterAdmission);
                abort();
                assert.deepEqual(graph(wasm, tree), before);
            }

            // Retry at the unchanged 32 MiB recovery limit and commit.
            try {
                await open(); await mutate();
                api.settleTreeCandidateOutputWithAdmission(tree, "commit", admission);
                afterCommit = settled();
            } catch (error) {
                abort();
                errors.push({ variant, layout, count, first: firstFailure, retry: error?.code ?? error?.name });
                console.log(JSON.stringify({ kind: "v1-mutation", variant, layout, count, first, firstFailure,
                    retry: error?.code ?? error?.name, start, afterAbort }));
                continue;
            }
            assert.equal(tree.total_files(), rows.length);
            verifyEntries(wasm, tree, expected);
            const oracle = new wasm.WasmTree("audit-synthetic", "device");
            try {
                oracle.rebuild_from_entries_in_version(1, JSON.stringify(expected));
                assert.deepEqual(graph(wasm, tree), graph(wasm, oracle), "committed graph differs from full reconstruction");
            } finally { oracle.free(); }
            if (first !== "ok") errors.push({ variant, layout, count, first: firstFailure, retry: "ok" });
            console.log(JSON.stringify({ kind: "v1-mutation", variant, layout, count, limit: profile.tuning.transientBudgetBytes,
                start, first, firstFailure, firstOpenRequested, firstAvailable, firstMutationRequested,
                forced, cancelledAfterAdmission, afterAbort, afterCommit,
                rowsVerified: expected.length, retry: "committed" }));
        } finally {
            if (tree.has_candidate()) abort();
            tree.free(); admission.releaseResidentAfterFree(tree);
            const state = admission.snapshot();
            assert.equal(state.ledger.usedBytes, 0); assert.equal(state.privateAttempts, 0); assert.equal(state.retiringOwners, 0);
            assert.equal(budget.snapshot().usedBytes, 0); budget.close();
            const moduleAfter = wasm.wasm_memory_snapshot();
            assert(moduleAfter.enabled && moduleAfter.counters_valid && !moduleAfter.precision_lost);
            // The first cold cycle can leave a module-wide live allocation;
            // its attribution is unknown. Fence subsequent cycles against
            // any further live-requested growth without claiming it was freed.
            if (steadyModule) {
                assert.equal(moduleBefore.live_requested_bytes, steadyModule.live_requested_bytes);
                assert.equal(moduleAfter.live_requested_bytes, steadyModule.live_requested_bytes);
                assert.equal(moduleBefore.live_allocations, steadyModule.live_allocations);
                assert.equal(moduleAfter.live_allocations, steadyModule.live_allocations);
            } else steadyModule = moduleAfter;
            console.log(JSON.stringify({ kind: "v1-release", variant, layout, count,
                liveRequestedBefore: moduleBefore.live_requested_bytes, liveRequestedAfter: moduleAfter.live_requested_bytes,
                liveAllocationsBefore: moduleBefore.live_allocations, liveAllocationsAfter: moduleAfter.live_allocations,
                linearMemoryBytesAfter: moduleAfter.linear_memory_bytes }));
        }
    }
    assert.deepEqual(errors, [], "V1 first mutation or retry failed at the 32 MiB recovery limit");
}
