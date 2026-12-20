import { strict as assert } from "node:assert";
import test from "node:test";
import { acceptedProbeGeneration } from "./lib/native-root-probe-capture.mjs";

test("full scan cut proves the same callback generation; newer callbacks supersede older ones", () => {
    const probes = [{ id: 11, epoch: "e", hash: "old" }, { id: 14, epoch: "e", hash: "new" }];
    const entry = { action: "upsert", hash: "new" };
    assert.equal(acceptedProbeGeneration(probes, [], "e", 14, entry), probes[1]);
    const scan = [{ id: 22, epoch: "e", action: "modified", hash: "new" }];
    assert.equal(acceptedProbeGeneration(probes, scan, "e", 22, entry), probes[1]);
    assert.equal(acceptedProbeGeneration(probes, scan, "e", 22, { ...entry, hash: "old" }), null);
    assert.equal(acceptedProbeGeneration(probes, scan, "e", 21, entry), null);
    assert.equal(acceptedProbeGeneration(probes, scan, "other", 22, entry), null);
    assert.equal(acceptedProbeGeneration(probes, [{ ...scan[0], hash: "old" }], "e", 22, entry), null);
    assert.equal(acceptedProbeGeneration(probes, [{ ...scan[0], action: "deleted" }], "e", 22, entry), null);
    assert.equal(acceptedProbeGeneration(probes, scan, "e", 22, { action: "delete" }), null);
    assert.equal(acceptedProbeGeneration(probes, scan, "e", 10, entry), null);
});

test("same-content callbacks remain separate generations, and a later callback cannot explain an earlier cut", () => {
    const probes = [{ id: 2, epoch: "e", hash: "x" }, { id: 7, epoch: "e", hash: "x" }];
    const entry = { action: "upsert", hash: "x" };
    assert.equal(acceptedProbeGeneration(probes, [], "e", 2, entry), probes[0]);
    assert.equal(acceptedProbeGeneration(probes, [{ id: 5, epoch: "e", action: "created", hash: "x" }], "e", 5, entry), probes[0]);
    assert.equal(acceptedProbeGeneration(probes, [{ id: 9, epoch: "e", action: "created", hash: "x" }], "e", 9, entry), probes[1]);
});
