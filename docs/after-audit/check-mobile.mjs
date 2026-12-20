// Recompute the headline medians from the published aggregates, offline.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

function read(name, count, valid) {
    const file = new URL(`mobile-${name}.tsv`, import.meta.url);
    const [keys, ...rows] = readFileSync(file, "utf8").trimEnd().split(/\r?\n/).map(line => line.split("\t"));
    assert.equal(rows.length, count, name);
    return rows.map((cells, i) => {
        assert.equal(cells.length, keys.length, name);
        const row = Object.fromEntries(keys.map((k, j) => {
            const v = cells[j];
            return [k, v === "" ? null : Number.isFinite(+v) ? +v : v];
        }));
        assert(valid(row), `${name} line ${i + 2}`);
        return row;
    });
}

function show(name, rows, fields) {
    assert.deepEqual(rows.map(r => r.run).sort(), [1, 2, 3], name);
    const medians = fields.split(" ").map(field => {
        const values = rows.map(r => r[field]);
        assert(values.every(Number.isFinite), name + " " + field);
        return field + "=" + values.sort((a, b) => a - b)[1];
    });
    console.log(name, ...medians);
}

const first = read("first", 93, r => r.count > 0 && r.exact_twice === r.count);
const browser = read("browser-pull", 42, r => [128, 10000].includes(r.count) &&
    r.verified_each_peer === (r.count === 10000 ? 10001 : 128));
for (const batch of [64, 128]) {
    show("Node " + batch, first.filter(r => r.series === "large" && r.initial === "empty" && r.batch === batch),
        "first_index_ms target_index_ms total_ms req state_writes");
    show("WebKit " + batch, browser.filter(r => r.engine === "webkit" && r.count === 10000 && r.batch === batch),
        "after_manual_ms state_writes typing_p95_ms");
}
show("Preview", first.filter(r => r.series === "validation" && r.initial === "inline"), "preview_ms preview_req preview_rx");

const polls = read("polls", 21, r => r.polls === 128 && r.snapshot_pages > 0);
show("Polls", polls.filter(r => r.series === "large" && r.batch === 64 && r.initial === "empty"),
    "req probe_req state_writes state_write_bytes snapshot_poll_write_bytes");
const idle = read("idle", 39, r => r.confirmed === 1 && r.vault_calls === 0);
for (const scenario of ["detached", "detached-events"]) {
    show(scenario, idle.filter(r => r.engine === "webkit" && r.scenario === scenario), "renders pulls state_write_bytes");
}
const saved = r => r.pending_end === 0 && r.exact === 1;
const edits = read("return", 12, saved);
show("Offline", edits.filter(r => r.scenario === "offline_slow"), "ack_after_resume_ms commits");
const typing = read("typing", 12, saved);
for (const scenario of ["normal_slow", "grouped_slow"]) {
    show(scenario, typing.filter(r => r.scenario === scenario), "http_requests commits last_ack_after_last_edit_ms");
}
read("resume", 90, r => r.count > 0 && r.checked_contents === r.count && r.content_uploaded === 0);

const foreground = read("foreground", 66, r => r.confirmed === 1);
for (const series of ["control", "once"]) {
    for (const mode of ["default", "no-ws"]) {
        const rows = foreground.filter(r => r.series === series && r.phase === "resume" && r.scenario === mode);
        assert.equal(rows.length, 6);
        for (const r of rows) {
            assert(r.hidden_ms >= 32000 && Number.isFinite(r.hidden_state_writes) && Number.isFinite(r.state_writes));
            if (series === "once") assert(r.http_diff === 1 && r.http_root === 1 && r.check_content === 1 && r.check_index === 1);
            r.total_writes = r.hidden_state_writes + r.state_writes;
        }
        show(`WebKit ${series} ${mode}`, rows.filter(r => r.engine === "webkit"), "http_diff check_content total_writes");
    }
}
