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

function show(name, rows, fields, count = 3) {
    assert.deepEqual(rows.map(r => r.run).sort((a, b) => a - b), Array.from({ length: count }, (_, i) => i + 1), name);
    const medians = fields.split(" ").map(field => {
        const values = rows.map(r => r[field]);
        assert(values.every(Number.isFinite), name + " " + field);
        values.sort((a, b) => a - b);
        return field + "=" + (values[Math.floor((count - 1) / 2)] + values[Math.floor(count / 2)]) / 2;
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

// 2.13.1 compared with the pre-change tree, separately from the earlier prototypes.
const received = read("v2-first", 218, r => r.n > 0 && r.exact_twice === r.n && r.peak_callbacks <= 64 &&
    r.cold_reads === r.n && r.cold_stat === 2 * r.n && r.cold_requests > 0 && r.cold_cpu_ms > 0 &&
    r.peak_managed_B <= r.managed_limit_B && r.peak_transient_B <= r.transient_limit_B &&
    (r.v === "ref" ? r.poll_req === 2 * r.polls : r.poll_req === r.polls && r.poll_B === 0) &&
    ((r.preview_ms > 0) === (r.v === "on" && r.n !== 3047)));
assert.deepEqual(received.filter(r => r.sample === "large-recovery" && r.n === 33807 &&
    r.profile === "recovery" && r.peak_callbacks <= 32).map(r => r.v).sort(), ["on", "ref"]);
const desktop = read("v2-desktop", 48, r => r.files === 4096 && r.bytes === 4096 && r.checked === 4166 &&
    r.exact === 1 && r.pending === 0 && r.stage_ms > 0);
const preview = read("v2-preview", 72, r => r.reads >= 256 && r.confirmed_ms > 0 &&
    (r.v === "on" ? r.preview_ms > 0 && r.preview_ms < r.last_ms : r.preview_ms === null));
const ui = read("v2-browser", 52, r => r.data_sockets > 0 && r.reads >= 2 * r.n &&
    r.confirmed_ms > 0 && r.batch <= (r.v === "ref" ? 64 : 128) &&
    (!r.sample.endsWith("typing") || r.p95_typed > 0 && r.p95_control > 0) &&
    (r.sample !== "preview" || r.v === "ref" || r.preview_ms > 0 && r.preview_ms < r.last_ms));
read("v2-resume", 24, r => r.cycles === 1 && r.pulls === 1 && r.reconciles === 1 &&
    r.content > 0 && r.chunks > 0 && r.pending === 0 && r.journal === 0 && r.confirmed === 1);
read("v2-idle", 24, r => r.seconds >= 185 && r.diff === (r.mode === "no-ws" ? 6 : 1) &&
    (r.v === "ref" ? r.root === r.diff : r.status_timer === 0 && r.root === 0 && r.written_B === 0));
read("v2-replay", 22, r => r.cut > 0 && r.cut < r.n && r.journal_at_cut >= 1 &&
    r.confirmed === 1 && r.pending === 0 && r.journal === 0 && r.peers === 2 &&
    (r.test !== "settled" || r.manual === 0) && (r.test !== "interrupt" || r.manual === 1));
const start = read("v2-start", 66, r =>
    ((r.engine === "webkit" && r.n === 33807 && r.pages === 12) ||
        (["webkit", "chromium"].includes(r.engine) && r.n === 10000 && r.pages === 2)) &&
    r.first_ms > 0 && (["ref", "off"].includes(r.v) ? r.preview_ms === null : r.preview_ms > 0 && r.preview_ms < r.first_ms));
const vault = read("v2-vault", 22, r => r.n === 33807 && r.reads >= 2 * r.n &&
    (["quiet", "warmup"].includes(r.series) ? r.write_ms > 0 && r.echo_ms > 0 && r.fetch_ms > 0 : r.engine === "webkit") &&
    r.first_ms > 0 && r.last_ms < r.confirmed_ms && r.batch <= (r.v === "on" ? 128 : 64) &&
    (r.v === "on" ? r.preview_ms > 0 && r.preview_ms < r.last_ms : r.preview_ms === null));
for (const v of ["base", "new", "ref", "on", "off"]) {
    const times = ["ref", "off"].includes(v) ? "first_ms" : "preview_ms first_ms";
    show("WebKit 33807 start " + v, start.filter(r => r.n === 33807 && r.v === v), times, 6);
    if (v !== "base" && v !== "new") for (const engine of ["chromium", "webkit"]) {
        show(engine + " 10000 start " + v, start.filter(r => r.n === 10000 && r.v === v && r.engine === engine), times, 6);
    }
}
const probes = read("v2-probes", 68, r => r.n === 1024 && r.stats >= r.n && r.reads === 2 * r.n &&
    r.preview_ms > 0 && r.preview_ms < r.last_ms && r.first_ms > 0 && r.last_ms <= r.startup_ms &&
    r.startup_ms <= r.confirmed_ms && r.max_batch <= 128 && r.peak_managed_B > 0 && r.peak_managed_B <= 16 * 1024 * 1024 + 1024);
for (const engine of ["webkit", "chromium"]) {
    for (const series of ["mixed", "hint", "paired"]) {
        if (series === "paired" && engine !== "webkit") continue;
        const variants = series === "mixed" ? ["base", "hints", "batch", "both"] :
            ["base", series === "hint" ? "new" : "batch"];
        for (const v of variants) {
            show([series, engine, v].join(" "), probes.filter(r => r.series === series && r.engine === engine && r.v === v),
                "stats reads requests writes startup_ms", series === "mixed" ? 4 : 6);
        }
    }
}
const adapter = read("v2-adapter", 8, r => r.n === 512 && r.reads === 2 * r.n && r.peak_callbacks <= 64 &&
    r.exact_twice === r.n && r.first_ms > 0 && r.receive_ms > r.first_ms && r.peak_managed_B === 8389025);
for (const v of ["base", "new"]) show("adapter " + v, adapter.filter(r => r.v === v), "receive_ms stats requests", 4);
const pacing = read("v2-pacing", 24, r => r.n === 2048 && r.exact_twice === r.n && r.reads === 2 * r.n &&
    r.peak_callbacks <= 64 && r.peak_managed_B === 8389028 && r.first_ms > 0 && r.receive_ms > r.first_ms);
for (const scenario of ["none", "http", "burst", "contention"]) {
    const rows = pacing.filter(r => r.scenario === scenario);
    for (const v of ["old", "new"]) {
        show("pacing " + scenario + " " + v, rows.filter(r => r.v === v),
            "receive_ms cpu_ms heartbeat_p95_ms requests writes peak_managed_B");
    }
    const gains = rows.filter(r => r.v === "new").map(r => {
        const before = rows.find(b => b.v === "old" && b.run === r.run);
        assert(r.slot + before.slot === 3);
        return 100 * (1 - r.receive_ms / before.receive_ms);
    });
    console.log("paired " + scenario, gains.sort((a, b) => a - b)[1].toFixed(2) + "%");
    for (const row of rows) {
        if (scenario === "none" || scenario === "http") { assert.equal(row.trace, "-"); continue; }
        const batches = row.trace.split(",").map(s => s.split("x").map(Number));
        assert.equal(batches[0][0], 64);
        assert.equal(batches.reduce((n, [files]) => n + files, 0), row.n);
        assert(batches.every(([files, writes]) => [64, 128].includes(files) && writes >= 1 && writes <= 8));
        if (row.v === "new" && scenario === "contention") {
            const reduced = batches.findIndex(([, writes]) => writes === 4);
            assert(reduced > 0 && batches.slice(reduced + 1).some(([, writes]) => writes === 8));
        }
    }
}

const incoming = read("v2-incoming", 24, r => r.n === 33807 && r.panel_ms > 0 && r.search_ms > 0 &&
    r.tap_ms > 0 && r.total_ms >= r.tap_ms + r.search_ms && r.search_pages === 12 && r.tap_pages === 1 &&
    r.visible_at_click < r.visible_at_open && r.visible_at_open < r.n && r.selected_order === r.visible_at_open &&
    (r.sample === "held" ? r.selected_order === 1 : r.visible_at_click === 64 && r.selected_order === 65));
for (const build of ["prototype", "9537fb6"]) for (const sample of ["live", "held"]) {
    for (const engine of ["chromium", "webkit"]) {
        show([build, sample, engine].join(" "), incoming.filter(r =>
            r.build === build && r.sample === sample && r.engine === engine), "panel_ms search_ms tap_ms total_ms");
    }
}
const outage = read("v2-outage", 84, r => r.n === (r.offset === "sweep" ? 240 : 1) && r.fail_min > 0);
for (const r of outage.filter(x => x.v === "new")) {
    const ref = outage.find(x => x.v === "ref" && x.offset === r.offset && x.signal === r.signal && x.run === r.run);
    assert(r.fail_max * 2 <= ref.fail_min && r.head_max_ms <= ref.head_max_ms);
}
for (const v of ["ref", "on"]) {
    show("desktop quiet " + v, desktop.filter(r => r.series === "quiet" && r.v === v), "first_root_ms stage_ms checked", 6);
    show("WebKit 33807 " + v, vault.filter(r => r.series === "candidate" && r.v === v),
        "first_ms startup_ms downloads writes peak_managed_B");
    for (const series of ["initial", "checked", "candidate"]) {
        const scope = r => r.series === series && r.v === v;
        show(`desktop ${series} ${v}`, desktop.filter(scope), "first_root_ms stage_ms checked", 6);
        for (const sample of ["tiny", "newest", "large", "mixed", "recovery"]) {
            show(`${series} ${sample} ${v}`, received.filter(r => scope(r) && r.sample === sample),
                "first_ms receive_ms requests writes peak_managed_B poll_B");
        }
    }
    for (const engine of ["chromium", "webkit"]) {
        const long = vault.filter(r => r.series === "quiet" && r.engine === engine && r.v === v);
        show(`${engine} quiet 33807 ${v}`, long, "first_ms startup_ms downloads writes peak_managed_B write_ms echo_ms fetch_ms" +
            (v === "on" ? " preview_ms" : ""));
        const rows = ui.filter(r => r.engine === engine && r.v === v);
        show(`${engine} quiet ${v}`, rows.filter(r => r.sample === "quiet"), "first_ms startup_ms downloads");
        show(`${engine} typing ${v}`, rows.filter(r => r.sample === "typing"), "p95_control p95_typed");
    }
}
for (const v of ["ref", "on", "off"]) {
    show("disk quiet 33807 " + v, received.filter(r => r.series === "quiet" && r.v === v && r.n === 33807),
        "first_ms receive_ms requests writes peak_managed_B poll_B cold_ms cold_reads cold_cpu_ms" + (v === "on" ? " preview_ms" : ""));
}
for (const series of ["initial", "checked", "candidate"]) {
    for (const v of ["ref", "on", "off"]) {
        const scope = r => r.series === series && r.v === v;
        if (series !== "candidate") for (const engine of ["chromium", "webkit"]) {
            show(`preview ${series} ${engine} ${v}`, preview.filter(r => scope(r) && r.engine === engine),
                v === "on" ? "preview_ms first_ms startup_ms" : "first_ms startup_ms", 6);
        }
        for (const delay of ["none", "http", "adapter", "vault"]) {
            show(`${series} ${delay} ${v}`, received.filter(r => scope(r) && r.sample === "latency-" + delay),
                "receive_ms requests");
        }
    }
}
