// Isolated command recorder: no real Docker, Cargo, curl, server, or user data.
import { mkdtempSync, mkdirSync, copyFileSync, writeFileSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { spawnSync } from "node:child_process";
import assert from "node:assert/strict";

const temp = mkdtempSync(join(tmpdir(), "obsetync-housekeeping-test-"));
try {
    const root = join(temp, "project"), bin = join(temp, "bin"), backup = join(temp, "backup"), log = join(temp, "calls");
    for (const dir of [root, bin, backup, join(root, "data"), join(root, "scripts")]) mkdirSync(dir);
    for (const name of ["housekeeping.sh", "e2e-isolated.sh", "wait-e2e-health.sh"]) copyFileSync(resolve("scripts", name), join(root, "scripts", name));
    const image = `sha256:${"a".repeat(64)}`;
    writeFileSync(join(bin, "docker"), `#!/usr/bin/env bash
printf '%s\\n' "$*" >> "$MOCK_LOG"
case "$*" in
  *' inspect obsetync-server') printf '%s' "$MOCK_CONTAINER" ;;
  *' config --format json') printf '%s' "$MOCK_CONFIG" ;;
  *' volume inspect '*) exit 1 ;;
  *' inspect-backup '*) exit "\${MOCK_BACKUP_FAIL:-0}" ;;
  *' clear-vault-data '*) exit "\${MOCK_CLEAR_FAIL:-0}" ;;
  *' ps -aq') printf '%s' "\${MOCK_EXISTING:-}" ;;
esac
`, { mode: 0o755 });
    writeFileSync(join(bin, "curl"), "#!/bin/sh\nprintf 200\n", { mode: 0o755 });
    writeFileSync(join(bin, "cargo"), "#!/bin/sh\nprintf '%s\\n' cargo >> \"$MOCK_LOG\"\n", { mode: 0o755 });
    const env = { ...process.env, PATH: `${bin}:${process.env.PATH}`, MOCK_LOG: log,
        MOCK_CONTAINER: JSON.stringify([{ Config: { Labels: { "com.docker.compose.project": "demo" } }, Mounts: [{ Destination: "/data", Type: "bind", Source: join(root, "data") }], Image: image }]),
        MOCK_CONFIG: JSON.stringify({ services: { server: { image, container_name: "obsetync-server", volumes: [{ target: "/data", type: "bind", source: join(root, "data") }] } } }),
        OBSETYNC_CONFIRM: "", OBSETYNC_PROJECT: "demo", OBSETYNC_BACKUP: backup, OBSETYNC_E2E_KEEP: "" };
    const run = (script, args = [], overrides = {}) => spawnSync("bash", [join(root, "scripts", script), ...args], { cwd: root, env: { ...env, ...overrides }, encoding: "utf8" });
    const calls = () => readFileSync(log, "utf8");
    writeFileSync(log, "");
    assert.equal(run("housekeeping.sh", ["clean-server"]).status, 0);
    assert.equal(run("housekeeping.sh", ["e2e-down"]).status, 0);
    assert.equal(calls(), "", "preview must not call docker");
    assert.notEqual(run("housekeeping.sh", ["clean-server", "wrong"]).status, 0);
    assert.equal(calls(), "");
    const confirmation = `clean-server:demo:${root}/data`;
    assert.notEqual(run("housekeeping.sh", ["clean-server", confirmation], { OBSETYNC_BACKUP: join(root, "data") }).status, 0);
    assert.equal(calls(), "");
    assert.notEqual(run("housekeeping.sh", ["clean-server", confirmation], { MOCK_BACKUP_FAIL: "1" }).status, 0);
    assert(!calls().includes(" stop server"), "failed inspection must not stop server");
    writeFileSync(log, "");
    const changed = JSON.stringify({ services: { server: { image, container_name: "obsetync-server", volumes: [{ target: "/data", type: "bind", source: join(root, "data") }, { target: "/extra", type: "bind", source: backup }] } } });
    assert.notEqual(run("housekeeping.sh", ["clean-server", confirmation], { MOCK_CONFIG: changed }).status, 0);
    assert(!calls().includes(" stop server"), "unexpected mount must not stop server");
    writeFileSync(log, "");
    assert.notEqual(run("housekeeping.sh", ["clean-server", confirmation], { MOCK_CLEAR_FAIL: "1" }).status, 0);
    assert(calls().includes("stop server") && !calls().includes(" start server"), "failed comparison should leave server stopped");
    writeFileSync(log, "");
    assert.equal(run("housekeeping.sh", ["clean-server"], { OBSETYNC_CONFIRM: confirmation }).status, 0);
    assert.equal(calls(), "", "environment variables cannot confirm a reset");
    const ok = run("housekeeping.sh", ["clean-server", confirmation]);
    assert.equal(ok.status, 0, ok.stderr);
    const lines = calls().trim().split("\n");
    assert(lines[0].includes("inspect obsetync-server") && lines[1].includes("inspect-backup"));
    assert(lines[2].includes("config --format json") && lines[3].endsWith("stop server") && lines[4].includes("clear-vault-data") && lines[5].endsWith("start server"));
    assert(lines[4].includes("dst=/backup,readonly") && lines[4].includes("dst=/data") &&
        lines[4].includes("--backup-dir /backup --confirm-clear /data"));
    writeFileSync(log, "");
    const e2e = run("e2e-isolated.sh");
    assert.equal(e2e.status, 0, e2e.stderr);
    const e2elines = calls().trim().split("\n");
    const up = e2elines.find(x => x.endsWith(" up -d"));
    const down = e2elines.find(x => x.endsWith(" down -v --remove-orphans"));
    const p = up.match(/ -p (obsetync-e2e-[a-z0-9]+) /)[1];
    assert(down.includes(` -p ${p} `));
    assert(e2elines.includes("cargo"));
    writeFileSync(log, "");
    assert.notEqual(run("e2e-isolated.sh", [], { MOCK_EXISTING: "container" }).status, 0);
    assert(!calls().includes("down -v"), "preexisting project must not be deleted");
    console.log("housekeeping.test: previews, confirmation, backup, sequencing and isolated E2E passed");
} finally { rmSync(temp, { recursive: true, force: true }); }
