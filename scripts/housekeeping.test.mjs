// Isolated command recorder: no real Docker, Cargo, curl, server, or user data.
import { mkdtempSync, mkdirSync, copyFileSync, writeFileSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { spawnSync } from "node:child_process";
import assert from "node:assert/strict";

const temp = mkdtempSync(join(tmpdir(), "obsetync-housekeeping-test-"));
try {
    const root = join(temp, "проект 1"), bin = join(temp, "bin"), backup = join(temp, "backup"), log = join(temp, "calls");
    for (const dir of [root, bin, backup, join(root, "data"), join(root, "scripts")]) mkdirSync(dir);
    for (const name of ["housekeeping.sh", "e2e-isolated.sh", "wait-e2e-health.sh"]) copyFileSync(resolve("scripts", name), join(root, "scripts", name));
    const image = `sha256:${"a".repeat(64)}`;
    writeFileSync(join(bin, "docker"), `#!/usr/bin/env bash
printf '%s\\n' "$*" >> "$MOCK_LOG"
if [[ "$*" == *' compose '* && -n "\${OBSETYNC_E2E_IMAGE:-}" ]]; then printf 'compose-image %s\\n' "$OBSETYNC_E2E_IMAGE" >> "$MOCK_LOG"; fi
case "$*" in
  *' inspect obsetync-server') printf '%s' "$MOCK_CONTAINER" ;;
  *' config --format json') printf '%s' "$MOCK_CONFIG" ;;
  *' volume inspect '*) exit 1 ;;
  *' inspect-backup '*) exit "\${MOCK_BACKUP_FAIL:-0}" ;;
  *' clear-vault-data '*) exit "\${MOCK_CLEAR_FAIL:-0}" ;;
  *' ps -aq') printf '%s' "\${MOCK_EXISTING:-}" ;;
  *' image ls '*) printf '%s' "\${MOCK_IMAGE_EXISTING:-}" ;;
  *' build --target server '*) exit "\${MOCK_BUILD_FAIL:-0}" ;;
  *' up -d --pull never') exit "\${MOCK_UP_FAIL:-0}" ;;
  *' down -v --remove-orphans') exit "\${MOCK_DOWN_FAIL:-0}" ;;
  *' image rm '*) exit "\${MOCK_IMAGE_RM_FAIL:-0}" ;;
esac
`, { mode: 0o755 });
    writeFileSync(join(bin, "stat"), `#!/usr/bin/env bash
if [[ "\${MOCK_ROOTLESS:-}" == 1 && "$*" == *"/run/user/$(id -u)/docker.sock" ]]; then
  printf 'socket %s' "\${MOCK_SOCKET_UID:-$(id -u)}"; exit 0
fi
exec /usr/bin/stat "$@"
`, { mode: 0o755 });
    writeFileSync(join(bin, "curl"), `#!/bin/sh
printf 'curl %s\\n' "$*" >> "$MOCK_LOG"
printf 200
`, { mode: 0o755 });
    writeFileSync(join(bin, "cargo"), `#!/usr/bin/env bash
for variable in OBSETYNC_E2E_BASE OBSETYNC_E2E_ADMIN OBSETYNC_E2E_ADMIN_PASSWORD OBSETYNC_ADMIN_PASSWORD OBSETYNC_SERVER_IMAGE OBSETYNC_E2E_IMAGE DOCKER_CONTEXT DOCKER_HOST DOCKER_TLS_VERIFY DOCKER_CERT_PATH BUILDX_BUILDER BUILDKIT_HOST; do
  if [[ -v $variable ]]; then echo "Inherited $variable" >&2; exit 2; fi
done
[[ $no_proxy == *127.0.0.1* && $NO_PROXY == *127.0.0.1* ]] || exit 3
printf 'cargo %s\\n' "$*" >> "$MOCK_LOG"
exit "\${MOCK_CARGO_FAIL:-0}"
`, { mode: 0o755 });
    const data = { Destination: "/data", Type: "bind", Source: join(root, "data"), RW: true };
    const labels = { "com.docker.compose.project": "demo", "com.docker.compose.service": "server", "com.docker.compose.oneoff": "False" };
    const container = { Name: "/obsetync-server", Image: image, Mounts: [data],
        Config: { Labels: labels, Cmd: ["run", "--data-dir", "/data"] }, HostConfig: { Tmpfs: { "/tmp": "size=16m" } } };
    const env = { ...process.env, PATH: `${bin}:${process.env.PATH}`, MOCK_LOG: log,
        MOCK_CONTAINER: JSON.stringify([container]),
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
    const tmp = { Destination: "/tmp", Type: "tmpfs" };
    const inspect = overrides => JSON.stringify([{ ...container, ...overrides }]);
    for (const invalid of [
        inspect({ Mounts: [data, { Destination: "/data/vaults", Type: "volume" }] }),
        inspect({ HostConfig: { Tmpfs: { "/data/content": "size=16m" } } }),
        ...[undefined, null, {}, [], [null], [data, data], [data, {}], [data, tmp, tmp], [{ ...data, RW: false }],
            [{ ...data, Source: backup }], [data, { Type: "bind", Destination: "/tmp" }]].map(Mounts => inspect({ Mounts })),
        "", "{}", "[]", JSON.stringify([container, container]), inspect({ Name: "/other" }),
        inspect({ Config: { ...container.Config, Cmd: ["run", "--data-dir", "/data/other"] } }),
        ...[["project", "other"], ["service", "other"], ["oneoff", "True"], ["service", undefined]].map(([key, value]) =>
            inspect({ Config: { ...container.Config, Labels: { ...labels, [`com.docker.compose.${key}`]: value } } })),
    ]) {
        const result = run("housekeeping.sh", ["clean-server", confirmation], { MOCK_CONTAINER: invalid });
        assert.equal(result.status, 2, `unexpected container accepted: ${invalid}`);
        assert.equal(calls(), "--host unix:///var/run/docker.sock inspect obsetync-server\n");
        writeFileSync(log, "");
    }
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
    const ok = run("housekeeping.sh", ["clean-server", confirmation], {
        MOCK_CONTAINER: inspect({ Mounts: [tmp, data], HostConfig: {} }),
    });
    assert.equal(ok.status, 0, ok.stderr);
    const lines = calls().trim().split("\n");
    assert(lines[0].includes("inspect obsetync-server") && lines[1].includes("inspect-backup"));
    assert(lines[2].includes("config --format json") && lines[3].endsWith("stop server") && lines[4].includes("clear-vault-data") && lines[5].endsWith("start server"));
    assert(lines[4].includes("dst=/backup,readonly") && lines[4].includes("dst=/data") &&
        lines[4].includes("--backup-dir /backup --confirm-clear /data"));
    writeFileSync(log, "");
    const e2e = run("e2e-isolated.sh", [], {
        OBSETYNC_E2E_BASE: "http://sync.invalid", OBSETYNC_E2E_ADMIN: "http://admin.invalid",
        OBSETYNC_E2E_ADMIN_PASSWORD: "unrelated-fixture", OBSETYNC_ADMIN_PASSWORD: "unrelated-fixture",
        OBSETYNC_SERVER_IMAGE: "unrelated:test", OBSETYNC_E2E_IMAGE: "unrelated:test", DOCKER_CONTEXT: "unrelated",
        DOCKER_TLS_VERIFY: "1", DOCKER_CERT_PATH: "/unrelated",
        BUILDX_BUILDER: "unrelated", BUILDKIT_HOST: "tcp://builder.invalid:1234",
        DOCKER_HOST: "tcp://docker.invalid:2375", NO_PROXY: "", no_proxy: "",
    });
    assert.equal(e2e.status, 0, e2e.stderr);
    const e2elines = calls().trim().split("\n");
    const up = e2elines.find(x => x.endsWith(" up -d --pull never"));
    const down = e2elines.find(x => x.endsWith(" down -v --remove-orphans"));
    const p = up.match(/ -p (obsetync-e2e-[a-z0-9]+) /)[1];
    const build = e2elines.find(x => x.endsWith(` build --target server --tag obsetync/server:${p} ${root}`));
    assert(down.includes(` -p ${p} `));
    assert(build && e2elines.indexOf(build) < e2elines.indexOf(up));
    assert(e2elines.every(line => /^(?:cargo |curl |compose-image |--host unix:\/\/\/var\/run\/docker\.sock )/.test(line)));
    assert(e2elines.filter(x => x.startsWith("compose-image ")).every(x => x === `compose-image obsetync/server:${p}`));
    assert(e2elines.some(x => x.endsWith(` image rm obsetync/server:${p}`)));
    assert(e2elines.some(x => x.startsWith("curl ") && x.endsWith(" http://127.0.0.1:27282/health")));
    assert(e2elines.includes("cargo test -p e2e-tests --features e2e --locked -- --test-threads=1 --nocapture"));
    const compose = readFileSync(resolve("docker-compose.e2e.yml"), "utf8");
    assert.doesNotMatch(compose, /^\s*container_name:/m);
    assert.equal(compose.match(/^\s*image: \$\{OBSETYNC_E2E_IMAGE:-obsetync\/server:local\}$/gm)?.length, 2);
    writeFileSync(log, "");
    assert.equal(run("e2e-isolated.sh", [], { MOCK_ROOTLESS: "1" }).status, 0);
    assert(calls().includes(`--host unix:///run/user/${process.getuid()}/docker.sock compose`), "rootless local socket is selected");
    writeFileSync(log, "");
    assert.equal(run("e2e-isolated.sh", [], { MOCK_ROOTLESS: "1", MOCK_SOCKET_UID: "999999999" }).status, 0);
    assert(calls().includes("--host unix:///var/run/docker.sock compose"), "another user's socket is rejected");
    writeFileSync(log, "");
    assert.notEqual(run("e2e-isolated.sh", [], { MOCK_IMAGE_EXISTING: "occupied" }).status, 0);
    assert(!calls().includes(" build --target") && !calls().includes("down -v"));
    writeFileSync(log, "");
    assert.equal(run("e2e-isolated.sh", [], { MOCK_BUILD_FAIL: "4" }).status, 4);
    assert(!calls().includes(" up -d") && !calls().includes("down -v"));
    writeFileSync(log, "");
    assert.equal(run("e2e-isolated.sh", [], { MOCK_UP_FAIL: "5" }).status, 5);
    assert(!calls().includes("curl ") && !calls().includes("cargo ") && calls().includes("down -v"));
    writeFileSync(log, "");
    assert.equal(run("e2e-isolated.sh", [], { MOCK_CARGO_FAIL: "6" }).status, 6);
    assert(calls().includes("down -v"));
    writeFileSync(log, "");
    assert.equal(run("e2e-isolated.sh", [], { MOCK_DOWN_FAIL: "7" }).status, 7);
    assert(!calls().includes(" image rm "), "retain image when project cleanup fails");
    writeFileSync(log, "");
    assert.equal(run("e2e-isolated.sh", [], { MOCK_IMAGE_RM_FAIL: "8" }).status, 8);
    writeFileSync(log, "");
    assert.equal(run("e2e-isolated.sh", [], { OBSETYNC_E2E_KEEP: "1" }).status, 0);
    assert(!calls().includes("down -v") && !calls().includes(" image rm "), "debug project and image must be retained on request");
    writeFileSync(log, "");
    assert.notEqual(run("e2e-isolated.sh", [], { MOCK_EXISTING: "container" }).status, 0);
    assert(!calls().includes("down -v"), "preexisting project must not be deleted");
    console.log("housekeeping.test: previews, confirmation, backup, sequencing and isolated E2E passed");
} finally { rmSync(temp, { recursive: true, force: true }); }
