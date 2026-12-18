// Linux, isolated loopback, three synthetic files. Never takes a vault path or a service URL.
// Usage from repository root: node docs/audit-1.13.1/restore.mjs <unpacked obsetync/> <trusted binary>
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { asModule, deviceApi, publish, publishedWasm } from "./native.mjs";
import { cp, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { setTimeout as delay } from "node:timers/promises";

assert.equal(process.argv.length, 4, "Pass unpacked plugin directory and trusted server binary");
const binaryPath = resolve(process.argv[3]);
const wasm = await publishedWasm(process.argv[2]);
globalThis.WebSocket = undefined;

// Add two lifecycle hooks to the test harness in memory. Keep its process teardown,
// random loopback ports, endpoint restrictions and private-directory checks intact.
const fixture = pathToFileURL(resolve("plugin/scripts/lib/native-root-server.mjs"));
let source = await readFile(fixture, "utf8");
function replaceOnce(needle, replacement) {
    assert.equal(source.split(needle).length, 2, "Fixture changed. Review lifecycle hooks.");
    source = source.replace(needle, () => replacement);
}
replaceOnce("import.meta.url", JSON.stringify(fixture.href));
replaceOnce("{ binaryPath = DEFAULT_BINARY }", "{ binaryPath = DEFAULT_BINARY, restore, save }");
replaceOnce('owner = launch(binary, ["init", "--data-dir", directory]);',
    'if (restore) await restore(directory); else { owner = launch(binary, ["init", "--data-dir", directory]);');
replaceOnce("const config = JSON.parse", "} const config = JSON.parse");
replaceOnce("await removeFixture(directory);",
    "try { if (save && owner) await save(directory); } finally { await removeFixture(directory); }");
const { startNativeRootServer } = await asModule(source);
const temp = await mkdtemp("/tmp/obsetync-audit-backup-");
const vault = "fixture-vault", versions = [];
const transport = {};
let enrollment;
async function session(input, output, test) {
    const restore = input && (async dir => {
        assert.deepEqual(await readdir(dir), []);
        await cp(join(temp, input), dir, { recursive: true, force: false });
        const path = join(dir, "config.json");
        const config = JSON.parse(await readFile(path, "utf8"));
        await writeFile(path, JSON.stringify({ ...config, data_dir: dir }));
    });
    const save = output && (dir => cp(dir, join(temp, output), { recursive: true, force: false, errorOnExist: true }));
    const server = await startNativeRootServer({ binaryPath, restore, save });
    try {
        enrollment ??= await server.enroll("Fixture");
        const api = deviceApi(server, enrollment, transport);
        await api.negotiateTreeVersion(vault);
        await test(api, server);
    } finally { await server.close(); }
}

async function record(api, n) {
    const expected = { "one.md": "note " + n, ["Журнал/" + "архив/".repeat(10) + "Заметка.md"]: "Пример", "three.txt": "text " + n };
    versions.push(await publish(wasm, api, vault, enrollment.device_id, expected, n, versions.at(-1)?.root ?? ""));
}

async function verifyTar(server, { root, expected }) {
    const response = await server.requestUrl(`${server.adminUrl}/admin/vaults/${vault}/export/${root}`);
    assert.equal(response.status, 200);
    assert.equal(response.headers["content-type"], "application/x-tar");
    // Parse in memory. Keep duplicate entries visible and reject links and other special files.
    const members = execFileSync("python3", ["-I", "-c", `
import json, sys, tarfile
with tarfile.open(fileobj=sys.stdin.buffer, mode="r|", encoding="utf-8") as archive:
    print(json.dumps([[f.name, archive.extractfile(f).read().hex() if f.isfile() else None] for f in archive]))
`], { input: new Uint8Array(response.arrayBuffer), encoding: "utf8" });
    assert.deepEqual(JSON.parse(members).sort(), Object.entries(expected).map(([name, text]) =>
        [name, Buffer.from(text).toString("hex")]).sort());
}

async function verify(api, index) {
    assert.equal(wasm.wasm_root_hash_from_bytes(await api.getRoot(vault)), versions[index].root);
    for (const { root, expected } of versions) {
        assert.equal(wasm.wasm_root_hash_from_bytes(await api.getRootAt(vault, root)), root);
        const page = await api.getDiffPage(vault, "0".repeat(64), root, null);
        assert.equal(page.nextCursor, null);
        assert.deepEqual(page.deltas.map(d => d.path).sort(), Object.keys(expected).sort());
        for (const { hash, path } of page.deltas) {
            const bytes = await api.getContent(hash);
            assert.equal(wasm.wasm_hash(bytes), hash);
            assert.equal(new TextDecoder().decode(bytes), expected[path]);
        }
    }
}

try {
    await session(null, "backup", async api => { await record(api, 0); await record(api, 1); });
    await session("backup", "returned", async api => {
        assert.deepEqual((await api.getHistory(vault)).map(h => h.root).sort(), versions.map(v => v.root).sort());
        await verify(api, 1);
        await api.rollbackVault(vault, versions[0].root);
        await verify(api, 0);
    });
    await session("returned", null, api => verify(api, 0));
    console.log("PASS cold restore, rollback and second restart. Both versions of all three files verified.");
    let newerRoot;
    await session("backup", null, async (api, server) => {
        await verify(api, 1);
        await delay(10); // Separate newer version timestamps from the original pair.
        for (let n = 2; n < 52; n++) await record(api, n);
        assert.equal(new Set(versions.map(v => v.root)).size, 52);
        await api.rollbackVault(vault, versions[0].root);
        await verify(api, 0);
        const listed = await api.getHistory(vault);
        assert.equal(listed.length, 50);
        assert(!listed.some(h => h.current || h.root === versions[0].root));
        await verifyTar(server, versions[0]);
        await verifyTar(server, versions.at(-1));
        newerRoot = await api.getRootAt(vault, versions.at(-1).root);
        console.log("PASS tar paths, files and bytes for both the current and most recent snapshot.");
        console.log("OBSERVED 52 readable roots. After rollback the current root is missing from 50 listed entries.");
    });
    // Simulate mismatched backup dates. The history includes a genuine newer root but
    // storage is still from the first two versions. Never change either complete backup.
    const mixed = join(temp, "mixed"), target = versions.at(-1).root, good = versions[1].root;
    assert.match(target, /^[a-f0-9]{64}$/);
    assert.equal(wasm.wasm_root_hash_from_bytes(newerRoot), target);
    await cp(join(temp, "backup"), mixed, { recursive: true, force: false, errorOnExist: true });
    await writeFile(join(mixed, "vaults", vault, "roots", target + ".bin"), new Uint8Array(newerRoot), { flag: "wx" });
    await session("mixed", null, async (api, server) => {
        const head = async () => wasm.wasm_root_hash_from_bytes(await api.getRoot(vault));
        const incomplete = async () => {
            const result = await server.requestUrl({
                url: server.adminUrl + "/admin/vaults/" + vault + "/export/" + target, throw: false,
            });
            assert.equal(result.status, 500);
            assert.match(result.text, /failed to list entries/i);
        };
        async function adminReturn(root) {
            const response = await server.requestUrl({
                url: server.adminUrl + "/admin/vaults/" + vault + "/rollback", method: "POST",
                contentType: "application/x-www-form-urlencoded", body: new URLSearchParams({ root_hash: root }).toString(),
            });
            assert.equal(response.status, 303);
            assert.equal(response.headers.location, "/admin/vaults/" + vault);
        }
        for (const [label, rollback] of [["sync", root => api.rollbackVault(vault, root)], ["admin", adminReturn]]) {
            assert.equal(await head(), good);
            await verifyTar(server, versions[1]);
            await incomplete();
            await rollback(target);
            assert.equal(await head(), target);
            await incomplete();
            await rollback(good);
            assert.equal(await head(), good);
            await verifyTar(server, versions[1]);
            console.log("OBSERVED", label, "rollback selected an incomplete snapshot. Good export verified after return.");
        }
    });
} finally { await rm(temp, { recursive: true }); }
