import assert from "node:assert/strict";
import test from "node:test";
import { cliConfig, readFrames, requestConfig, selectDevice, watch } from "./watch-device.mjs";

const own = { name: "phone", id: "private-id", vault: "private-vault", pull_bytes: 4321, sync: {
    at_ms: 10_000, state: "pull", phase: "write", completed: 3, total: 10, byte_rate: 123.45,
    paths: ["private-path"], queued: 0, write_ms: 17, workers: { ready: 4, limit: 8 },
} };
const frame = { now_ms: 11_000, devices: [own, { name: "other-device", pull_bytes: 99999 }] };

test("only exact unambiguous records with fresh reports are projected", () => {
    const report = selectDevice(frame, "phone");
    assert.equal(report.completed, 3);
    assert.equal(report.phase, "write");
    assert.equal(report.byte_rate, 123.5);
    assert.equal(report.write_ms, 17);
    assert.equal(report.workers_limit, 8);
    assert.equal(report.validFor, 9000);
    assert.doesNotMatch(JSON.stringify(report), /private|other-device|99999/);
    assert.equal(selectDevice(frame, "Phone").status, "missing");
    assert.equal(selectDevice({ ...frame, devices: [own, own] }, "phone").status, "ambiguous");
    assert.equal(selectDevice({ ...frame, now_ms: 20_000 }, "phone").status, "unavailable");
    assert.equal(selectDevice({ ...frame, now_ms: 9999 }, "phone").status, "unavailable");
    assert.equal(selectDevice({ ...frame, devices: [{ ...own, sync: null }] }, "phone").status, "unavailable");
    const stale = { ...own, sync: { ...own.sync, state: "ready" } };
    assert.equal(selectDevice({ ...frame, devices: [stale] }, "phone").status, "invalid");
    const unsafe = selectDevice({ ...frame, devices: [{ ...own, sync: { ...own.sync, state: "private-state",
        reason: "private-reason", recent: { kind: "pull", outcome: "private-text", files: 1 },
        phase: "private-phase", completed: "private-count" } }] }, "phone");
    assert.doesNotMatch(JSON.stringify(unsafe), /private/);
    assert.equal(unsafe.last, "pull");
    assert.equal(unsafe.last_files, 1);
    assert.equal(unsafe.state, "unknown");
    assert.equal(unsafe.phase, "unknown");
    assert.equal(unsafe.completed, null);
});

test("explicit admin origin and bounded duration, no URL credentials", () => {
    const env = { OBSETYNC_ADMIN_PASSWORD: "private" };
    const args = ["https://example.invalid/admin", "phone"];
    assert.equal(cliConfig(args, env).headers.Authorization, undefined);
    assert(cliConfig(["--basic", ...args], env).headers.Authorization);
    assert.throws(() => cliConfig(["--basic", ...args], {}));
    const config = requestConfig("http://192.168.1.1:27183/admin", "phone", "60");
    assert.equal(config.url.pathname, "/admin/api/live");
    assert.equal(config.headers.Authorization, undefined);
    assert.throws(() => requestConfig("http://192.168.1.1/admin", "phone", "60", "private"));
    assert.throws(() => requestConfig("https://admin:private@example.invalid/admin", "phone", "60"));
    assert.throws(() => requestConfig("http://localhost/admin?private", "phone", "60"));
    assert.throws(() => requestConfig("http://localhost/admin", "phone", "601"));
    assert.equal(requestConfig("https://example.invalid/admin", "phone", "1", "private").headers.Authorization, "Basic " + Buffer.from("admin:private").toString("base64"));
});

test("chunked SSE comments and bounded complete frames", async () => {
    async function* chunks() { yield Buffer.from(":\r\n\r\nda"); yield Buffer.from("ta: " + JSON.stringify(frame) + "\n"); yield Buffer.from("\n"); }
    const received = [];
    for await (const item of readFrames(chunks())) received.push(item);
    assert.deepEqual(received, [frame]);
    async function* oversized() { yield Buffer.alloc(2 * 1024 * 1024 + 1); }
    await assert.rejects(async () => { for await (const item of readFrames(oversized())) assert.fail(item); });
});

test("watch refuses redirects and ambiguous records without printing sensitive data", async () => {
    const config = requestConfig("http://localhost/admin", "phone", "1");
    const lines = [];
    const result = await watch(config, { write: line => lines.push(line), request: async (_url, options) => {
        assert.equal(options.redirect, "error");
        return new Response("data: " + JSON.stringify({ ...frame, devices: [own, own] }) + "\n\n", { headers: { "content-type": "text/event-stream" } });
    } });
    assert.equal(result, 1);
    assert.deepEqual(lines, ["status=ambiguous", "summary status=ambiguous frames=1"]);
    lines.length = 0;
    await watch(config, { write: line => lines.push(line), request: async () => { throw new Error("private-password-and-url"); } });
    assert.doesNotMatch(lines.join("\n"), /private/);
});

test("quiet open stream expires telemetry and is cancelled even if fetch ignores abort", { timeout: 5000 }, async t => {
    const config = requestConfig("http://localhost/admin", "phone", "1");
    const lines = [];
    let cancelled = false;
    const result = await watch(config, { write: line => lines.push(line), request: async () => {
        const body = new ReadableStream({ start(controller) {
            const staleSoon = { ...frame, now_ms: 19_900, devices: [{ ...own, sync: {
                at_ms: 10_000, state: "ready", queued: 0, deferred: 0, incoming: 0,
            } }] };
            controller.enqueue(new TextEncoder().encode("data: " + JSON.stringify(staleSoon) + "\n\n"));
            t.signal.addEventListener("abort", () => controller.error(t.signal.reason), { once: true });
        }, cancel() { cancelled = true; } });
        return new Response(body, { headers: { "content-type": "text/event-stream" } });
    } });
    assert.equal(result, 0);
    assert.equal(cancelled, true);
    assert.match(lines[0], /status=reported state=ready/);
    assert.equal(lines.at(-2), "status=unavailable");
    assert.equal(lines.at(-1), "summary status=unavailable frames=1");
});
