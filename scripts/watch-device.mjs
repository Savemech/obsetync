import { pathToFileURL } from "node:url";

const MAX_FRAME = 2 * 1024 * 1024;
const MAX_INPUT = 64 * 1024 * 1024;
const TTL = 10_000;

const numeric = value => Number.isSafeInteger(value) && value >= 0 ? value : null;
const rate = value => Number.isFinite(value) && value >= 0 && value <= Number.MAX_SAFE_INTEGER ? Math.round(value * 10) / 10 : null;
const enumValue = (value, allowed) => allowed.includes(value) ? value : "unknown";
const STATES = "ready pull push verify scan reconcile syncing queued saving attention error starting paused waiting".split(" ");
const REASONS = "memory input merge review enrollment recovery local_check incoming excluded root pull push scan reconcile".split(" ");
const PHASES = "scheduler_wait ws_connect ws_credit_wait ws_send_queue ws_buffer_wait ws_ack_wait scan_batch prepare_batch enumerate stat read hash fastcdc check encrypt decrypt network upload download apply mkdir write pull_echo tree_update tree_index_upload root_commit checkpoint".split(" ");

export function requestConfig(raw, name, seconds, password) {
    if (typeof raw !== "string" || raw.length > 2048 || typeof name !== "string" || !name || name.length > 128 || /[\x00-\x1f\x7f]/.test(name) || !/^[1-9]\d{0,2}$/.test(seconds) || Number(seconds) > 600) throw new Error("invalid arguments");
    const url = new URL(raw);
    if (!["http:", "https:"].includes(url.protocol) || url.username || url.password || url.search || url.hash || !["/", "/admin", "/admin/", "/admin/api/live"].includes(url.pathname)) throw new Error("invalid admin URL");
    url.pathname = "/admin/api/live";
    const headers = { Accept: "text/event-stream" };
    if (password) {
        if (password.length > 256 || !/^[\x20-\x7e]+$/.test(password) || password.includes(":")) throw new Error("invalid admin password");
        if (url.protocol !== "https:" && !["localhost", "127.0.0.1", "[::1]"].includes(url.hostname)) throw new Error("use HTTPS or loopback for password access");
        headers.Authorization = "Basic " + Buffer.from("admin:" + password).toString("base64");
    }
    return { url, headers, name, duration: Number(seconds) * 1000 };
}

/** Consume bounded SSE events without logging or retaining unrestricted frames. */
export async function* readFrames(body) {
    const decoder = new TextDecoder("utf-8", { fatal: true });
    let buffer = "", bytes = 0;
    for await (const chunk of body) {
        bytes += chunk.byteLength;
        if (bytes > MAX_INPUT || chunk.byteLength > MAX_FRAME) throw new Error("feed limit exceeded");
        buffer += decoder.decode(chunk, { stream: true });
        let match;
        while ((match = /\r?\n\r?\n/.exec(buffer))) {
            if (match.index > MAX_FRAME) throw new Error("frame limit exceeded");
            const event = buffer.slice(0, match.index);
            buffer = buffer.slice(match.index + match[0].length);
            const data = event.split(/\r?\n/).filter(line => line.startsWith("data:")).map(line => line.slice(5).replace(/^ /, "")).join("\n");
            if (data) yield JSON.parse(data);
        }
        if (buffer.length > MAX_FRAME) throw new Error("frame limit exceeded");
    }
}

/** An exact name selects the record. Only numbers and allowlisted enums reach output. */
export function selectDevice(frame, name) {
    if (!Array.isArray(frame?.devices) || numeric(frame.now_ms) === null) return { status: "invalid" };
    const matches = frame.devices.filter(device => device?.name === name);
    if (matches.length !== 1) return { status: matches.length ? "ambiguous" : "missing" };
    const device = matches[0];
    if (device.revoked === true) return { status: "revoked" };
    const counters = { pull_bytes: numeric(device.pull_bytes), push_bytes: numeric(device.push_bytes) };
    const sync = device.sync;
    const at = numeric(sync?.at_ms);
    if (!at || at > frame.now_ms || frame.now_ms - at >= TTL) return { status: "unavailable", ...counters };
    if (sync.state === "ready" && (sync.queued !== 0 || sync.deferred !== 0 || sync.incoming !== 0 ||
        sync.completed != null || sync.total != null || sync.phase != null || sync.reason != null)) return { status: "invalid" };
    const state = enumValue(sync.state, STATES), phase = sync.phase == null ? null : enumValue(sync.phase, PHASES);
    const fields = {};
    if (sync.reason != null) fields.reason = enumValue(sync.reason, REASONS);
    if (sync.recent) {
        fields.last = enumValue(sync.recent.kind, ["pull", "push"]);
        fields.last_outcome = enumValue(sync.recent.outcome, ["success", "error", "incomplete", "cancelled"]);
        fields.last_files = numeric(sync.recent.files);
        fields.last_age_ms = numeric(sync.recent.age_ms);
    }
    for (const key of ["completed", "total", "eta_ms", "quiet_ms", "queued", "deferred", "incoming"]) fields[key] = numeric(sync[key]);
    for (const key of ["file_rate", "byte_rate"]) fields[key] = rate(sync[key]);
    for (const key of ["phase_count", "bytes", "elapsed_ms", "lag_ms", "download_ms", "write_ms", "verify_ms", "mkdir_ms",
        "checkpoint_ms", "scheduler_wait_ms", "read_limit", "network_limit", "apply_limit", "accepted", "published"]) {
        const value = numeric(sync[key]);
        if (value !== null) fields[key] = value;
    }
    for (const key of ["busy", "ready", "limit", "queued"]) fields["workers_" + key] = numeric(sync.workers?.[key]);
    return { status: "reported", state, phase, ...fields, ...counters, validFor: TTL - (frame.now_ms - at) };
}

export async function watch(config, { request = fetch, write = console.log } = {}) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), config.duration);
    let line = "", status = "missing", state = null, expires = 0, frames = 0, failed = false;
    const emit = ({ validFor, ...report }) => {
        expires = validFor ? performance.now() + validFor : 0;
        status = report.status;
        state = report.state ?? null;
        const next = Object.entries(report).map(([key, value]) => key + "=" + (value ?? "?")).join(" ");
        if (line !== next) { line = next; write(next); }
    };
    const checkExpiry = () => { if (expires && performance.now() >= expires) emit({ status: "unavailable" }); };
    const interval = setInterval(checkExpiry, 250);
    try {
        const response = await request(config.url, { headers: config.headers, redirect: "error", signal: controller.signal });
        if (response.status !== 200 || !response.headers.get("content-type")?.startsWith("text/event-stream") || !response.body) throw new Error("invalid response");
        // Keep the deadline on the stream even if fetch drops its abort listener after headers.
        const body = response.body.pipeThrough(new TransformStream(), { signal: controller.signal });
        for await (const frame of readFrames(body)) {
            frames++;
            emit(selectDevice(frame, config.name));
            if (status === "ambiguous" || status === "invalid") { failed = true; break; }
        }
        if (!controller.signal.aborted && !failed) { emit({ status: "disconnected" }); failed = true; }
    } catch {
        if (!controller.signal.aborted) { emit({ status: "feed_error" }); failed = true; }
    } finally {
        controller.abort();
        clearTimeout(timer);
        clearInterval(interval);
        checkExpiry();
        write("summary status=" + status + (state ? " state=" + state : "") + " frames=" + frames);
    }
    return failed ? 1 : 0;
}

export function cliConfig(args, env) {
    // just loads the project .env. Never send its password to a supplied URL by default.
    const basic = args[0] === "--basic";
    if (basic) args = args.slice(1);
    if (args.length < 2 || args.length > 3 || (basic && !env.OBSETYNC_ADMIN_PASSWORD)) throw new Error();
    return requestConfig(args[0], args[1], args[2] ?? "60", basic ? env.OBSETYNC_ADMIN_PASSWORD : undefined);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
    try {
        process.exitCode = await watch(cliConfig(process.argv.slice(2), process.env));
    } catch {
        console.error("Invalid arguments. Supply the admin URL, exact device name and 1–600 seconds.");
        process.exitCode = 2;
    }
}
