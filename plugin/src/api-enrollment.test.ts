import { strict as assert } from "node:assert";
import { ObsetyncApi } from "./api";

const pin = btoa(String.fromCharCode(...new Uint8Array(32).fill(1)));
const bundle = () => ({ device_id: "a".repeat(32), device_name: "fixture",
    bearer_token: "b".repeat(64), server_box_pub: pin, wire_version: "0x02",
    eph_endpoint: "/api/v1/server-eph", Es_pub_initial: pin, Es_pub_valid_until: 2_000_000_000 });
const routes: Map<string, unknown> = (globalThis as any).__obsetyncTestRequestUrlRoutes ??= new Map();

async function explicitEndpoints(): Promise<void> {
    for (const server of ["https://enrollment.invalid/proxy/", "https://enrollment.invalid:8443/proxy/",
        "http://enrollment.invalid:27182/", "http://127.0.0.1:27182", "http://[::1]:27182", "http://localhost:28000"]) {
        const api = new ObsetyncApi(server, "", ""), calls: unknown[] = [];
        const origin = new URL(server).origin;
        routes.set(origin, async (params: unknown) => { calls.push(params); return { status: 200, json: bundle() }; });
        try {
            assert.equal(api.baseUrl, server.replace(/\/$/, ""), "constructor changed the selected protocol");
            assert.deepEqual(await api.claimEnrollment("ABCD-1234", "fixture", server.startsWith("http://enrollment.")), bundle());
            assert.deepEqual(calls, [{ url: api.baseUrl + "/api/v1/enrollment/claim", method: "POST",
                contentType: "application/json", body: JSON.stringify({ code: "ABCD-1234", device_name: "fixture" }), throw: false }]);
        } finally { routes.delete(origin); }
    }
}

async function noCredentialsInErrorsOrFallbackRequests(): Promise<void> {
    const origin = "https://failure-enrollment.invalid";
    const api = new ObsetyncApi(origin, "", "");
    let attempts = 0;
    try {
        for (const status of [0, 400, 404, 405, 429, 500]) {
            routes.set(origin, async () => {
                attempts++;
                if (!status) throw new Error("transport included ABCD-1234");
                return { status, text: "ABCD-1234", json: bundle() };
            });
            await assert.rejects(api.claimEnrollment("ABCD-1234", "fixture"),
                (error: Error) => /enrollment/i.test(error.message) && !error.message.includes("ABCD-1234"));
        }
        assert.equal(attempts, 6);
    } finally { routes.delete(origin); }
}

async function httpsHealth(): Promise<void> {
    const origin = "https://health-enrollment.invalid", calls: string[] = [];
    routes.set(origin, async (params: any) => { calls.push(params.url); return { status: 200 }; });
    try {
        const api = new ObsetyncApi(origin + "/prefix/", "", "");
        assert.deepEqual(await api.ping(), { serverUrl: origin + "/prefix", ok: true, transport: "https + AEAD envelope" });
        assert.deepEqual(calls, [origin + "/prefix/health"]);
    } finally { routes.delete(origin); }
}

async function malformedBundlesDoNotBecomeCredentials(): Promise<void> {
    const origin = "https://validation-enrollment.invalid";
    const api = new ObsetyncApi(origin, "", "");
    let response: unknown;
    routes.set(origin, async () => ({ status: 200, json: response }));
    try {
        for (response of [null, [], {}, ...[
            ["device_name", "wrong"], ["eph_endpoint", "http://invalid"], ["wire_version", "0x01"], ["device_id", "../outside"], ["device_id", ""],
            ["bearer_token", "x".repeat(64)], ["bearer_token", "b".repeat(63)],
            ["server_box_pub", "A".repeat(42) + "B="], ["server_box_pub", "bad"],
            ["Es_pub_initial", "bad"], ["Es_pub_valid_until", -1],
            ["Es_pub_valid_until", Number.MAX_SAFE_INTEGER + 1], ["Es_pub_valid_until", "tomorrow"],
        ].map(([key, value]) => ({ ...bundle(), [key as string]: value }))]) {
            await assert.rejects(api.claimEnrollment("ABCD-1234", "fixture"), /enrollment/i);
        }
        response = bundle();
        assert.deepEqual(await api.claimEnrollment("ABCD-1234", "fixture"), bundle());
    } finally { routes.delete(origin); }
}

async function invalidInputDoesNotIssueRequests(): Promise<void> {
    const origin = "http://input-enrollment.invalid";
    let calls = 0;
    routes.set(origin, async () => { calls++; return { status: 200, json: bundle() }; });
    try {
        const api = new ObsetyncApi(origin, "", "");
        for (const code of ["", "../devices", "ABCD-1234?secret", "ABCD-12345"]) {
            await assert.rejects(api.claimEnrollment(code, "fixture", true), /enrollment/i);
        }
        await assert.rejects(api.claimEnrollment("ABCD-1234", "fixture"), /HTTPS/);
        for (const name of ["", " ", "name\n", " name", "name ", "\ufeffname", "я".repeat(65)])
            await assert.rejects(api.claimEnrollment("ABCD-1234", name, true), /device name/);
        for (const server of [origin + "?secret", origin + "#secret", "ftp://input-enrollment.invalid",
            "http://secret@input-enrollment.invalid", "http:input-enrollment.invalid", origin + "\\other", origin + "/\n"]) {
            await assert.rejects(new ObsetyncApi(server, "", "").claimEnrollment("ABCD-1234", "fixture", true), /enrollment/i);
        }
        assert.equal(calls, 0);
    } finally { routes.delete(origin); }
}

async function run(): Promise<void> {
    await explicitEndpoints();
    await noCredentialsInErrorsOrFallbackRequests();
    await httpsHealth();
    await malformedBundlesDoNotBecomeCredentials();
    await invalidInputDoesNotIssueRequests();
    console.log("api-enrollment.test: endpoint, HTTPS, bundle and input validation suites passed");
}
void run().catch(error => { setTimeout(() => { throw error; }, 0); });
