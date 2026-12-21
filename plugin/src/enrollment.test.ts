import assert from "node:assert/strict";
import { checkSetup, parseEnrollmentSetup } from "./enrollment";

const now = Math.floor(Date.now() / 1000);
const original = { obsetync: 1, server: "http://host.invalid:27182/proxy//", vault: "notes",
    name: "Планшет 📚", code: "ABCD-1234", key: btoa("s".repeat(32)), expires: now + 600 };
const encode = (patch: Record<string, unknown> = {}) => JSON.stringify({ ...original, ...patch });
const setup = parseEnrollmentSetup(" \n" + encode() + "\n");
assert.deepEqual(setup, original);
assert(Object.isFrozen(setup));
for (const server of ["https://sync.invalid", "http://[::1]:27182", "https://sync.invalid/%C3%A1"]) {
    assert.equal(parseEnrollmentSetup(encode({ server })).server, server);
}
for (const server of ["ftp://host", "http://a@b", "http://host:0", "http://127.1", "http://a/../b", "http://a?x", "http://a#y",
    "https://host/\\other", "https://host/%20 x", "obsidian://open"]) {
    assert.throws(() => parseEnrollmentSetup(encode({ server })), /Invalid setup/);
}
for (const patch of [{ obsetync: 2 }, { vault: "../foo" }, { key: "" }, { key: btoa("\0".repeat(32)) }, { key: 42 },
    { code: "wrong" }, { expires: Number.MAX_SAFE_INTEGER }, { expires: String(now) }, { name: "x\r" },
    { name: "я".repeat(65) }, { name: "\ud800" }, { name: " name" }, { extra: true }, { name: undefined }]) {
    assert.throws(() => parseEnrollmentSetup(encode(patch)), /Invalid setup|Vault ID/);
}
for (const input of ["", "null", "[]", "not a setup", " ".repeat(1025) + encode()]) {
    assert.throws(() => parseEnrollmentSetup(input), /Invalid setup/);
}
const retired = { vaultId: "notes", serverBoxPub: setup.key, deviceId: "retired", lastSequence: 1, scopeHash: "old" };
assert.deepEqual(parseEnrollmentSetup(encode(), retired), original);
assert.throws(() => parseEnrollmentSetup(encode({ key: btoa("k".repeat(32)) }), retired), /different vault or server key/);
assert.throws(() => parseEnrollmentSetup(encode({ vault: "other" }), retired), /different vault or server key/);
assert.throws(() => checkSetup({ ...setup, expires: now }), /expired/);
assert.throws(() => parseEnrollmentSetup(encode({ expires: now })), /expired/);
