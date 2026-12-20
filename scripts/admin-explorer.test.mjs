import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { runInNewContext } from "node:vm";

const source = readFileSync(new URL("../crates/sync-server/src/admin.rs", import.meta.url), "utf8");

test("admin templates have one main landmark and use the shared theme", () => {
    const pages = source.match(/<!DOCTYPE html>[\s\S]*?<\/html>/g);
    for (const page of pages) {
        assert.equal(page.match(/<main\b/g)?.length, 1);
        assert.equal(page.match(/<\/main>/g)?.length, 1);
        assert.match(page, /<h1>/);
        assert.match(page, /\{CSS\}|__CSS__/);
    }
    assert.match(source, /<label for="device-name">[^<]+<\/label>\s*<input id="device-name"/);
    assert.match(source, /<label for="patterns">[^<]+<\/label>\s*<textarea id="patterns"/);
});

test("explorer keeps the selected version, path and diff across late replies", async () => {
    const css = source.match(/const CSS: &str = r#"([\s\S]*?)"#;/)[1];
    const explorer = source.match(/const EXPLORER_HTML: &str = r##"([\s\S]*?)"##;/)[1].replace("__CSS__", css);
    const script = explorer.match(/<script>([\s\S]*?)<\/script>/)[1];
    assert.match(explorer, /name="viewport"/);
    assert.match(explorer, /prefers-color-scheme: dark/);
    assert.match(explorer, /:focus-visible\s*\{\s*outline:/);
    assert.match(explorer, /aria-label="File comparison"/);
    assert.match(script, /<button type="button" class="ver"/);
    assert.match(script, /<button type="button" class="frow/);
    assert.doesNotMatch(script, /addEventListener\("mouseover"/);
    const pane = () => ({ innerHTML: "", addEventListener() {}, setAttribute() {}, classList: { add() {} } });
    const elements = { "vault-home": {getAttribute: () => "/admin/vaults/test"}, versions: pane(), files: pane(), diff: pane(),
        vs0: pane(), vs1: pane() };
    const replies = [];
    const requests = [];
    const ctx = {
        document: { getElementById: id => elements[id], querySelectorAll: () => [] },
        AbortController, clearTimeout,
        __VERSIONS_JSON__: [{hash: "first", files: 1}, {hash: "second", parent: "first", files: 2}],
        fetch: url => {
            requests.push(url);
            return new Promise(resolve => replies.push(json => resolve({ok: true, json: async () => json})));
        },
    };
    runInNewContext(script, ctx);
    assert.deepEqual(requests, [], "opening the explorer must not compare the history");
    const first = ctx.selectVersion(0, pane());
    const second = ctx.selectVersion(1, pane());
    const file = {path: "second.md", s: "M", old: "a", new: "b"};
    assert.deepEqual(requests, [
        "/admin/vaults/test/api/diff/__ZERO__/first",
        "/admin/vaults/test/api/diff/first/second",
    ]);
    replies[1]({total: 1, bytes: 2048, changes: [file]});
    await second;
    replies[0]({total: 0});
    await first;
    assert.match(elements.files.innerHTML, /second\.md/);
    assert.match(elements.vs1.textContent, /2 KB added or updated · 2 total/);
    assert.equal(elements.vs0.textContent, undefined, "a late reply updated a stale row");
    assert.doesNotMatch(elements.versions.innerHTML, /initial import/);

    const stale = ctx.showDiff({...file, new: "c"}, pane());
    const selected = ctx.showDiff(file, pane());
    replies[3]({kind: "text", unified: "+selected"});
    await selected;
    replies[2]({kind: "text", unified: "+stale"});
    await stale;
    assert.match(elements.diff.innerHTML, /selected/);
    await ctx.showDiff({...file, path: "copy.md"}, pane());
    assert.match(elements.diff.innerHTML, /copy\.md/);
    assert.equal(replies.length, 4);
});
