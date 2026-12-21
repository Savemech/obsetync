import { strict as assert } from "node:assert";
import { ObsetyncApi, type DiffPage, type FileDelta } from "./api";
import { IncomingCatalog } from "./incoming-catalog";
import { ResourceBudget } from "./resource-budget";
import { reserveTransientWorkset, transientMemorySnapshot } from "./transient-memory";

const root = "a".repeat(64), zero = "0".repeat(64);
const signal = new AbortController().signal;
const note = (path: string, size = 4): FileDelta =>
    ({ action: "added", path, size, hash: "b".repeat(64), mtime_ms: 10 });

/** Exercise real page admission with synthetic decoded responses. No vault or network. */
function fixture(groups: FileDelta[][], excluded: (path: string) => boolean = () => false,
    count = groups.reduce((n, group) => n + group.length, 0)) {
    const budget = new ResourceBudget({ capacityBytes: 4 * 1024 * 1024 });
    const api = new ObsetyncApi("http://catalog.invalid", "", "", undefined, "mobile", budget);
    Object.assign(api, {
        bulkLimits: null,
        diffPageLimits: { maxBytes: 512 * 1024, maxRecords: 8192, maxPathBytes: 4096 },
    });
    const requests: number[] = [];
    const pages: DiffPage[] = groups.map((deltas, i) => ({
        fromRoot: zero, toRoot: root, deltas, wireBytes: 0,
        nextCursor: i + 1 < groups.length ? Uint8Array.of(i + 1) : null,
    }));
    api.getDiffPage = async (id, from, to, cursor, _perf, active, poll) => {
        assert.deepEqual([id, from, to, poll], ["vault", zero, root, false]);
        assert(active && !active.aborted);
        assert(budget.snapshot().usedBytes > 0);
        const index = cursor?.[0] ?? 0;
        requests.push(index);
        return pages[index];
    };
    const catalog = new IncomingCatalog(api, "vault", root, count, excluded);
    return { api, budget, catalog, pages, requests };
}

async function navigation(): Promise<void> {
    const notes = Array.from({ length: 81 }, (_, i) =>
        note((i < 41 ? "B/" : "D/") + "note-" + String(i).padStart(3, "0") + ".md", i));
    const { catalog, requests, budget } = fixture([
        [note(".git/index"), note(".obsidian/private.md"), note("A/.cache/x"), note("A/\u202e.md")],
        notes.slice(0, 41), [note("C/ignored.md")], notes.slice(41),
    ], path => path.startsWith("C/"));
    const first = await catalog.page("", null, signal);
    assert.deepEqual(requests, [0, 1], "the first screen must not read the full snapshot");
    assert(first.next);
    assert.deepEqual(Object.keys(first.next), [], "cursor leaked wire metadata");
    await assert.rejects(catalog.page("other", first.next, signal), /Restart/);
    await assert.rejects(fixture([notes]).catalog.page("", first.next, signal), /Restart/);
    const second = await catalog.page("", first.next, signal);
    assert(second.next);
    const last = await catalog.page("", second.next, signal);
    assert.equal(last.next, null);
    assert.deepEqual([first.rows.length, second.rows.length, last.rows.length], [40, 40, 1]);
    assert.deepEqual([...first.rows, ...second.rows, ...last.rows], notes.map(({ path, size }) => ({ path, size })));
    assert.deepEqual(requests, [0, 1, 1, 2, 3, 3], "resume with the relevant wire cursor");
    assert.deepEqual(await catalog.page("", first.next, signal), second, "back navigation changed page");
    requests.length = 0;
    first.rows[0].size = 999;
    assert.deepEqual(await catalog.resolve(first.rows[0].path, signal), notes[0]);
    assert.deepEqual(requests, [0, 1, 2, 3], "a tap must scan even the ignored tail");
    assert.equal(await catalog.resolve("b/note-000.md", signal), null);
    assert.equal(await catalog.resolve("absent", signal), null);
    assert.equal(budget.snapshot().usedBytes, 0);

    const search = fixture([[note("A/file.bin")], [note("B/Straße.md"), note("B/é.md")]]).catalog;
    assert.deepEqual(await search.page(" STRASSE ", null, signal),
        { rows: [{ path: "B/Straße.md", size: 4 }], next: null });
    assert.deepEqual((await search.page("E\u0301", null, signal)).rows, [{ path: "B/é.md", size: 4 }]);
    assert.deepEqual(await search.page("missing", null, signal), { rows: [], next: null });
    assert.equal((await fixture([notes.slice(0, 40), [note("Z/.hidden")]]).catalog.page("", null, signal)).next, null);
}

async function collisions(): Promise<void> {
    for (const [path, other] of [
        ["a.md", "A.md"], ["σ.md", "ς.md"], ["a\u0301/n.md", "Á"], ["Folder", "folder/n.md"],
        ["dir", "dir/.git/index"], ["a.md", "a.md"],
    ]) {
        const f = fixture([[note(path)], [note(other)], [note("tail")]], p => p === other && other !== path);
        assert((await f.catalog.page(path, null, signal)).rows.some(row => row.path === path));
        f.requests.length = 0;
        assert.equal(await f.catalog.resolve(path, signal), null);
        assert.deepEqual(f.requests, [0, 1], "stop immediately after a collision");
        assert.equal(f.budget.snapshot().usedBytes, 0);
    }
    const prior = fixture([[note("FOO")], [note("foo/bar.md")]]);
    await prior.catalog.page("bar", null, signal);
    prior.requests.length = 0;
    assert.equal(await prior.catalog.resolve("foo/bar.md", signal), null);
    assert.deepEqual(prior.requests, [0]);
    const hidden = fixture([[note("ignored")]], p => p === "ignored");
    for (const name of ["ignored", "folder/.git/config", ".obsidian/data", "../escape", "/absolute", "a//b"])
        assert.equal(await hidden.catalog.resolve(name, signal), null);
    assert.deepEqual(hidden.requests, []);
}

async function completeSearch(): Promise<void> {
    let ignored = false;
    const target = note("B/Note.md");
    const f = fixture([[note("A/one.md")], [target], [note("C/two.md")]], () => ignored);
    const page = await f.catalog.page("note", null, signal);
    assert.deepEqual(f.requests, [0, 1, 2]);
    assert.equal(transientMemorySnapshot().usedBytes, 0);
    page.rows[0].path = "forged";
    page.rows[0].size = 999;
    const found = await f.catalog.resolve(target.path, signal);
    assert.deepEqual(found, target);
    found!.hash = zero;
    assert.deepEqual(await f.catalog.resolve(target.path, signal), target);
    ignored = true;
    assert.equal(await f.catalog.resolve(target.path, signal), null);
    assert.equal(f.requests.length, 3, "complete search should not download the catalogue again");
    ignored = false;
    assert.equal(await f.catalog.resolve("forged", signal), null);
    f.pages[2].toRoot = "d".repeat(64);
    await assert.rejects(f.catalog.page("note", null, signal), /snapshot/);
    await assert.rejects(f.catalog.resolve(target.path, signal), /snapshot/);
    assert.equal(transientMemorySnapshot().usedBytes, 0);

    // These unrelated filenames set the three filter bits for parent N19033.
    // An uncertain result must still open after the exact scan.
    const lucky = note("N19033/TEST.MD");
    const collision = fixture([[note("D2217"), note("D7168"), note("D9199"), lucky]]);
    await collision.catalog.page("test", null, signal);
    assert.deepEqual(await collision.catalog.resolve(lucky.path, signal), lucky);
    assert.equal(collision.requests.length, 2);

    const tooDeep = fixture([[target, note("d/".repeat(65) + "other.md")]]);
    await tooDeep.catalog.page("note", null, signal);
    assert.deepEqual(await tooDeep.catalog.resolve(target.path, signal), target);
    assert.equal(tooDeep.requests.length, 2, "an untracked path invalidates all shortcuts");

    for (const n of [40, 41]) {
        const group = Array.from({ length: n }, (_, i) => note("note-" + i));
        const many = fixture([group, [note("NOTE-0/.hidden")]]);
        const list = await many.catalog.page("note", null, signal);
        assert.equal(!!list.next, n > 40);
        assert.equal(await many.catalog.resolve("note-0", signal), null);
        many.requests.length = 0;
        assert.deepEqual(await many.catalog.resolve("note-1", signal), group[1]);
        assert.equal(many.requests.length, n > 40 ? 2 : 0, "partial search must never prove uniqueness");
    }

    const held = await reserveTransientWorkset(transientMemorySnapshot().capacityBytes, { wait: false });
    try {
        const busy = fixture([[target]]);
        await busy.catalog.page("note", null, signal);
        assert.deepEqual(await busy.catalog.resolve(target.path, signal), target);
        assert.equal(busy.requests.length, 2);
        assert.equal(transientMemorySnapshot().queuedRequests, 0);
    } finally { held.release(); }
}

async function failClosed(): Promise<void> {
    assert.throws(() => fixture([], undefined, 65537));
    const one = note("a.md");
    for (const bad of [{ ...one, action: "modified" as const }, { ...one, path: "../oops" },
        { ...one, hash: "bad" }, { ...one, size: -1 }, { ...one, mtime_ms: undefined }]) {
        const f = fixture([[bad]]);
        await assert.rejects(f.catalog.page("", null, signal), /Invalid/);
        assert.equal(f.budget.snapshot().usedBytes, 0);
    }
    const changed = fixture([[one], [note("b.md")]]);
    changed.pages[1].toRoot = "d".repeat(64);
    await assert.rejects(changed.catalog.resolve(one.path, signal), /snapshot/);
    await assert.rejects(fixture([[one]], undefined, 2).catalog.resolve(one.path, signal), /snapshot/);
    await assert.rejects(fixture([[], [one]]).catalog.page("", null, signal), /snapshot/);
    await assert.rejects(fixture([], undefined, 1).catalog.page("", null, signal), /unavailable/);
    const empty = fixture([]);
    assert.deepEqual(await empty.catalog.page("", null, signal), { rows: [], next: null });
    assert.deepEqual(empty.requests, []);

    const stop = new AbortController();
    const interrupted = fixture([[one], [note("b.md")]], () => { stop.abort(); return false; });
    await assert.rejects(interrupted.catalog.page("a.md", null, stop.signal), { name: "AbortError" });
    await assert.rejects(interrupted.catalog.resolve(one.path, stop.signal), { name: "AbortError" });
    assert.deepEqual(interrupted.requests, [0]);
    assert.equal(interrupted.budget.snapshot().usedBytes, 0);
    assert.equal(transientMemorySnapshot().usedBytes, 0);
    assert.deepEqual(await interrupted.catalog.resolve(one.path, signal), one);
    assert.deepEqual(interrupted.requests, [0, 0, 1], "cancelled search cannot leave a cached result");

    const f = fixture([[one]]);
    const held = await f.budget.reserve(f.budget.snapshot().capacityBytes);
    try {
        await assert.rejects(f.catalog.page("", null, signal));
        assert.deepEqual(f.requests, []);
        assert.equal(f.budget.snapshot().queuedRequests, 0);
    } finally { held.release(); }
    const cancel = new AbortController();
    await assert.rejects(f.api.withBoundedDiffPage("vault", zero, root, null, cancel.signal, async () => {
        cancel.abort();
        await Promise.resolve();
        assert(f.budget.snapshot().usedBytes > 0, "cancel released a page still in use");
    }), { name: "AbortError" });
    assert.equal(f.budget.snapshot().usedBytes, 0);
}

(async () => {
    await navigation();
    await collisions();
    await completeSearch();
    await failClosed();
    console.log("incoming-catalog: bounded navigation, exact lookup and cancellation passed");
})().catch(error => { setTimeout(() => { throw error; }, 0); });
