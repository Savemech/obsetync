import { PullEchoTracker } from "./pull-echo";

let assertions = 0;
const check = (condition: unknown, message: string) => {
    assertions++;
    if (!condition) throw new Error(message);
};

let now = 1_000;
const tracker = new PullEchoTracker(100, () => now);

tracker.register([{ path: "note.md", action: "upsert", hash: "server" }]);
check(tracker.expectsUpsert("note.md"), "upsert expectation was not discoverable");
check(tracker.consumeUpsert("note.md", "server"), "matching pull write is an echo");
check(tracker.size === 0, "matching echo is consumed");

tracker.register([{ path: "note.md", action: "upsert", hash: "server" }]);
check(!tracker.consumeUpsert("note.md", "local"), "different bytes are a local edit");
check(tracker.size === 0, "mismatched expectation cannot swallow a later event");

tracker.register([{ path: "gone.md", action: "delete" }]);
check(tracker.consumeDelete("gone.md"), "matching delete is an echo");

tracker.register([
    { path: "old.md", action: "delete" },
    { path: "new.md", action: "upsert", hash: "renamed" },
]);
check(tracker.expectsRename("old.md", "new.md"), "rename expectation was not discoverable");
check(
    tracker.consumeRename("old.md", "new.md", "renamed"),
    "both halves of a pull rename must match",
);

tracker.register([{ path: "late.md", action: "upsert", hash: "x" }]);
now += 101;
check(!tracker.consumeUpsert("late.md", "x"), "expired writes are not echoes");
check(tracker.size === 0, "expired entries are swept");

tracker.register([{ path: "renewed", action: "delete" }, { path: "expires", action: "delete" }]);
now += 50;
tracker.register([{ path: "renewed", action: "upsert", hash: "updated" }]);
now += 50;
tracker.register([{ path: "fresh", action: "delete" }]);
check(!tracker.consumeDelete("expires"), "expired peer survived renewal of the oldest path");
check(tracker.consumeUpsert("renewed", "updated"), "renewal lost its new action or deadline");

now -= 200;
tracker.register([{ path: "earlier", action: "upsert", hash: "x" }]);
now += 100;
check(!tracker.expectsUpsert("earlier"), "clock rollback authenticated an expired echo");
check(tracker.size === 1 && tracker.consumeDelete("fresh"), "clock rollback lost a live expectation");

const cancelFailed = tracker.register([{ path: "failed", action: "upsert", hash: "x" }]);
cancelFailed(); cancelFailed();
check(!tracker.expectsUpsert("failed"), "failed native mutation retained echo authority");
const cancelOlder = tracker.register([{ path: "same", action: "upsert", hash: "old" }]);
tracker.register([{ path: "same", action: "upsert", hash: "new" }]);
cancelOlder();
check(tracker.consumeUpsert("same", "new"), "older cancellation removed a newer expectation");
const cancelPair = tracker.register([{ path: "one", action: "delete" }, { path: "two", action: "upsert", hash: "x" }]);
check(tracker.consumeDelete("one"), "actual delete echo was not consumed");
cancelPair();
check(!tracker.expectsUpsert("two") && tracker.size === 0, "pair cancellation retained an unconsumed entry");

console.log(`pull-echo.test: ${assertions} assertions passed`);
