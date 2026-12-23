# Synthetic plugin UI checks

Run from the repository root with Node.js 20 or newer and the plugin's existing
`esbuild` dependency. Supply absolute paths to compatible, already installed
Playwright Core modules, their browsers, and `axe-core`; nothing is installed
by these scripts. The two Playwright module paths may be the same.

```sh
export PLUGIN_UI_CHROMIUM_CORE="/absolute/path/to/chromium/node_modules/playwright-core"
export PLUGIN_UI_WEBKIT_CORE="/absolute/path/to/webkit/node_modules/playwright-core"
export PLUGIN_UI_WEBKIT_EXECUTABLE="/absolute/path/to/webkit/executable-or-wrapper"
export PLUGIN_UI_AXE_JS="/absolute/path/to/node_modules/axe-core/axe.min.js"

rtk proxy node scripts/plugin-ui/test.mjs \
  "$PLUGIN_UI_CHROMIUM_CORE" "$PLUGIN_UI_WEBKIT_CORE" \
  "$PLUGIN_UI_WEBKIT_EXECUTABLE" "$PLUGIN_UI_AXE_JS"
```

Add `--quick` for Chromium at 390 px in the light theme. The full run covers
32 synthetic states at 320, 390, 768 and 1280 px in two themes and both browser
engines. It checks interaction outcomes, document overflow, 18 Tab presses,
selected axe rules, and mobile modal target sizes. An axe violation, blocked
request, failed interaction, undersized target or incomplete matrix fails the
run. Incomplete axe measurements are reported separately.

To inspect incomplete contrast checks after scrolling each affected list row:

```sh
rtk proxy node scripts/plugin-ui/contrast.mjs \
  "$PLUGIN_UI_CHROMIUM_CORE" "$PLUGIN_UI_WEBKIT_CORE" \
  "$PLUGIN_UI_WEBKIT_EXECUTABLE" "$PLUGIN_UI_AXE_JS"
```

Each command prints the location of its JSON report and synthetic screenshots
in a new system temporary directory. Page requests are intercepted in memory;
external requests are blocked. The tests bundle actual TypeScript UI components
and CSS into a synthetic Obsidian host with mocked plugin, engine and data.
They do not launch Obsidian or Electron, access a vault, or reproduce a native
theme. They are not a full WCAG, screen-reader, mobile-device or live-server
test. The capacity-refusal callback is mocked; its displayed message is
extracted from the current `main.ts`, and the script fails if extraction drifts.

For a separate Chromium check at 320 px with double the computed text size, run

```sh
rtk proxy node scripts/plugin-ui/text-200.test.mjs "$PLUGIN_UI_CHROMIUM_CORE"
```

This check exercises one button per state and the modal heading order.
The ten states include a read-only preview and the incoming files list with long paths.
This check doubles the size of existing DOM text once. Native OS font scaling
and text inserted by subsequent interactions need their own checks.

## Optional production bundle and loopback server

Build the production plugin and a matching test server first. Supply absolute
paths to the server binary, both Playwright Core installations and the WebKit
executable or wrapper. The optional final directory selects a separate checkout
or build containing `plugin/main.js` and `plugin/manifest.json`; omit it to use
this checkout. The server and all vault data are newly created under `/tmp`.
The existing native fixture requires Linux and permission to bind loopback.

```sh
export PLUGIN_UI_SERVER="/absolute/path/to/sync-server"
export PLUGIN_UI_BUNDLE_ROOT="/absolute/path/to/built/checkout"

rtk proxy node scripts/plugin-ui/production-test.mjs \
  "$PLUGIN_UI_SERVER" "$PLUGIN_UI_CHROMIUM_CORE" "$PLUGIN_UI_WEBKIT_CORE" \
  "$PLUGIN_UI_WEBKIT_EXECUTABLE" "$PLUGIN_UI_BUNDLE_ROOT"

# Repeat with a deterministic fractional mtime on the synthetic note only.
rtk proxy node scripts/plugin-ui/production-test.mjs \
  "$PLUGIN_UI_SERVER" "$PLUGIN_UI_CHROMIUM_CORE" "$PLUGIN_UI_WEBKIT_CORE" \
  "$PLUGIN_UI_WEBKIT_EXECUTABLE" "$PLUGIN_UI_BUNDLE_ROOT" --fractional

# Test setup text, a real QR image, first-sync progress and the admin feed.
rtk proxy node scripts/plugin-ui/production-test.mjs \
  "$PLUGIN_UI_SERVER" "$PLUGIN_UI_CHROMIUM_CORE" "$PLUGIN_UI_WEBKIT_CORE" \
  "$PLUGIN_UI_WEBKIT_EXECUTABLE" "$PLUGIN_UI_BUNDLE_ROOT" --onboarding
```

The test loads the built `main.js`, claims real one-time enrollment codes over
its own loopback HTTP listener, checks that first sync stays paused across a
plugin restart until reviewed, and sends a note. A second device has its own
browser context, settings and temporary filesystem. It reviews and receives
the exact bytes. Both queues and journals must be empty and the engine must
confirm the match. A fresh sync is requested if the first publication needs
another server check. The first plugin then restarts and syncs again.

Run `--onboarding` separately. It intercepts clipboard operations in memory,
exercises the fallback when the browser cannot copy, and pastes a PNG generated
by the local server. It rejects invalid and expired input, delays requests to
test repeated taps and reopening Settings, and forces a failed vault check
before retrying. It checks the details toggle across views, holds a new sync
to catch stale confirmation, and follows a draft through a local save. It also
verifies the received text and the live dashboard's device, version, progress
and path. A second viewer opens after a restart to check the realtime
subscription, report expiry while frozen, and fresh confirmation after resume.
This fixture uses mobile browser layouts and an
Obsidian host shim. It does not measure native clipboard support or battery use.

For a first sync with existing files, add `--sample=128` or `--sample=10000`
to the first command. Use only one sample size. The fixture
creates the synthetic notes in the first profile before enrollment.
For 10,000 notes the writer must also review exactly those additions
before publication. The two profiles reopen their plugins and compare every
path and file against the generated bytes. The browser holds the file list
and emits events. Files live in separate temporary directories on disk.
Each wait for publication or a confirmed match allows 60 seconds for the
small set and 20 minutes for the large one. These are test timeouts.
The sample modes skip the single-note editing scenario.

Use `--incoming --sample=128` to open the last note through **Browse incoming
files**. The fixture holds the first bulk download until the user selects
the note. It checks that no placeholder exists and that the note opens
first with its original bytes. With `--incoming --sample=128 --typing` it
uses **Next** to reach the last page without a search, then edits the note
during the pull. The edit must stay in the local journal
until publication and survive reopening both profiles. This is a single
saved edit, separate from the keyboard latency test.

For the same selection test on long paths use `--incoming --sample=1024`
or `--incoming --sample=33807`. These use the direct test writer described
below and compare all files after reopening the receiver. The 1,024-file
run allows five minutes per wait. For a UI-only check, pass `--incoming-only`
to `test.mjs`.

The optional `--sample=128 --interrupt` run holds verification of the 65th
file, edits an earlier note, then replaces the browser page with no shutdown.
Only synthetic preferences cross the page boundary. The receiver rebuilds
its file list from disk, compares and explicitly accepts the identical file,
and publishes the edit. Both reopened profiles must match all 128 files.

For the built plugin, use `--measure-mobile` with either sample size. It
records actual request sizes and startup times without overriding the
governor. With 128 notes and a 2.x bundle the receiver opens the preview,
checks its contents before the last creation and verifies that it closes.
Use `--sample=10000 --measure-mobile --typing` for the busy receiver.

Compare `--sample=1024 --measure-mobile` with the same run plus
`--live-dashboard`. The latter opens a visible admin page before the pull
and checks progress, recent note paths, device confirmation and local write timings.
`receiveMetrics.http` includes the optional requests counted separately by
`receiveMetrics.activity`. The run without a viewer requires zero such requests.

For the long-path trial use `--sample=33807 --measure-mobile`. An enrolled
test writer publishes the disk benchmark's dated notes directly through
the API. The test closes this writer before starting the receiver and
checks that the writer created no local notes. The approved root must
match the published snapshot. With a 2.x bundle the receiver also
checks the preview of the newest note. The receiver reopens and compares
all 33,807 files. Each wait for a confirmed match allows up to one hour.
Run this separately from typing, interruption and load tests.

For the historical experiments, add `--measure-pull` for the initial iOS profile or
`--measure-pull-128` to replace the 64-file cap with 128 in the test receiver.
Use `--measure-pull-ramp` to widen after the first 64 creations. These
flags require a mobile sample. The recovery cap and byte budgets stay
in force. The counters cover the receiver from plan approval to the end of
startup and file creation. `confirmedMs` includes the following manual sync.
The 10,000-note typing run checks convergence after that manual sync.
Both devices still reopen and compare all files. See the [mobile protocol](../../docs/after-audit/mobile-method.md#первый-приём-в-собранном-плагине).

Combine `--typing --sample=10000` to create a note during first receive.
An unenrolled profile supplies the keyboard baseline. The receiver saves
120 times while remote files arrive. Its file count must increase during
typing and the pull must still be active at the end. With automatic upload
off, the test requests sync after receipt, reopens both plugins and checks
all 10,001 notes, including the typed text. Both typing scenarios also accept
`--desktop-fallback` as described below. Other sample flag combinations
are rejected.

Without a sample, the writer switches on automatic uploads and saves four generations of the
same note, 500 ms apart. Before any further manual sync on the writer, its
published base must match the final edit and its queue and journal must
be empty. The test requests a sync on the receiver, compares the
final text on both devices, restarts both plugins, repeats the comparison and
rejects extra files or recorded errors.

The two commands above with no flags or just `--fractional` also drop a
successful publication response after a new local edit. The fixture checks
that the manual retry reaches the offline outcome query and reports its
specific error. The next retry must establish the accepted base with one
commit call across all attempts, one new history entry and one queued edit. The peer must see the earlier version until a new
review approves the later one. Both plugins then reopen and verify its text.

Add `--soak` to replace the four saves with 30 rounds of 120 saves in each
browser, about 65 minutes total on a fast local disk. The receiver checks the
last version of every round. Both plugins restart every tenth round.
`waitedMs` measures polling time from the return of the final simulated
save to the first observation of an idle writer with that version. It
excludes earlier saves, rendering, and receiver time. A wait over 12 s
fails the run. The fixture serializes simulated file edits on the writer,
and only the receiver applies remote edits. Its read and write shim does
not model atomic edits by concurrent applications.

Use `--typing` instead of `--soak` for a repeatable keyboard check. It takes
about 5 minutes. Each browser uses an unenrolled control and the enrolled
writer. Playwright types 600 characters at 104 ms intervals into a plain
textarea matching the editor selector. The fixture saves after each five
characters. The plugin measures trusted `beforeinput` to the second animation
frame. Both runs must report all events, at least 500 samples over 60 seconds
and at most 1% discarded. They print aggregate milliseconds on stderr. The
same publication, receipt and reopen assertions apply to the writer's final
text. This estimates scheduling delay in a browser. CodeMirror, OS keyboard
behavior and time to actual display need separate tests in Obsidian.

Add `--desktop-fallback` to `--typing`, `--typing --fractional` or
`--typing --sample=10000` to repeat the keyboard check in Chromium at
1280 × 900. Supply the same four absolute paths. Only Chromium is loaded.
The simulated host reports Linux x64 and rejects native module imports.
Before measuring sync, the test checks that the plugin selected the desktop
profile family, reported `WORKER_THREADS_UNAVAILABLE` and created no hash
worker pool. This exercises hashing in the renderer. It cannot diagnose a
worker constructor failure inside Electron on another machine.

The test closes plugin owners, browsers and server and removes its temporary data.
Only the fixture origin and its own blob workers and WebSocket routes are
allowed. The page loads the real loopback `/health` before inserting test
markup. When Playwright supplied the main document, Chromium 151 blocked
loopback WebSockets and the test passed over HTTP. `wsDataSocketsWithFrames`
counts data sockets with at least one incoming frame. Zero means the run
gives no evidence of WS reception. A positive count alone does not identify
the carrier of a specific file. Output also reports the bundle SHA-256,
browser versions, fixed stage names and aggregate results. Transport
errors and credentials are never printed.

The Obsidian host, API callbacks, file list, timestamps and settings persistence
are simulated. Plugin restart occurs in the same page; it is not an OS, browser
or real Obsidian restart. This is not a real iOS, HTTPS, crash-durability or
accessibility test. In the fractional mode the synthetic note's `mtime` is set
to an integer plus 0.125 ms; internal storage timestamps are not altered.

## Idle traffic and UI work

The [mobile study](../../docs/after-audit/first-sync-energy.md) measures a settled
copy of one synthetic note with a visible, focused window. It counts HTTP
requests, WebSocket frames, timer callbacks, status text changes, host saves
and logical adapter operations. It cannot measure battery drain.

```sh
rtk proxy node scripts/plugin-ui/bench-idle.mjs \
  "$PLUGIN_UI_SERVER" "$PLUGIN_UI_CHROMIUM_CORE" "$PLUGIN_UI_BUNDLE_ROOT" default 185
```

Use `no-presence` to disable presence sharing or `no-ws` to disable realtime
notifications. To run WebKit, select `PLUGIN_UI_WEBKIT_CORE` in place of
`PLUGIN_UI_CHROMIUM_CORE` and append `"$PLUGIN_UI_WEBKIT_EXECUTABLE"` after
the duration in seconds. Use a disposable network namespace with only loopback
enabled for WebKit.

To check 2.x behavior, run both `default` and `no-ws`. Append
`--verify-idle` after the 185-second window argument (and WebKit path if used).
It checks the diff requests, zero extra root reads, no idle state writes,
no one-second status timer and no extra tickets or socket openings. For the return to foreground use a one-second
window and append `--verify-resume` for an immediate return or
`--verify-resume-poll` for a 32-second gap. Both assert a single complete
resume cycle, including local reconciliation, with one new data socket and
one realtime socket when enabled. The 32-second check also verifies that
neither channel opens while hidden.

The `detached` mode removes the status element after warmup. The paired
`detached-events` mode also stops the one-second status interval in the
fixture. Both compare activity status at the start and end of the window.
To check foreground handling, run `default` and `no-ws` with a one-second
window and append `--resume` as the last argument. This dispatches synthetic
`pagehide` and `pageshow` events and records whether content checks ran.
Use `--resume-poll` instead for a 32-second gap with JavaScript still
running. It records work on either side of the foreground event.
With the historical `--resume-once` probe the fixture skips an extra automatic pull during the
same 32-second gap or at resume and relies on the full resume cycle. This probe
assumes a quiet server and asserts that both object checks complete.
It requires `default` or `no-ws` with a one-second initial window.
These synthetic events cannot reproduce OS suspension.

See the [experiment protocol](../../docs/after-audit/mobile-method.md)
for the run order, builds and limits.

## Observed run

On 2026-12-21, 528/528 pages passed, including the preview and incoming
files in all 16 combinations. All ten states passed at 320 px with text
enlarged to 200%.

On 2026-12-20, the preceding UI passed 496/496 pages, including recovery
instructions for an interrupted move, recovery before a new bulk review and three file
limit states. The latter check the queue, incoming count or verification
state and retry button. No interactions failed. The run found no
horizontal document overflow, blocked requests, undersized measured modal
targets or violations of the selected axe rules. Five dark-theme rescan
pages had incomplete contrast checks because list rows were clipped.
All 36 affected rows passed after scrolling. The capacity
refusal showed the limit and hid the start button in all 16 combinations.
The local-check fixtures cover running, offline changes, and failed reads. The
Activity fixture supplies ten synthetic paths to exercise the eight-path UI
cap, including a long Unicode path and literal markup; an adversarial extra
field in the mocked debug summary is excluded from the copied summary. The
offline review opens with Enter without confirming or starting a sync. Engine
operations are mocked, so these checks do not prove live engine behavior.

Node.js 26.13.1, Chromium 151.0.7922.34 / Playwright 1.62.1, WebKit 18.0 /
Playwright 1.48.2, axe-core 4.14.1. The tested UI bundle SHA-256 was
`c9f2e474a12376bc751f7d6cc3ee107f6960a19df770766955ec93762948c02c` and the
plugin CSS SHA-256 was
`230afce4a14eee335fde1f24f01be50e5d8223a90a58d053581dff74489c55b9`.
