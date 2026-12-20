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
27 synthetic states at 320, 390, 768 and 1280 px in two themes and both browser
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
Eight states passed. It scales existing DOM text once. Native OS font scaling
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
```

The test loads the built `main.js`, claims real one-time enrollment codes over
its own loopback HTTP listener, checks that first sync stays paused across a
plugin restart until reviewed, and sends a note. A second device has its own
browser context, settings and temporary filesystem. It reviews and receives
the exact bytes. Both queues and journals must be empty and the engine must
confirm the match. A fresh sync is requested if the first publication needs
another server check. The first plugin then restarts and syncs again.

The writer switches on automatic uploads and saves four generations of the
same note, 500 ms apart. Before any further manual sync on the writer, its
published base must match the final edit and its queue and journal must
be empty. The test requests a sync on the receiver, compares the
final text on both devices, restarts both plugins, repeats the comparison and
rejects extra files or recorded errors.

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

The test closes plugin owners, browsers and server and removes its temporary data.
Only the fixture origin and its own blob workers and WebSocket routes are
allowed. Output reports the bundle SHA-256, browser versions, fixed stage names
and aggregate results; transport errors and credentials are never printed.

The Obsidian host, API callbacks, file list, timestamps and settings persistence
are simulated. Plugin restart occurs in the same page; it is not an OS, browser
or real Obsidian restart. This is not a real iOS, HTTPS, crash-durability or
accessibility test. In the fractional mode the synthetic note's `mtime` is set
to an integer plus 0.125 ms; internal storage timestamps are not altered.

## Observed run

On 2026-12-20, the current UI passed 432/432 pages, including recovery
instructions for an interrupted move before a bulk review. No interactions failed. The run found no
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
