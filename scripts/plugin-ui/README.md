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
21 synthetic states at 320, 390, 768 and 1280 px in two themes and both browser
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

## Observed run

On 2026-12-20, base commit `da48dc0` plus the first-sync pause-text fix passed
336/336 pages: no failed interactions, horizontal document overflow, blocked
requests, undersized measured modal targets, or violations of the selected axe
rules. Six dark-theme rescan pages had incomplete contrast checks because list
rows were clipped; all 49 affected rows passed after scrolling. The capacity
refusal showed the limit and hid the start button in all 16 combinations.
During the run HEAD advanced to `a69159a`; rebuilding afterwards produced the
same UI bundle and CSS hashes. The intervening engine changes are mocked here.

Node.js 22.23.2; Chromium 151.0.7922.34 / Playwright 1.62.1; WebKit 18.0 /
Playwright 1.48.2; axe-core 4.14.1. The tested UI bundle SHA-256 was
`ec49d2267de569c668415bbfd711d6a9b556b523021990d9e1616fcbd78902c1` and the
plugin CSS SHA-256 was
`2679bb5c53a649999ac797b6493f02ebc1f780bd5934f3cf7bcff0d0adfc1ee7`.
