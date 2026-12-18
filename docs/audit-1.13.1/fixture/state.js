import { App, Setting, Modal } from "obsidian";
import { ObsetyncSettingTab, DEFAULT_SETTINGS } from "./settings";
import { ActivityModal, FileHistoryModal } from "./sync-activity";
import { ObsetyncConflictModal } from "./conflict-ui";
import { ObsetyncDebugModal } from "./debug-modal";
import { legacyDowngradeConfirmation } from "./legacy-downgrade-modal";
const state = location.pathname.split("/").pop().replace(".html", "");
const app = new App(), error = state === "settings-error" || state === "activity", blocked = state === "settings-paused";
const hash = "1234abcd".repeat(8), path = "Projects/Travel/Summer plans.md", now = Date.now();
const engine = {
  getTreeRootHash: () => error ? null : hash,
  getTreeBaseRoot: () => hash,
  getLastObservedServerRoot: () => error ? null : hash,
  hasPendingRootWork: () => error,
  getPendingChangeCount: () => error ? 753 : blocked ? 1e3 : 0,
  getDeferredChangeSummary: () => ({ count: 0 }),
  getLastRepairSummary: () => null,
  isBusy: () => false,
  isPushBlocked: () => blocked,
  getState: () => error ? "error" : "idle",
  getLastSyncTimestamp: () => now - (error ? 38 : 0) * 864e5,
  getSyncBaseCount: () => 33807,
  getVaultFileCount: () => error ? 34619 : 33807,
  getLastError: () => error ? { origin: "root-recovery", message: "root tree rebuild JSON exceeds the bounded input capacity", ts: now - 12e4 } : null,
  pendingPreview: (p) => Array.from({ length: 30 }, (_, i) => "Projects/" + (i % 2 ? "Travel" : "Personal") + "/Field notes/Plan " + (i + 1) + ".md").filter((i) => !p || i === p),
  getRootSyncStatus: () => ({ reason: null })
};
const plugin = {
  settings: state === "onboarding" ? { ...DEFAULT_SETTINGS } : { ...DEFAULT_SETTINGS, deviceName: "Laptop", serverUrl: "https://sync.example.org", enrolled: true, vaultId: "sample-notes", bearerToken: "test" },
  syncEngineOrNull: () => state === "onboarding" ? null : engine,
  typingLatencySnapshot: () => ({ state: "idle" }),
  authorizeSettingsMutation() {
  },
  saveSettings() {
  },
  activityStatus: () => "⏸ root recovery pending",
  getRootHistory: async () => Array.from({ length: 3 }, (_, n) => ({ created_ms: now - n * 864e5, current: n === 0, root: ["a", "b", "c"][n].repeat(64), device_id: "d".repeat(32), total_files: 33807 - 2 * n })),
  readHistoryPage: async (e) => ({ deltas: [{ path, hash: e.root, size: 100, action: e.current ? "deleted" : "modified" }], nextCursor: null }),
  readHistoryText: async () => "Days in the mountains\nRemember the map and sunscreen.",
  showHistory: (p) => location.assign(p ? "history.html" : "deleted.html"),
  showActivity: () => location.assign("activity.html")
};
const click = (text) => [...document.querySelectorAll("button")].find((b) => b.textContent === text)?.click();
if (state === "activity") new ActivityModal(app, plugin).open();
else if (state === "history" || state === "deleted") {
  new FileHistoryModal(app, plugin, state === "history" ? path : null, () => {
  }).open();
  if (state === "deleted") click("Search recent revisions");
  else setTimeout(() => click("Preview version"), 10);
} else if (state === "conflict" || state === "compare") {
  const io = { stat: async (p) => ({ size: 48, mtime: 10 }), readFile: async (p) => new TextEncoder().encode("Itinerary\n" + (p === path ? "Saturday, 8 am" : "Saturday, 10 am") + "\nPicnic on the river") };
  new ObsetyncConflictModal(app, io, [{ original: path, preservedAs: "Projects/Travel/Summer plans.conflict-iPad-2026-12-10.md" }], () => {
  }).open();
  if (state === "compare") click("Compare");
} else if (state === "debug") new ObsetyncDebugModal(app, "=== ObsetyNC 1.13.1 debug info ===\n--- Settings ---\nServer URL: https://sync.example.org\nVault ID: sample-notes\nDevice name: Laptop\n" + "--- Synthetic measurements ---\nWASM memory: tracked buffers\n".repeat(30)).open();
else if (state === "handoff") new ObsidianLegacyDowngradeModal(app, legacyDowngradeConfirmation("prepare"), () => {
}).open();
else {
  new ObsetyncSettingTab(app, plugin).display();
  if (state === "settings-history") click("Load history");
}
