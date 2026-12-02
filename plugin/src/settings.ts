import { App, PluginSettingTab, Setting, Notice } from "obsidian";
import type ObsetyncPlugin from "./main";
import { ObsetyncDebugModal } from "./debug-modal";
import { DEFAULT_IGNORE_PATTERNS } from "./ignore";
import type { ResourceRecoveryHint } from "./resource-governor";

// Browser interval delays are signed 32-bit milliseconds.
export const MAX_SYNC_INTERVAL_MS = 2_147_483_647;

export type SyncPriority =
    | "sequential"   // as found (default)
    | "oldest"       // mtime ascending
    | "newest"       // mtime descending
    | "smallest"     // size ascending
    | "biggest"      // size descending
    | "alphabetic"   // path A→Z
    | "random";      // shuffled

export interface SyncSettings {
    serverUrl: string;
    /** Internal migration marker: older APIs silently dispatched HTTPS as HTTP. */
    serverUrlPolicy: 1;
    adminUrl: string;
    vaultId: string;
    deviceName: string;
    syncIntervalMs: number;
    startupDelayMs: number;
    autoSync: boolean;
    syncPriority: SyncPriority;
    syncObsidianConfig: boolean;
    /** Slice 2: gitignore-style patterns whose paths are never synced — not
     *  pushed, pulled, or tracked. Defaults exclude build output (target/,
     *  node_modules/), .git/, and OS junk. Keep identical across the fleet:
     *  a device that ignores a path another device still tracks won't delete
     *  it, but won't converge on it either. */
    ignorePatterns: string[];
    /** Ph2 notify channel: WebSocket "root changed" push → pulls in seconds;
     *  polling degrades to a slow safety net while the socket is live. */
    realtimeWs: boolean;
    /** Ph3: broadcast which file this device has open (sealed frames only).
     *  Receiving fleet presence always works; this gates sending ours. */
    sharePresence: boolean;
    enrolled: boolean;
    deviceId: string;
    bearerToken: string;
    serverBoxPub: string;
    /** HTTP envelope protocol and rotating-key cache (wire v2). */
    wireVersion: string;
    esPub: string;
    esPubValidUntil: number;
    /** Durable high-water mark of pre-reserved outgoing sequence blocks. */
    lastOutgoingSeq: number;
    /** Local-only conservative startup penalty after a renderer interruption. */
    resourceRecoveryHint: ResourceRecoveryHint | null;
    /** Local acknowledgement of the last interruption, set by manual resume. */
    resumedInterruptionId?: string;
}

export const DEFAULT_SETTINGS: SyncSettings = {
    serverUrl: "",
    serverUrlPolicy: 1,
    adminUrl: "",
    vaultId: "",
    deviceName: "",
    syncIntervalMs: 30000,
    startupDelayMs: 30000,
    autoSync: true,
    syncPriority: "sequential",
    syncObsidianConfig: false,
    ignorePatterns: [...DEFAULT_IGNORE_PATTERNS],
    realtimeWs: true,
    sharePresence: true,
    enrolled: false,
    deviceId: "",
    bearerToken: "",
    serverBoxPub: "",
    wireVersion: "",
    esPub: "",
    esPubValidUntil: 0,
    lastOutgoingSeq: 0,
    resourceRecoveryHint: null,
};

export class ObsetyncSettingTab extends PluginSettingTab {
    private viewGeneration = 0;

    constructor(app: App, private plugin: ObsetyncPlugin) {
        super(app, plugin);
    }

    hide(): void {
        this.viewGeneration++;
        super.hide();
    }

    display(): void {
        const generation = ++this.viewGeneration;
        const { containerEl } = this;
        containerEl.empty();

        new Setting(containerEl).setName("ObsetyNC Sync").setHeading();

        new Setting(containerEl).setName("Sync activity").addButton(btn =>
            btn.setButtonText("Open activity").onClick(() => this.plugin.showActivity()));

        // Enrollment status.
        const statusEl = containerEl.createDiv({ cls: "obsetync-status" });
        if (this.plugin.settings.enrolled) {
            statusEl.createEl("span", {
                text: "Enrolled",
                cls: "obsetync-connected",
            });
            statusEl.createEl("span", {
                text: ` — ${this.plugin.settings.deviceName}`,
            });
        } else {
            statusEl.createEl("span", {
                text: "Not enrolled",
                cls: "obsetync-disconnected",
            });
        }

        // Always-visible sync status — shows non-sensitive snapshot of what
        // the engine knows: state, last sync time, truncated root hashes,
        // file counts, last error. No fingerprints, tokens, or cert bytes.
        this.renderStatusBox(containerEl);

        // Server URL.
        new Setting(containerEl)
            .setName("Server URL")
            .setDesc("Server address: http://localhost:27182 or your HTTPS reverse proxy URL.")
            .addText((text) =>
                text
                    .setPlaceholder("http://sync.example.com:27182")
                    .setValue(this.plugin.settings.serverUrl)
                    .onChange(async (value) => {
                        this.plugin.authorizeSettingsMutation();
                        this.plugin.settings.serverUrl = value;
                        await this.plugin.saveSettings();
                    })
            );

        new Setting(containerEl)
            .setName("Enrollment admin URL")
            .setDesc("Optional. Set this if the admin GUI has a separate address or custom port.")
            .addText(text => text.setValue(this.plugin.settings.adminUrl).onChange(async value => {
                this.plugin.authorizeSettingsMutation();
                this.plugin.settings.adminUrl = value;
                await this.plugin.saveSettings();
            }));

        // Vault ID.
        new Setting(containerEl)
            .setName("Vault ID")
            .setDesc(
                "Unique identifier shared by this vault's devices. Use 1–128 ASCII " +
                "letters, digits, dots, underscores, or hyphens; start with a letter or digit.",
            )
            .addText((text) =>
                text
                    .setPlaceholder("my-vault")
                    .setValue(this.plugin.settings.vaultId)
                    .onChange(async (value) => {
                        this.plugin.authorizeSettingsMutation();
                        this.plugin.settings.vaultId = value;
                        await this.plugin.saveSettings();
                    })
            );

        // Device name.
        new Setting(containerEl)
            .setName("Device Name")
            .setDesc("Human-readable name for this device.")
            .addText((text) =>
                text
                    .setPlaceholder("Desktop Home")
                    .setValue(this.plugin.settings.deviceName)
                    .onChange(async (value) => {
                        this.plugin.authorizeSettingsMutation();
                        this.plugin.settings.deviceName = value;
                        await this.plugin.saveSettings();
                    })
            );

        // Enrollment.
        const enrollDiv = containerEl.createDiv();
        new Setting(enrollDiv).setName("Enrollment").setHeading();

        if (!this.plugin.settings.enrolled) {
            enrollDiv.createEl("p", { text: `First sync for ${this.plugin.settings.vaultId || "the enrolled vault"}: an existing server vault downloads to this device. An empty server vault starts with your local files. Startup delay on app launch: ${this.plugin.settings.startupDelayMs / 1000}s. Hidden configuration (.obsidian): ${this.plugin.settings.syncObsidianConfig ? "included" : "excluded"}. Ignore rules: ${this.plugin.settings.ignorePatterns?.join(", ") || "none"}.` });
            let enrollCode = "";
            new Setting(enrollDiv)
                .setName("Enrollment Code")
                .setDesc(
                    "Enter the code from the server admin GUI to connect this device."
                )
                .addText((text) =>
                    text
                        .setPlaceholder("AXBR-7742")
                        .onChange((value) => {
                            enrollCode = value;
                        })
                )
                .addButton((btn) =>
                    btn.setButtonText("Enroll").onClick(async () => {
                        if (!enrollCode || !this.plugin.settings.serverUrl) {
                            new Notice("Enter server URL and enrollment code first.");
                            return;
                        }
                        try {
                            this.plugin.authorizeSettingsMutation();
                            await this.plugin.enroll(enrollCode);
                            new Notice("Enrolled successfully!");
                        } catch (e: any) {
                            new Notice(e.message);
                        } finally {
                            this.display();
                        }
                    })
                );
        } else {
            new Setting(enrollDiv)
                .setName("Reset enrollment")
                .setDesc(
                    "Clear this device's cert, key, and bearer token so you can enroll " +
                    "against a new server or re-enroll with a fresh code. Does NOT delete " +
                    "any notes — only the credentials in plugin settings."
                )
                .addButton((btn) =>
                    btn
                        .setButtonText("Reset enrollment")
                        .setWarning()
                        .onClick(async () => {
                            this.plugin.authorizeSettingsMutation();
                            // Stop timers, listeners, and late retry drains
                            // before invalidating credentials.
                            this.plugin.syncEngineOrNull()?.stop();
                            this.plugin.settings.enrolled    = false;
                            this.plugin.settings.deviceId     = "";
                            this.plugin.settings.bearerToken  = "";
                            this.plugin.settings.serverBoxPub = "";
                            this.plugin.settings.wireVersion = "";
                            this.plugin.settings.esPub = "";
                            this.plugin.settings.esPubValidUntil = 0;
                            this.plugin.settings.lastOutgoingSeq = 0;
                            await this.plugin.saveSettings();
                            new Notice("Enrollment reset. Enter a new code to re-enroll.");
                            this.display(); // Refresh UI — enrollment input reappears.
                        })
                );
        }

        // Sync settings.
        new Setting(containerEl)
            .setName("Startup delay")
            .setDesc("Wait before syncing after launch (0–300 seconds). Use Sync now to skip the wait, or the Pause startup sync command to stay paused.")
            .addText((text) => text
                .setValue(String(this.plugin.settings.startupDelayMs / 1000))
                .onChange(async (value) => {
                    const seconds = Number(value);
                    if (value.trim() && Number.isInteger(seconds) && seconds >= 0 && seconds <= 300) {
                        this.plugin.authorizeSettingsMutation();
                        this.plugin.settings.startupDelayMs = seconds * 1000;
                        await this.plugin.saveSettings();
                    }
                }));

        new Setting(containerEl)
            .setName("Sync Interval")
            .setDesc("How often to check for remote changes (whole seconds, minimum 5). Takes effect after reloading the plugin.")
            .addText((text) =>
                text
                    .setValue(String(this.plugin.settings.syncIntervalMs / 1000))
                    .onChange(async (value) => {
                        const secs = Number(value);
                        if (Number.isInteger(secs) && secs >= 5 && secs * 1000 <= MAX_SYNC_INTERVAL_MS) {
                            this.plugin.authorizeSettingsMutation();
                            this.plugin.settings.syncIntervalMs = secs * 1000;
                            await this.plugin.saveSettings();
                        }
                    })
            );

        new Setting(containerEl)
            .setName("Auto-Sync")
            .setDesc("Upload local edits as you make them. Startup sync, scheduled downloads, and manual sync run independently.")
            .addToggle((toggle) =>
                toggle
                    .setValue(this.plugin.settings.autoSync)
                    .onChange(async (value) => {
                        this.plugin.authorizeSettingsMutation();
                        this.plugin.settings.autoSync = value;
                        this.plugin.syncEngineOrNull()?.setAutoSync(value);
                        await this.plugin.saveSettings();
                    })
            );

        new Setting(containerEl)
            .setName("Sync Obsidian config (.obsidian/)")
            .setDesc(
                "Include your .obsidian/ folder in sync — themes, plugin settings, " +
                "hotkeys, snippets, and templates will be identical across all your devices. " +
                "Off by default because .obsidian/ also contains plugin caches (e.g. Omnisearch " +
                "builds a full-text index of every note, often 200–500 MB) that waste bandwidth " +
                "and regenerate automatically on each device anyway. " +
                "The plugin's own state files (sync-base, journal, cached-root) are always " +
                "excluded regardless of this setting. Takes effect after reloading the plugin."
            )
            .addToggle((toggle) =>
                toggle
                    .setValue(this.plugin.settings.syncObsidianConfig)
                    .onChange(async (value) => {
                        this.plugin.authorizeSettingsMutation();
                        this.plugin.settings.syncObsidianConfig = value;
                        await this.plugin.saveSettings();
                    })
            );

        new Setting(containerEl)
            .setName("Ignore patterns")
            .setDesc(
                "Paths matching these gitignore-style patterns are never synced — " +
                "not pushed, pulled, or tracked. One per line. Defaults exclude build " +
                "output (target/, node_modules/), .git/, and OS junk — the usual cause " +
                "of a vault ballooning to tens of thousands of files. Keep these " +
                "identical on every device. Takes effect after reloading the plugin."
            )
            .addTextArea((ta) => {
                ta.setPlaceholder("target/\nnode_modules/\n.git/\n*.tmp")
                    .setValue(this.plugin.settings.ignorePatterns.join("\n"))
                    .onChange(async (value) => {
                        this.plugin.authorizeSettingsMutation();
                        this.plugin.settings.ignorePatterns = value
                            .split("\n")
                            .map((s) => s.trim())
                            .filter((s) => s.length > 0);
                        await this.plugin.saveSettings();
                    });
                ta.inputEl.rows = 6;
                ta.inputEl.addClass("obsetync-ignore-input");
            });

        new Setting(containerEl)
            .setName("Realtime sync")
            .setDesc(
                "The server pushes change notifications over a WebSocket, so " +
                "edits from other devices arrive within seconds; polling drops " +
                "to a slow safety net while the socket is alive. If the " +
                "connection fails, normal polling resumes automatically. " +
                "Takes effect after reloading the plugin."
            )
            .addToggle((toggle) =>
                toggle
                    .setValue(this.plugin.settings.realtimeWs)
                    .onChange(async (value) => {
                        this.plugin.authorizeSettingsMutation();
                        this.plugin.settings.realtimeWs = value;
                        await this.plugin.saveSettings();
                        new Notice("Obsetync: reload the plugin to apply the realtime setting.");
                    })
            );

        new Setting(containerEl)
            .setName("Share presence")
            .setDesc(
                "Tell your other devices which note this one has open, and get " +
                "a heads-up when you open a note someone else is editing. " +
                "Travels only over the sealed realtime channel; nothing is " +
                "stored on the server. Takes effect after reloading the plugin."
            )
            .addToggle((toggle) =>
                toggle
                    .setValue(this.plugin.settings.sharePresence)
                    .onChange(async (value) => {
                        this.plugin.authorizeSettingsMutation();
                        this.plugin.settings.sharePresence = value;
                        await this.plugin.saveSettings();
                        new Notice("Obsetync: reload the plugin to apply the presence setting.");
                    })
            );

        new Setting(containerEl)
            .setName("Upload priority")
            .setDesc("Choose which local changes to upload first. Newest and oldest use the file’s modification time.")
            .addDropdown((drop) =>
                drop
                    .addOption("sequential", "Sequential (default)")
                    .addOption("newest", "Newest first")
                    .addOption("oldest", "Oldest first")
                    .addOption("smallest", "Smallest first")
                    .addOption("biggest", "Biggest first")
                    .addOption("alphabetic", "Alphabetic (A→Z)")
                    .addOption("random", "Random")
                    .setValue(this.plugin.settings.syncPriority)
                    .onChange(async (value) => {
                        this.plugin.authorizeSettingsMutation();
                        const priority = value as SyncPriority;
                        this.plugin.settings.syncPriority = priority;
                        this.plugin.syncEngineOrNull()?.setUploadPriority(priority);
                        await this.plugin.saveSettings();
                    })
            );

        // Actions.
        new Setting(containerEl).setName("Actions").setHeading();

        new Setting(containerEl)
            .setName("Sync Now")
            .setDesc("Force an immediate sync cycle.")
            .addButton((btn) =>
                btn.setButtonText("Sync Now").onClick(async () => {
                    const startedAt = Date.now();
                    try {
                        this.plugin.authorizeSettingsMutation();
                        await this.plugin.syncNow();
                        const engine = this.plugin.syncEngineOrNull();
                        const err = engine?.getLastError();
                        if (err && err.ts >= startedAt) {
                            new Notice(
                                `Sync had errors: [${err.origin}] ${err.message.slice(0, 80)}${err.message.length > 80 ? "…" : ""}`
                            );
                        } else if (!engine) {
                            new Notice("Sync engine is not initialized.");
                        } else if (engine.isReenrollmentRequired()) {
                            new Notice("Sync is paused: re-enrollment required.");
                        } else if (engine.hasPendingRootWork()) {
                            new Notice("Sync is pending: recovering a root transaction. Its outcome must be settled before new work.");
                        } else if (engine.isBulkChangeReviewRequired() || engine.isPushBlocked()) {
                            new Notice("Sync is paused: review changes and run Full Rescan.");
                        } else if (engine.getLastRepairSummary()?.incomplete) {
                            new Notice("Sync content repair is still pending; some server objects could not be restored.");
                        } else if (engine.getPendingChangeCount() > 0 || engine.getDeferredChangeSummary().count > 0) {
                            new Notice(`Sync still pending: ${engine.getPendingChangeCount()} queued, ${engine.getDeferredChangeSummary().count} deferred.`);
                        } else if (engine.isBusy()) {
                            new Notice("Sync has not finished yet.");
                        } else {
                            const treeRoot = engine.getTreeRootHash();
                            const rootsMatch = !!treeRoot && treeRoot === engine.getLastObservedServerRoot();
                            new Notice(rootsMatch ? "Sync complete." : "Sync cycle finished; roots have not converged yet.");
                        }
                    } catch (e: any) {
                        new Notice(`Sync failed: ${e.message}`);
                    } finally {
                        this.display(); // refresh status box
                    }
                })
            );

        let gatheringDebugInfo = false;
        new Setting(containerEl)
            .setName("Show debug info")
            .setDesc(
                "Dump current settings, sync state, live ping/getRoot results, and recent " +
                "[obsetync] log lines. Share this when asking for help or diagnosing iOS issues."
            )
            .addButton((btn) =>
                btn.setButtonText("Show debug info").onClick(async () => {
                    if (gatheringDebugInfo || generation !== this.viewGeneration) return;
                    try {
                        this.plugin.authorizeSettingsMutation();
                    } catch (e: any) {
                        new Notice(`Debug info unavailable: ${e.message}`);
                        return;
                    }
                    const loading = new Notice("Gathering debug info…", 0);
                    gatheringDebugInfo = true;
                    try {
                        const text = await this.plugin.getDebugInfo();
                        if (generation !== this.viewGeneration) return;
                        new ObsetyncDebugModal(this.app, text).open();
                    } catch (e: any) {
                        if (generation === this.viewGeneration) new Notice(`Debug info failed: ${e?.message ?? e}`);
                    } finally {
                        gatheringDebugInfo = false;
                        loading.hide();
                    }
                })
            );

        new Setting(containerEl)
            .setName("Test browser worker capabilities")
            .setDesc("Opt-in diagnostic using only synthetic data. Tests Blob worker startup, transferable buffers and scalar/SIMD WASM; no vault files or network access. Keep Obsidian visible and wait for active sync to finish.")
            .addButton(btn => btn.setButtonText("Run synthetic test").onClick(() => this.plugin.showBrowserCapabilityProbe()));

        const typing = this.plugin.typingLatencySnapshot();
        new Setting(containerEl)
            .setName("Measure editor typing latency")
            .setDesc("Opt-in five-minute capture of trusted editor input to a completed paint opportunity. Stores durations only, never note text or paths. Keep Obsidian visible and type normally; press again to finish.")
            .addButton(btn => btn
                .setButtonText(typing.state === "running" ? "Stop and show" : typing.state === "complete" ? "Run again" : "Start capture")
                .onClick(() => { this.plugin.toggleTypingLatencyCapture(); this.display(); }));

        new Setting(containerEl)
            .setName("Full Rescan")
            .setDesc(
                "Scan all files and sync any untracked changes. May be slow on large vaults."
            )
            .addButton((btn) =>
                btn.setButtonText("Full Rescan").onClick(async () => {
                    const startedAt = Date.now();
                    try {
                        this.plugin.authorizeSettingsMutation();
                        await this.plugin.fullScan();
                        const err = this.plugin.syncEngineOrNull()?.getLastError();
                        if (err && err.ts >= startedAt) {
                            new Notice(`Rescan had errors: [${err.origin}] ${err.message.slice(0, 80)}${err.message.length > 80 ? "…" : ""}`);
                        } else {
                            new Notice("Rescan complete.");
                        }
                    } catch (e: any) {
                        new Notice(`Rescan failed: ${e.message}`);
                    } finally {
                        this.display();
                    }
                })
            );

        new Setting(containerEl)
            .setName("Reconcile with server")
            .setDesc(
                "Verify the server actually holds every file in sync-base, " +
                "re-upload anything missing. Use after a server wipe or " +
                "when you suspect the server drifted from the client cache."
            )
            .addButton((btn) =>
                btn.setButtonText("Reconcile with server").onClick(async () => {
                    try {
                        this.plugin.authorizeSettingsMutation();
                    } catch (e: any) {
                        new Notice(`Reconcile unavailable: ${e.message}`);
                        return;
                    }
                    const engine = this.plugin.syncEngineOrNull();
                    if (!engine) {
                        new Notice("Sync engine not ready.");
                        return;
                    }
                    try {
                        const r = await engine.reconcileContent();
                        const total = r.smallUploaded + r.largeUploaded + r.treeChunksUploaded;
                        if (r.skipped) {
                            new Notice(r.skipped === "busy" ? "Reconcile skipped: a sync is already running." : "Sync engine is inactive.");
                        } else if (r.deferred > 0) {
                            new Notice(`Repair incomplete: ${total} uploaded, ${r.deferred} deferred (${r.drifted} changed locally, ${r.readErrors} read errors, ${r.uploadErrors} upload errors).`);
                        } else if (total === 0) {
                            new Notice("Server already has all content.");
                        } else {
                            new Notice(
                                `Uploaded ${r.smallUploaded} files, ` +
                                `${r.largeUploaded} large files, ` +
                                `${r.treeChunksUploaded} tree chunks.`
                            );
                        }
                    } catch (e: any) {
                        new Notice(`Reconcile failed: ${e.message}`);
                    } finally {
                        this.display();
                    }
                })
            );

        // History & rollback.
        new Setting(containerEl).setName("History").setHeading();
        const historyList = containerEl.createDiv({ cls: "obsetync-history-list" });
        new Setting(containerEl)
            .setName("Server root history")
            .setDesc(
                "Every sync produces a new root; the server keeps them all. " +
                "Load the recent history to inspect it or roll the whole vault " +
                "back to an earlier point (devices converge on their next sync)."
            )
            .addButton((btn) =>
                btn.setButtonText("Load history").onClick(async () => {
                    await this.renderHistory(historyList);
                })
            );
    }

    /** Fetch and render the vault's recent root history with rollback
     *  buttons. Rollback is two-click (button flips to "Confirm?") — it
     *  rewinds every device in the fleet, so no accidental single clicks. */
    private async renderHistory(listEl: HTMLElement): Promise<void> {
        try {
            this.plugin.authorizeSettingsMutation();
        } catch (e: any) {
            new Notice(`History unavailable: ${e.message}`);
            return;
        }
        const vaultId = this.plugin.settings.vaultId;
        if (!vaultId) {
            new Notice("Not enrolled yet — no history to show.");
            return;
        }
        listEl.empty();
        listEl.createSpan({ text: "Loading history…", cls: "obsetync-status-label" });
        let entries;
        try {
            entries = await this.plugin.getRootHistory();
        } catch (e: any) {
            listEl.empty();
            new Notice(`History failed: ${e?.message ?? e}`);
            return;
        }
        listEl.empty();
        if (entries.length === 0) {
            listEl.createSpan({ text: "No roots yet.", cls: "obsetync-status-label" });
            return;
        }

        for (const entry of entries) {
            const when = new Date(entry.created_ms);
            const pad = (n: number) => String(n).padStart(2, "0");
            const stamp =
                `${when.getFullYear()}-${pad(when.getMonth() + 1)}-${pad(when.getDate())} ` +
                `${pad(when.getHours())}:${pad(when.getMinutes())}`;
            const row = new Setting(listEl)
                .setName(`${stamp}${entry.current ? "  ← current" : ""}`)
                .setDesc(
                    `${entry.total_files} files · device ${entry.device_id.slice(0, 12)} · ` +
                    `root ${entry.root.slice(0, 12)}…`
                );
            if (!entry.current) {
                row.addButton((btn) => {
                    let armed = false;
                    btn.setButtonText("Roll back").onClick(async () => {
                        try {
                            this.plugin.authorizeSettingsMutation();
                        } catch (e: any) {
                            new Notice(`Rollback unavailable: ${e.message}`);
                            return;
                        }
                        if (!armed) {
                            armed = true;
                            btn.setButtonText("Confirm?");
                            btn.setWarning();
                            window.setTimeout(() => {
                                armed = false;
                                btn.setButtonText("Roll back");
                                btn.removeCta();
                            }, 5000);
                            return;
                        }
                        try {
                            await this.plugin.rollbackRoot(entry.root);
                            new Notice(
                                `Rolled back to ${entry.root.slice(0, 12)}… — syncing…`
                            );
                            await this.renderHistory(listEl);
                        } catch (e: any) {
                            new Notice(`Rollback failed: ${e?.message ?? e}`);
                        }
                    });
                });
            }
        }
    }

    /** Non-sensitive status snapshot rendered inline in the settings tab. */
    private renderStatusBox(containerEl: HTMLElement): void {
        const box = containerEl.createDiv();
        box.setAttribute(
            "style",
            "margin: 12px 0 20px 0; padding: 10px 14px; " +
                "border: 1px solid var(--background-modifier-border); " +
                "border-radius: 6px; background: var(--background-primary-alt); " +
                "font-size: 12px; font-family: var(--font-monospace); line-height: 1.6;"
        );

        const engine = this.plugin.syncEngineOrNull();
        const t = (s: string | null | undefined, n = 16) =>
            !s ? "—" : s.length <= n ? s : s.slice(0, n) + "…";
        const relTime = (ms: number) => {
            if (!ms) return "never";
            const ago = Date.now() - ms;
            if (ago < 60_000) return "just now";
            if (ago < 3_600_000) return `${Math.floor(ago / 60_000)} min ago`;
            if (ago < 86_400_000) return `${Math.floor(ago / 3_600_000)} h ago`;
            return `${Math.floor(ago / 86_400_000)} d ago`;
        };

        const row = (label: string, value: string) => {
            const line = box.createDiv();
            line.createSpan({
                text: `${label.padEnd(14, " ")} `,
                cls: "obsetync-status-label",
            });
            line.createSpan({ text: value });
        };

        // Compare the TREE's real root against the server — comparing two
        // server-derived values used to read "in sync" while the tree
        // silently diverged (incident 2026-07-13).
        const treeRoot   = engine?.getTreeRootHash() ?? null;
        const baseRoot   = engine?.getTreeBaseRoot() ?? null;
        const serverRoot = engine?.getLastObservedServerRoot() ?? null;
        const pendingRoot = engine?.hasPendingRootWork() ?? false;
        const pending = (engine?.getPendingChangeCount() ?? 0) > 0 ||
            (engine?.getDeferredChangeSummary().count ?? 0) > 0 || !!engine?.getLastRepairSummary()?.incomplete;
        const inSync     = !!treeRoot && !!serverRoot && treeRoot === serverRoot &&
            !pendingRoot && !pending && !engine?.isBusy();
        const blocked    = engine?.isPushBlocked() ?? false;
        const syncLabel  = pendingRoot
            ? "⏸ root recovery pending"
            : blocked
            ? "⛔ paused — run Full Rescan"
            : pending
                ? "… changes pending"
            : inSync
                ? "✓ in sync"
                : engine?.getState() ?? "not-initialized";

        row("Sync",         syncLabel);
        row("Last sync",    relTime(engine?.getLastSyncTimestamp() ?? 0));
        row("Tree root",    t(treeRoot));
        row("Base root",    t(baseRoot));
        row("Server root",  t(serverRoot));
        row("sync-base",    `${engine?.getSyncBaseCount() ?? 0} entries`);
        row("Vault files",  `${engine?.getVaultFileCount() ?? 0}`);
        row("Enrolled",     this.plugin.settings.enrolled ? "yes" : "no");
        row("Bearer token", this.plugin.settings.bearerToken ? "present" : "missing");

        const err = engine?.getLastError();
        if (err) {
            const errLine = box.createDiv({ cls: "obsetync-status-error" });
            errLine.setText(
                `Last error:   [${err.origin}] ${err.message.slice(0, 120)}${
                    err.message.length > 120 ? "…" : ""
                } (${relTime(err.ts)})`
            );
        }

        const refresh = box.createEl("button", {
            text: "↻ Refresh",
            cls: "obsetync-refresh-btn",
        });
        refresh.onclick = () => this.display();
    }
}
