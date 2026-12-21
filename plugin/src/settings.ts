import { App, PluginSettingTab, Setting, Notice } from "obsidian";
import type ObsetyncPlugin from "./main";
import { enrollmentEndpoint, parseEnrollmentSetup, type EnrollmentSetup, type FirstSyncPlan, type RetiredEnrollment } from "./enrollment";
import type { DownloadPriority } from "./pull";
import { syncOverview } from "./sync-health";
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
    vaultId: string;
    deviceName: string;
    syncIntervalMs: number;
    startupDelayMs: number;
    autoSync: boolean;
    syncPriority: SyncPriority;
    downloadPriority?: DownloadPriority;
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
    /** A new device must review the vault before startup can write files. */
    firstSyncPending?: boolean;
    retiredEnrollment?: RetiredEnrollment;
    deviceId: string;
    bearerToken: string;
    serverBoxPub: string;
    /** Last negotiated HTTP wire and public rotation metadata. Sessions stay in memory. */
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
    vaultId: "",
    deviceName: "",
    syncIntervalMs: 30000,
    startupDelayMs: 30000,
    autoSync: true,
    syncPriority: "sequential",
    downloadPriority: "server",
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
    private detachNote?: () => void;
    // The operation outlives a settings view. Only the visible view observes it.
    private firstRun?: { starting: boolean; phase: string; since: number };
    private firstError?: string;
    private firstChanged?: (plan?: FirstSyncPlan) => void;
    private progressTick?: () => void;
    private stopProgress?: () => void;
    private cancelImport?: () => void;
    private connecting = false;
    private connectionError = "";
    private connectionChanged?: () => void;
    private viewGeneration = 0;
    private historyGeneration = 0;

    constructor(app: App, private plugin: ObsetyncPlugin) {
        super(app, plugin);
        plugin.register?.(() => { this.detachView(); this.viewGeneration++; });
    }

    hide(): void {
        this.detachView();
        this.viewGeneration++;
        super.hide();
    }

    private detachView(): void {
        this.cancelImport?.();
        this.cancelImport = undefined;
        this.connectionChanged = undefined;
        this.detachNote?.();
        this.detachNote = undefined;
        this.stopProgress?.();
        this.stopProgress = undefined;
        this.firstChanged = undefined;
        this.progressTick = undefined;
    }

    display(): void {
        this.detachView();
        const generation = ++this.viewGeneration;
        this.containerEl.empty();
        const body = this.containerEl.createDiv({ cls: "obsetync-settings" });
        new Setting(body).setName("ObsetyNC Sync").setHeading();

        if (this.connecting || !this.plugin.settings.enrolled) {
            this.firstError = undefined;
            this.renderEnrollment(body, generation);
        } else {
            const review = this.plugin.settings.firstSyncPending || this.firstRun;
            if (review) this.renderFirstSync(body, generation);
            else this.renderStatusBox(body, generation);
            this.renderFilters(this.section(body, "What to sync"));
            this.renderTiming(this.section(body, "Timing and presence"));
            if (!review) this.renderRepair(this.section(body, "History and repair"), generation);
            this.renderConnection(body, generation);
            this.renderSupport(this.section(body, "Support and diagnostics"), generation);
        }

        for (const section of body.querySelectorAll<HTMLElement>(".obsetync-section")) section.inert = !!this.firstRun;
        for (const item of body.querySelectorAll<HTMLElement>(".setting-item")) {
            const name = item.querySelector(".setting-item-name")?.textContent;
            if (!name) continue;
            for (const control of item.querySelectorAll("input, textarea, select, [role=switch], [role=checkbox]")) {
                if (!control.hasAttribute("aria-label") && !control.hasAttribute("aria-labelledby")) {
                    control.setAttribute("aria-label", name);
                }
            }
        }
    }

    private section(container: HTMLElement, title: string): HTMLDetailsElement {
        const details = container.createEl("details", { cls: "obsetync-section" });
        details.createEl("summary", { text: title });
        return details;
    }

    private renderTiming(containerEl: HTMLElement): void {
        new Setting(containerEl)
            .setName("Startup delay")
            .setDesc("Wait 0–300 seconds after launch. Sync Now skips the wait. Use the Pause startup sync command to keep sync paused.")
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
            .setDesc("Check for remote changes every 5 seconds or longer. Reload the plugin to apply.")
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
            .setName("Upload edits automatically")
            .setDesc("Turning this off keeps edits queued. Startup, scheduled checks and manual sync still run.")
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
            .setName("Realtime sync")
            .setDesc("Receive a notification when another device saves changes. Polling continues if disconnected. Reload the plugin to apply.")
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
            .setDesc("Share the open note’s name with other devices over the realtime connection. Reload the plugin to apply.")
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
    }

    private renderFilters(containerEl: HTMLElement): void {
        new Setting(containerEl)
            .setName("Sync Obsidian config (.obsidian/)")
            .setDesc("Includes settings, plugin data and possibly credentials or large caches. ObsetyNC keeps its own state and local trash private. Reload the plugin to apply.")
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
            .setDesc("One pattern per line, for example target/ or *.tmp. Use the same rules on each device. Excluded files stay on disk. Reload the plugin to apply.")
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

        new Setting(containerEl)
            .setName("Download priority")
            .setDesc("Applies to the next pull. Newest uses modification time within each batch of independent small files. Large files, linked changes and server pages keep their order.")
            .addDropdown(drop => drop
                .addOption("server", "Default order")
                .addOption("newest", "Newest in each batch")
                .setValue(this.plugin.settings.downloadPriority === "newest" ? "newest" : "server")
                .onChange(async value => {
                    this.plugin.authorizeSettingsMutation();
                    const priority = value === "newest" ? "newest" : "server";
                    this.plugin.settings.downloadPriority = priority;
                    this.plugin.syncEngineOrNull()?.setDownloadPriority(priority);
                    await this.plugin.saveSettings();
                }));
    }

    private renderSupport(containerEl: HTMLElement, generation: number): void {
        new Setting(containerEl)
            .setName("Show debug info")
            .setDesc("Copy a summary without names, paths or logs. Local details and a connection check are optional.")
            .addButton(btn => btn.setButtonText("View summary").onClick(() => {
                if (generation !== this.viewGeneration) return;
                try {
                    this.plugin.authorizeSettingsMutation();
                    this.plugin.showDebugInfo();
                } catch (error) { new Notice("Support summary unavailable. " + (error as Error).message); }
            }));

        new Setting(containerEl)
            .setName("Local sync data")
            .setDesc("Check the queue, recovery state and cache estimates without scanning or changing files.")
            .addButton(btn => btn.setButtonText("Check local data").onClick(() => {
                if (generation !== this.viewGeneration) return;
                try {
                    this.plugin.authorizeSettingsMutation();
                    report.setText(this.plugin.getLocalStorageReport());
                    report.hidden = false;
                    report.focus();
                } catch (error) { new Notice("Local report unavailable. " + (error as Error).message); }
            }));
        const report = containerEl.createEl("pre", { cls: "obsetync-debug-pre" });
        report.tabIndex = 0;
        report.hidden = true;

        new Setting(containerEl)
            .setName("Test background processing")
            .setDesc("Uses sample data and works offline. Wait for sync to finish and keep this app visible.")
            .addButton(btn => btn.setButtonText("Run synthetic test").onClick(() => this.plugin.showBrowserCapabilityProbe()));

        const typing = this.plugin.typingLatencySnapshot();
        new Setting(containerEl)
            .setName("Measure editor typing latency")
            .setDesc("Measure for up to five minutes while typing. Only durations are collected. You can stop early.")
            .addButton(btn => btn
                .setButtonText(typing.state === "running" ? "Stop and show" : typing.state === "complete" ? "Run again" : "Start capture")
                .onClick(() => { this.plugin.toggleTypingLatencyCapture(); this.display(); }));
    }

    private renderRepair(containerEl: HTMLElement, generation: number): void {
        new Setting(containerEl)
            .setName("Server root history")
            .setDesc("Compare a saved version with the current vault. To recover one note, open its history or find deleted files in Activity.")
            .addButton((btn) =>
                btn.setButtonText("Load history").onClick(async () => {
                    if (generation === this.viewGeneration) await this.renderHistory(historyList);
                })
            );
        const historyList = containerEl.createDiv({ cls: "obsetync-history-list" });
        if (this.plugin.syncEngineOrNull()?.hasPendingRootWork()) return;

        new Setting(containerEl)
            .setName("Full Rescan")
            .setDesc("Review local changes and deletions before a full check. Large vaults can take several minutes.")
            .addButton(btn => btn.setButtonText("Review changes").onClick(async () => {
                this.plugin.authorizeSettingsMutation();
                await this.plugin.fullScan();
            }));

        new Setting(containerEl)
            .setName("Reconcile with server")
            .setDesc("Check the server for missing content and upload available copies from this device. Existing unsynced edits stay in the queue.")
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
    }

    private async renderHistory(list: HTMLElement): Promise<void> {
        const view = this.viewGeneration, request = ++this.historyGeneration;
        const active = () => this.viewGeneration === view && this.historyGeneration === request;
        let review = 0;
        list.empty();
        const status = list.createEl("p", { text: "Loading history…" });
        status.setAttribute("role", "status");
        try {
            this.plugin.authorizeSettingsMutation();
            const checkScope = this.plugin.captureHistoryScope();
            const vaultId = this.plugin.settings.vaultId;
            const entries = await this.plugin.getRootHistory();
            if (!active()) return;
            checkScope();
            const current = entries.find(entry => entry.current);
            status.setText(!entries.length ? "No saved versions yet." : current
                ? "Review a version to see the changes before restoring it."
                : "Current version unknown. Restore is unavailable.");
            let open: HTMLElement | null = null;
            for (const entry of entries) {
                const stamp = new Date(entry.created_ms).toISOString();
                const row = new Setting(list)
                    .setName(stamp + (entry.current ? " · current" : ""))
                    .setDesc(`${entry.total_files} files · ${entry.device_id} · ${entry.root.slice(0, 16)}…`);
                if (entry.current || !current) continue;
                const panel = list.createDiv();
                row.addButton(btn => btn.setButtonText("Review changes").onClick(async () => {
                    if (!active()) return;
                    const attempt = ++review;
                    const visible = () => active() && attempt === review;
                    open?.empty();
                    open = panel;
                    try {
                        this.plugin.authorizeSettingsMutation();
                        checkScope();
                        const result = panel.createEl("p", { cls: "obsetync-rollback-summary", text: "Comparing versions…" });
                        result.setAttribute("role", "status");
                        const counts = { added: 0, modified: 0, deleted: 0, renamed: 0 };
                        const sample: string[] = [];
                        let cursor: Uint8Array | null = null;
                        let total = 0;
                        do {
                            const page = await this.plugin.readHistoryPage({ ...entry, parent: current.root }, cursor);
                            if (!visible()) return;
                            checkScope();
                            for (const delta of page.deltas) {
                                if (++total > current.total_files + entry.total_files) throw new Error("Inconsistent version sizes.");
                                counts[delta.action]++;
                                if (sample.length < 5) sample.push(`${delta.action} · ${delta.path}`);
                            }
                            cursor = page.nextCursor;
                            if (cursor && !page.deltas.length) throw new Error("Incomplete comparison.");
                        } while (cursor);
                        result.setText(`Changes to ${vaultId} on all devices · ${counts.deleted} removed · ${counts.modified} replaced · ${counts.added} added · ${counts.renamed} renamed`);
                        const changes = panel.createEl("ul");
                        for (const text of sample) changes.createEl("li", { text });
                        if (total > sample.length) changes.createEl("li", { text: `And ${total - sample.length} more changes` });
                        const ids = panel.createEl("details");
                        ids.createEl("summary", { text: "Full version IDs" });
                        ids.createEl("p", { text: "Current · " + current.root });
                        ids.createEl("p", { text: "Selected · " + entry.root });
                        panel.createEl("p", { text: "Save a separate backup before restoring. Other devices will receive this version on their next sync. Later edits can reappear." });
                        const actions = panel.createDiv({ cls: "obsetync-actions" });
                        const cancel = actions.createEl("button", { text: "Cancel" });
                        cancel.onclick = () => { if (visible()) { review++; panel.empty(); btn.buttonEl.focus(); } };
                        const confirm = actions.createEl("button", { text: "Restore entire vault", cls: "mod-warning" });
                        result.tabIndex = -1;
                        result.focus({ preventScroll: true });
                        result.scrollIntoView?.({ block: "start" });
                        confirm.onclick = async () => {
                            if (!visible() || confirm.disabled) return;
                            confirm.disabled = cancel.disabled = true;
                            try {
                                this.plugin.authorizeSettingsMutation();
                                checkScope();
                                await this.plugin.rollbackRoot(entry.root, current.root);
                                new Notice("Server restored the selected version. Check sync activity on each device.");
                                if (visible()) await this.renderHistory(list);
                            } catch (error) {
                                if (!visible()) return;
                                panel.empty();
                                panel.createEl("p", { cls: "obsetync-status-error",
                                    text: `Restore unconfirmed. ${(error as Error).message} Reload history before retrying.` });
                            }
                        };
                    } catch (error) {
                        if (!visible()) return;
                        panel.empty();
                        panel.createEl("p", { cls: "obsetync-status-error", text: "Review unavailable. " + (error as Error).message });
                    }
                }));
            }
        } catch (error) {
            if (active()) status.setText("History unavailable. " + (error as Error).message);
        }
    }

    private async connect(input: string | EnrollmentSetup, consent: boolean): Promise<void> {
        if (this.connecting || this.plugin.settings.enrolled) return;
        this.connecting = true;
        this.connectionError = "";
        this.connectionChanged?.();
        try {
            this.plugin.authorizeSettingsMutation();
            await this.plugin.enroll(input, consent);
        } catch (error) {
            const message = error instanceof Error ? error.message : "Could not connect. Check the address and code.";
            if (this.plugin.settings.enrolled) {
                this.firstError = message;
                new Notice(message);
            } else this.connectionError = message;
        } finally {
            this.connecting = false;
            this.connectionChanged?.();
        }
    }

    private renderSetupImport(panel: HTMLElement, manual: HTMLElement, generation: number): void {
        const source = panel.createDiv();
        source.createEl("p", { text: "In Add Device, choose Copy setup. Paste it here to check the details before connecting." });
        const input = source.createEl("textarea", { cls: "obsetync-setup", attr: {
            "aria-label": "Paste setup text or QR image", placeholder: "Paste setup text or QR image",
            rows: "2", autocapitalize: "off", autocomplete: "off", autocorrect: "off", spellcheck: "false",
        } });
        const file = source.createEl("input", { cls: "obsetync-qr-file", attr: {
            type: "file", accept: "image/png,image/jpeg,image/webp", "aria-label": "Choose a QR image",
        } });
        file.hidden = true;
        const pick = source.createEl("button", { text: "Choose QR image" });
        pick.onclick = () => file.click();
        const preview = panel.createDiv({ cls: "obsetync-qr-review" });
        preview.hidden = true;
        const status = panel.createEl("p", { attr: { role: "status" } });
        let reader: AbortController | undefined;
        const current = () => this.viewGeneration === generation && !this.plugin.settings.enrolled && !this.connecting;
        this.connectionChanged = () => {
            if (!this.connecting && this.plugin.settings.enrolled) { this.display(); return; }
            if (this.connecting) reader?.abort();
            manual.inert = source.inert = preview.inert = this.connecting;
            status.classList.toggle("obsetync-status-error", !!this.connectionError);
            status.setText(this.connecting ? "Connecting and checking the server key…" : this.connectionError);
        };
        this.connectionChanged();
        this.cancelImport = () => {
            reader?.abort();
            input.value = file.value = "";
            preview.empty();
        };
        const show = (raw: string) => {
            const setup = parseEnrollmentSetup(raw, this.plugin.settings.retiredEnrollment);
            manual.hidden = source.hidden = true;
            preview.hidden = false;
            preview.createEl("p", { text: "Check the destination before connecting." });
            const fields = preview.createEl("dl");
            for (const [label, value] of [["Server", setup.server], ["Vault", setup.vault], ["Device", setup.name]]) {
                fields.createEl("dt", { text: label });
                fields.createEl("dd", { text: value });
            }
            const key = preview.createEl("details");
            key.createEl("summary", { text: "Server key from setup" });
            key.createEl("code", { text: setup.key });
            preview.createEl("p", { cls: "obsetync-status-label", text: "One-time code expires at " +
                new Date(setup.expires * 1000).toLocaleTimeString() });
            const http = enrollmentEndpoint(setup.server)!.needsConsent;
            let consent = !http;
            let resetConsent: (() => void) | undefined;
            const permission = http ? preview.createDiv() : null;
            const actions = preview.createDiv({ cls: "obsetync-actions" });
            const connect = actions.createEl("button", { text: "Connect", cls: "mod-cta" });
            const cancel = actions.createEl("button", { text: "Use another setup" });
            if (permission) {
                new Setting(permission).setName("Allow one enrollment over HTTP")
                    .setDesc("Only allow this if the setup came from your server. The plugin checks the included key before sending the code.")
                    .addToggle(toggle => {
                        resetConsent = () => { consent = false; toggle.setValue(false); };
                        toggle.setValue(false).onChange(allow => { consent = allow; connect.disabled = !allow; });
                    });
            }
            connect.disabled = http;
            cancel.onclick = () => {
                if (!current() || cancel.disabled) return;
                this.connectionError = "";
                this.display();
            };
            connect.onclick = async () => {
                if (!current() || !consent || connect.disabled || cancel.disabled) return;
                connect.disabled = cancel.disabled = true;
                connect.setText("Connecting…");
                await this.connect(setup, http);
                if (!current()) return;
                resetConsent?.();
                connect.setText("Connect");
                connect.disabled = http;
                cancel.disabled = false;
            };
        };
        const receive = async (item: string | File) => {
            if (!current() || source.hidden) return;
            reader?.abort();
            const { signal } = reader = new AbortController();
            this.connectionError = "";
            status.classList.toggle("obsetync-status-error", false);
            input.value = file.value = "";
            status.setText(typeof item === "string" ? "" : "Reading QR image…");
            try {
                const raw = typeof item === "string" ? item : await (await import("./qr-image")).readQrImage(item, signal);
                if (!current() || signal.aborted) return;
                status.setText("");
                show(raw);
            } catch (error) {
                if (current() && !signal.aborted) {
                    status.classList.toggle("obsetync-status-error", true);
                    status.setText((error as Error).message);
                }
            }
        };
        input.onpaste = event => {
            const clipboard = event.clipboardData;
            if (!clipboard) return;
            const item = clipboard.files[0] ?? clipboard.getData("text/plain");
            if (!item) return;
            event.preventDefault();
            void receive(item);
        };
        // Mobile keyboards can insert a single setup in several input events.
        input.oninput = () => {
            const text = input.value;
            if (!text) return;
            if (text.length <= 1032 && text.trimStart().startsWith("{") && !text.trimEnd().endsWith("}")) {
                reader?.abort();
                status.setText("Waiting for the rest of the setup…");
                return;
            }
            void receive(text);
        };
        input.onchange = () => { if (input.value) void receive(input.value); };
        file.onchange = () => { if (file.files?.[0]) void receive(file.files[0]); };
    }

    private renderEnrollment(container: HTMLElement, generation: number): void {
        const { retiredEnrollment } = this.plugin.settings;
        const panel = container.createDiv({ cls: "obsetync-overview obsetync-setup-panel" });
        panel.createEl("p", { cls: "obsetync-status-label", text: "Step 1 of 3" });
        panel.createEl("h3", { text: retiredEnrollment ? "Reconnect this device" : "Connect this device" });
        if (retiredEnrollment) panel.createEl("p", {
            text: "Reconnect to the same vault and server key with a fresh code. For a different server, use a separate local vault.",
        });
        const containerEl = container.createDiv({ cls: "obsetync-manual" });
        this.renderSetupImport(panel, containerEl, generation);
        containerEl.createEl("h3", { text: "Or enter details manually" });
        let updateWarning: (() => void) | undefined;
        new Setting(containerEl)
            .setName("Server URL")
            .setDesc("Use the sync address, including the port if needed.")
            .addText((text) =>
                text
                    .setPlaceholder("https://sync.example.com")
                    .setValue(this.plugin.settings.serverUrl)
                    .onChange(async (value) => {
                        if (generation !== this.viewGeneration || this.plugin.settings.enrolled) return;
                        this.plugin.authorizeSettingsMutation();
                        this.plugin.settings.serverUrl = value;
                        updateWarning?.();
                        await this.plugin.saveSettings();
                    })
            );

        if (retiredEnrollment) {
            new Setting(containerEl).setName("Vault ID").setDesc(retiredEnrollment.vaultId + " · Locked to the original server key.");
        } else new Setting(containerEl)
            .setName("Vault ID")
            .setDesc("Use the same ID as your other devices.")
            .addText((text) =>
                text
                    .setPlaceholder("my-vault")
                    .setValue(this.plugin.settings.vaultId)
                    .onChange(async (value) => {
                        if (generation !== this.viewGeneration || this.plugin.settings.enrolled) return;
                        this.plugin.authorizeSettingsMutation();
                        this.plugin.settings.vaultId = value;
                        await this.plugin.saveSettings();
                    })
            );

        // Device name.
        new Setting(containerEl)
            .setName("Device Name")
            .setDesc("Use the exact device name entered by the server operator.")
            .addText((text) =>
                text
                    .setPlaceholder("Desktop Home")
                    .setValue(this.plugin.settings.deviceName)
                    .onChange(async (value) => {
                        if (generation !== this.viewGeneration || this.plugin.settings.enrolled) return;
                        this.plugin.authorizeSettingsMutation();
                        this.plugin.settings.deviceName = value;
                        await this.plugin.saveSettings();
                    })
            );

        const warning = containerEl.createDiv();
        let consent = "";
        updateWarning = () => {
            warning.empty();
            consent = "";
            const server = this.plugin.settings.serverUrl;
            if (!enrollmentEndpoint(server)?.needsConsent) return;
            new Setting(warning)
                .setName("Allow one enrollment over HTTP")
                .setDesc("The code and token are encrypted. On first contact, HTTP cannot verify who sent the server key. Use a trusted network or HTTPS.")
                .addToggle(toggle => toggle.setValue(false).onChange(allow => { consent = allow ? server : ""; }));
        };
        updateWarning();
        let enrollCode = "";
        new Setting(containerEl)
            .setName("Enrollment Code")
            .setDesc(
                "Use the operator’s one-time code within 10 minutes. Ask for a new code if it expires."
            )
            .addText((text) => {
                text.inputEl.type = "password";
                text.inputEl.autocomplete = "off";
                text.setPlaceholder("AXBR-7742")
                    .onChange(value => { enrollCode = value.trim().toUpperCase(); });
            })
            .addButton((btn) =>
                btn.setButtonText("Connect").setCta().onClick(async () => {
                    if (generation !== this.viewGeneration || this.connecting || containerEl.hidden || btn.buttonEl.disabled) return;
                    if (!enrollCode || !this.plugin.settings.serverUrl) {
                        new Notice("Enter server URL and enrollment code first.");
                        return;
                    }
                    btn.buttonEl.disabled = true;
                    btn.setButtonText("Connecting…");
                    await this.connect(enrollCode, consent === this.plugin.settings.serverUrl);
                    if (generation !== this.viewGeneration) return;
                    btn.buttonEl.disabled = false;
                    btn.setButtonText("Connect");
                    updateWarning?.();
                    if (this.connectionError) new Notice(this.connectionError);
                })
            );
    }

    private renderConnection(container: HTMLElement, generation: number): void {
        const details = this.section(container, "Device and connection");
        details.addClass("obsetync-connection");
        const { serverUrl, vaultId, deviceName, serverBoxPub } = this.plugin.settings;
        details.createEl("p", { text: `${deviceName} · ${vaultId} · ${serverUrl}` });
        details.createEl("p", { text: "Pinned server key · " + serverBoxPub });
        const review = details.createDiv();
        new Setting(details)
            .setName("Disconnect device")
            .setDesc("Review the queue and what stays on this device before removing access.")
            .addButton(btn => btn.setButtonText("Review disconnection").onClick(() => {
                if (generation !== this.viewGeneration || btn.buttonEl.disabled) return;
                review.empty();
                try {
                    const plan = this.plugin.reviewConnection();
                    review.createEl("p", { text: `${plan.deviceName} · ${plan.vaultId} · ${plan.serverUrl}` });
                    review.createEl("p", { text: `${plan.queued} queued paths · ${plan.journal} journal entries awaiting sync` });
                    if (plan.blocking) {
                        review.createEl("p", { text: plan.blocking, attr: { role: "alert" } });
                        return;
                    }
                    btn.buttonEl.disabled = true;
                    if (plan.queued || plan.journal) review.createEl("p", { text:
                        "This device needs new access. Back up your local files first. Pending edits stay in the local journal for the same vault." });
                    review.createEl("p", { text: "This stops sync and removes the local credentials. Notes, sync history and the device on the server remain. Ask the operator to revoke the old device." });
                    review.createEl("p", { text: plan.firstSyncPending ? "You will need a new code to connect." :
                        "Reconnecting here requires a new code for this same vault and server key. To change servers, use a separate local vault." });
                    const actions = review.createDiv({ cls: "obsetync-actions" });
                    const cancel = actions.createEl("button", { text: "Cancel" });
                    const submit = actions.createEl("button", { text: "Disconnect this device", cls: "mod-warning" });
                    cancel.focus();
                    let active = true;
                    cancel.onclick = () => {
                        if (!active) return;
                        active = false;
                        review.empty();
                        btn.buttonEl.disabled = false;
                        btn.buttonEl.focus();
                    };
                    submit.onclick = async () => {
                        if (!active || generation !== this.viewGeneration) return;
                        active = false;
                        submit.disabled = cancel.disabled = true;
                        try {
                            await this.plugin.disconnect(plan);
                            new Notice("Device disconnected. Local notes and sync history are preserved.");
                        } catch (error) {
                            new Notice((error as Error).message);
                        } finally {
                            if (generation === this.viewGeneration) this.display();
                        }
                    };
                } catch (error) {
                    review.createEl("p", { text: (error as Error).message, attr: { role: "alert" } });
                }
            }));
    }

    private renderFirstSync(container: HTMLElement, generation: number): void {
        const { serverUrl, vaultId, deviceName } = this.plugin.settings;
        const box = container.createDiv({ cls: "obsetync-overview obsetync-setup-panel" });
        const step = box.createEl("p", { cls: "obsetync-status-label", text: "Step 2 of 3" });
        const heading = box.createEl("h3", { text: "Review first sync" });
        box.createEl("p", { text: `${deviceName} · ${vaultId} · ${serverUrl}` });
        const trust = box.createEl("details");
        trust.createEl("summary", { text: "Verify the server key" });
        trust.createEl("p", { text: "Compare this key with the operator’s copy before syncing." });
        trust.createEl("code", { text: this.plugin.settings.serverBoxPub });
        const preview = box.createDiv({ cls: "obsetync-first-plan" });
        preview.setAttribute("aria-live", "polite");
        const progress = box.createDiv({ cls: "obsetync-first-progress" });
        progress.setAttribute("role", "status");
        const phase = progress.createEl("p");
        const bar = progress.createEl("progress", { attr: { "aria-label": "Current sync operation" } });
        const hint = progress.createEl("p", { cls: "obsetync-status-label" });
        const incoming = progress.createEl("p", { text: "Open Activity and choose Browse incoming files to download a note on tap." });
        incoming.hidden = true;
        this.detachNote = this.plugin.firstNoteViews?.attach(box);
        const actions = box.createDiv({ cls: "obsetync-actions" });
        const review = actions.createEl("button", { text: "Check vault", cls: "mod-cta" });
        const start = actions.createEl("button", { text: "Start first sync", cls: "mod-cta" });
        const activity = actions.createEl("button", { text: "Open activity" });
        activity.onclick = () => { if (generation === this.viewGeneration) this.plugin.showActivity(); };
        let shown: FirstSyncPlan | undefined;
        const tick = () => {
            const run = this.firstRun;
            if (!run || generation !== this.viewGeneration) return;
            const live = run.starting && !this.plugin.settings.firstSyncPending ? this.plugin.firstSyncProgress?.() : null;
            incoming.hidden = !run.starting || !this.plugin.syncEngineOrNull()?.incomingFiles?.();
            const seconds = Math.floor((Date.now() - run.since) / 1000);
            const label = live?.label || run.phase;
            const text = !live && seconds >= 5 ? label + " · " + seconds + "s" : label;
            if (phase.textContent !== text) phase.setText(text);
            if (live && live.total > 0 && live.completed <= live.total) {
                bar.max = live.total;
                bar.value = live.completed;
            } else if (bar.hasAttribute("value")) bar.removeAttribute("value");
        };
        const render = (plan?: FirstSyncPlan) => {
            if (generation !== this.viewGeneration) return;
            this.stopProgress?.();
            this.stopProgress = undefined;
            shown = plan;
            const run = this.firstRun;
            for (const section of container.querySelectorAll<HTMLElement>(".obsetync-section")) section.inert = !!run;
            preview.empty();
            preview.hidden = !!run;
            progress.hidden = !run;
            review.hidden = review.disabled = !!run;
            review.classList.toggle("mod-cta", !plan);
            start.hidden = start.disabled = !plan;
            activity.hidden = !run?.starting;
            step.setText(run?.starting ? "Step 3 of 3" : "Step 2 of 3");
            heading.setText(run?.starting ? "First sync in progress" : "Review first sync");
            if (run) {
                hint.setText(run.starting
                    ? "Keep Obsidian open. You can close Settings and follow progress in Activity."
                    : "Checking both vaults. Your files stay untouched.");
                const doc = box.ownerDocument;
                let timer: ReturnType<typeof setInterval> | undefined;
                const stop = () => { globalThis.clearInterval(timer); timer = undefined; };
                const visibility = () => {
                    stop();
                    if (doc.hidden) return;
                    tick();
                    timer = globalThis.setInterval(tick, 1000);
                };
                doc.addEventListener("visibilitychange", visibility);
                this.stopProgress = () => { stop(); doc.removeEventListener("visibilitychange", visibility); };
                visibility();
                return;
            }
            if (!this.plugin.settings.firstSyncPending) { this.display(); return; }
            if (this.firstError) {
                preview.createEl("p", { text: this.firstError, cls: "obsetync-status-error", attr: { role: "alert" } });
                return;
            }
            if (!plan) {
                preview.createEl("p", { text: "Check which files will sync. Nothing changes until you start." });
                return;
            }
            const files = (count: number) => count === 1 ? "file" : "files";
            preview.createEl("p", { cls: "obsetync-file-counts",
                text: `${plan.localFiles} visible local ${files(plan.localFiles)} · ${plan.remoteFiles} server ${files(plan.remoteFiles)}` });
            const direction = !plan.root ? "No server version yet. Check the vault ID before uploading local files." :
                !plan.remoteFiles ? "The server version is empty. Eligible local files will upload." :
                plan.localFiles ? "Sync will combine both vaults. Different versions at the same path can create conflict copies. Back up this device first." :
                "Sync will download from the server to this device.";
            preview.createEl("p", { text: direction });
            const filters = preview.createEl("details");
            filters.createEl("summary", { text: "File counts and filters" });
            filters.createEl("p", { text: "Counts are preliminary, before filters. Long paths or limited memory may still prevent sync." });
            filters.createEl("p", { text: `Obsidian configuration ${plan.includeConfig ? "included" : "excluded"}. Ignore rules · ${plan.ignores.join(", ") || "none"}.` });
            review.setText("Check again");
        };
        const check = async (approved?: FirstSyncPlan) => {
            if (generation !== this.viewGeneration || this.firstRun) return;
            const run = this.firstRun = { starting: !!approved, phase: approved ? "Rechecking the vault…" : "Checking the vault…", since: Date.now() };
            this.firstError = undefined;
            render();
            let plan: FirstSyncPlan | null = null;
            try {
                plan = await this.plugin.reviewFirstSync(approved, label => {
                    run.phase = label;
                    this.progressTick?.();
                });
            } catch (error) {
                const message = error instanceof Error ? error.message : "Check the connection and try again.";
                this.firstError = message.startsWith("First sync paused.") ? message :
                    (this.plugin.settings.firstSyncPending ? "Sync is paused. " : "First sync stopped. ") + message;
            } finally {
                this.firstRun = undefined;
                this.firstChanged?.(plan ?? undefined);
            }
        };
        this.firstChanged = render;
        this.progressTick = tick;
        review.onclick = () => check();
        start.onclick = () => { if (shown) return check(shown); };
        render();
    }

    private renderStatusBox(container: HTMLElement, generation: number): void {
        const engine = this.plugin.syncEngineOrNull();
        const view = syncOverview(engine);
        const stopped = !!this.firstError && (!engine || engine.isStopped?.() || engine.getState() === "error");
        if (!stopped) this.firstError = undefined;
        const box = container.createDiv({ cls: "obsetync-overview" });
        box.createEl("p", { cls: "obsetync-status-label", text: this.plugin.settings.deviceName || "This device" });
        box.createEl("h3", { cls: view.confirmed && !stopped ? "obsetync-confirmed" : "",
            text: stopped ? "First sync stopped" : view.title });
        if (stopped) box.createEl("p", { cls: "obsetync-status-error", text: this.firstError, attr: { role: "alert" } });
        if (view.detail) box.createEl("p", { text: view.detail });
        box.createEl("p", { text: view.queue });
        box.createEl("p", { cls: "obsetync-status-label", text: view.history });
        this.detachNote = this.plugin.firstNoteViews?.attach(box);
        if (engine?.incomingFiles?.()) box.createEl("p", {
            text: "Run “Browse incoming files” to search by name and download a file on tap.",
        });
        const interrupted = engine?.hasInterruptedRemoval?.();
        if (interrupted) {
            const help = box.createEl("details");
            help.createEl("summary", { text: "How to check the files" });
            const steps = help.createEl("ol");
            steps.createEl("li", { text: "Close Obsidian. Back up the entire vault, including hidden files, outside the vault." });
            steps.createEl("li", { text: "On the copy, compare each .pending file with the original and .trash. Treat file paths in .json as hints only." });
            steps.createEl("li", { text: "Keep each version separately. If anything is missing or unreadable, stop and ask the operator for help." });
            steps.createEl("li", { text: "Once every item is accounted for, archive the staging folder outside the vault with Obsidian closed. Reopen to retry sync." });
        }
        const actions = box.createDiv({ cls: "obsetync-actions" });
        if (engine && !engine.hasPendingRootWork() && !engine.isReenrollmentRequired() &&
            (engine.isBulkChangeReviewRequired() || engine.isPushBlocked())) {
            const review = actions.createEl("button", { text: "Review changes", cls: "mod-cta" });
            review.onclick = async () => {
                if (this.viewGeneration !== generation || review.disabled || this.plugin.syncEngineOrNull() !== engine) return;
                this.plugin.authorizeSettingsMutation();
                review.disabled = true;
                try { await this.plugin.fullScan(); }
                finally { if (this.viewGeneration === generation) review.disabled = false; }
            };
        } else if (!engine?.isReenrollmentRequired()) {
            const sync = actions.createEl("button", {
                text: stopped || engine?.getState() === "error" ? "Retry sync" : "Sync Now", cls: "mod-cta",
            });
            sync.onclick = async () => {
                if (this.viewGeneration !== generation || sync.disabled) return;
                try {
                    this.plugin.authorizeSettingsMutation();
                    sync.disabled = true;
                    sync.setText("Syncing…");
                    await this.plugin.syncNow();
                    this.firstError = undefined;
                    if (this.viewGeneration !== generation) return;
                    const summary = syncOverview(this.plugin.syncEngineOrNull());
                    new Notice([summary.title, summary.queue].join(" · "));
                } catch (error) {
                    if (stopped) this.firstError = "Sync failed. " + (error as Error).message;
                    if (this.viewGeneration === generation) new Notice("Sync failed. " + (error as Error).message);
                } finally {
                    if (this.viewGeneration === generation) this.display();
                }
            };
        }
        actions.createEl("button", { text: "Open activity" }).onclick = () => this.plugin.showActivity();
        if (!engine) {
            actions.createEl("button", { text: "Refresh status" }).onclick = () => this.display();
            return;
        }
        const details = box.createEl("details");
        details.createEl("summary", { text: "Sync details" });
        details.createEl("button", { text: "Refresh status" }).onclick = () => this.display();
        const last = engine.getLastSyncTimestamp();
        if (last) details.createEl("p", { text: "Confirmed on " + new Date(last).toLocaleString() });
        const checked = engine.getLastHeadCheck?.();
        if (checked) details.createEl("p", { text: "Checked for changes this session · " + new Date(checked).toLocaleString() });
        const count = (n: number) => n < 0 ? "unknown" : String(n);
        details.createEl("p", { text: `${count(engine.getSyncBaseCount())} indexed · ${count(engine.getVaultFileCount())} vault files` });
        for (const [label, value] of [
            ["Local", engine.getTreeRootHash()], ["Base", engine.getTreeBaseRoot()],
            ["Server", engine.getLastObservedServerRoot()],
        ]) {
            details.createEl("p", { text: label + " root · " + (value ? value.slice(0, 16) + "…" : "unknown") });
        }
        const err = engine.getLastError();
        if (err) {
            details.createEl("p", { cls: "obsetync-status-error",
                text: `Last ${err.origin} error · ${new Date(err.ts).toLocaleString()} · ${err.message.slice(0, 160)}` });
        }
    }
}
