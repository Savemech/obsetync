import { App, Modal, Notice } from "obsidian";
import { formatDebugSummary, type DebugSummaryInput } from "./debug-summary";
export type { DebugSummaryInput } from "./debug-summary";

export interface DebugModalOptions {
    summary: DebugSummaryInput;
    /** false reads local state; true may contact the configured server. */
    loadDetailed: (live: boolean) => Promise<string>;
}

/** Summary is built only from an allowlist; details are requested on demand. */
export class ObsetyncDebugModal extends Modal {
    private readonly summaryText: string;
    private loadDetailed?: (live: boolean) => Promise<string>;
    private readonly supportsConnectionCheck: boolean;
    private readonly localResultMode: boolean;
    private localReport?: string;
    private generation = 0;
    private opened = false;

    constructor(app: App, options: DebugModalOptions | string) {
        super(app);
        if (typeof options === "string") {
            // String mode is reserved for explicitly invoked local tests.
            this.summaryText = "";
            this.localReport = options;
            this.supportsConnectionCheck = false;
            this.localResultMode = true;
        } else {
            this.summaryText = formatDebugSummary(options.summary);
            this.loadDetailed = options.loadDetailed;
            this.supportsConnectionCheck = true;
            this.localResultMode = false;
        }
    }

    onOpen(): void {
        const { contentEl } = this;
        const generation = ++this.generation;
        this.opened = true;
        contentEl.empty();
        contentEl.addClass("obsetync-modal");
        if (this.localResultMode && this.localReport === undefined) {
            contentEl.createEl("h2", { text: "Local test results" });
            contentEl.createEl("p", { text: "Results are no longer available. Run the test again." });
            const close = contentEl.createEl("button", { text: "Close" });
            close.onclick = () => this.close();
            return;
        }
        if (this.localResultMode && this.localReport !== undefined) {
            contentEl.createEl("h2", { text: "Local test results" });
            contentEl.createEl("p", { text: "Review these results before sharing. Copying puts them on your clipboard, where other apps may read them." });
            const result = contentEl.createEl("pre", { text: this.localReport, cls: "obsetync-debug-pre" });
            this.localReport = undefined;
            result.setAttribute("tabindex", "0");
            result.setAttribute("aria-label", "Local test results");
            const localActions = contentEl.createDiv({ cls: "modal-button-container obsetync-modal-actions" });
            const copyLocal = localActions.createEl("button", { text: "Copy local results" });
            copyLocal.onclick = async () => {
                try { await navigator.clipboard.writeText(result.textContent ?? ""); new Notice("Local results copied."); }
                catch { new Notice("Clipboard unavailable — select the results manually."); }
            };
            const closeLocal = localActions.createEl("button", { text: "Close" });
            closeLocal.onclick = () => this.close();
            return;
        }
        contentEl.createEl("h2", { text: "Support information" });
        contentEl.createEl("p", { text: "This summary excludes addresses, device names, file paths and log messages. It still describes your sync state." });
        const summary = contentEl.createEl("pre", { text: this.summaryText, cls: "obsetync-debug-pre" });
        summary.setAttribute("tabindex", "0");
        summary.setAttribute("aria-label", "Shareable support summary");
        contentEl.createEl("p", { text: "Copying puts this summary on your clipboard, where other apps may read it." });

        const actions = contentEl.createDiv({ cls: "modal-button-container obsetync-modal-actions" });
        const copy = actions.createEl("button", { text: "Copy summary", cls: "mod-cta" });
        copy.onclick = async () => {
            try {
                await navigator.clipboard.writeText(this.summaryText);
                new Notice("Summary copied.");
            } catch { new Notice("Clipboard unavailable — select the summary manually."); }
        };
        const local = actions.createEl("button", { text: "Show local details" });
        const connection = this.supportsConnectionCheck
            ? actions.createEl("button", { text: "Run connection check" }) : null;
        const close = actions.createEl("button", { text: "Close" });
        close.onclick = () => this.close();

        const confirmation = contentEl.createDiv();
        const details = contentEl.createDiv();
        let busy = false;
        const showDetails = async (live: boolean) => {
            if (busy || !this.loadDetailed || !this.opened || this.generation !== generation) return;
            busy = true;
            local.disabled = true;
            if (connection) connection.disabled = true;
            confirmation.empty();
            details.empty();
            details.createEl("p", { text: live ? "Checking the connection…" : "Gathering local details…" });
            try {
                const text = await this.loadDetailed(live);
                if (!this.opened || this.generation !== generation) return;
                if (typeof text !== "string") throw new Error("invalid debug report");
                details.empty();
                details.createEl("h3", { text: live ? "Local details and connection check" : "Local details" });
                details.createEl("p", { text: "These details may contain addresses, names, file paths and log messages. Review them before sharing." });
                const pre = details.createEl("pre", { text, cls: "obsetync-debug-pre" });
                pre.setAttribute("tabindex", "0");
                pre.setAttribute("aria-label", "Local diagnostic details");
            } catch {
                if (this.opened && this.generation === generation) {
                    details.empty();
                    details.createEl("p", { text: "Could not gather details. Try again." });
                }
            } finally {
                busy = false;
                if (this.opened && this.generation === generation) {
                    local.disabled = false;
                    if (connection) connection.disabled = false;
                }
            }
        };
        local.onclick = () => { void showDetails(false); };
        if (connection) connection.onclick = () => {
            if (busy) return;
            confirmation.empty();
            confirmation.createEl("p", { text: "This contacts your configured server. The local report may include its address, vault and device identifiers, file paths and logs. Nothing is copied automatically." });
            const confirm = confirmation.createEl("button", { text: "Run connection check now" });
            confirm.onclick = () => { void showDetails(true); };
            const cancel = confirmation.createEl("button", { text: "Cancel" });
            cancel.onclick = () => confirmation.empty();
        };
    }

    onClose(): void {
        this.opened = false;
        this.generation++;
        this.loadDetailed = undefined;
        this.localReport = undefined;
        this.contentEl.empty();
    }
}
