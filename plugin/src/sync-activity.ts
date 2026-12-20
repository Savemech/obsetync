import { App, Modal, Setting } from "obsidian";
import { syncOverview } from "./sync-health";
import type ObsetyncPlugin from "./main";
import type { FileDelta } from "./api";

export class ActivityModal extends Modal {
    private timer?: number;
    constructor(app: App, private plugin: ObsetyncPlugin) { super(app); }

    onOpen(): void {
        const el = this.contentEl;
        el.createEl("h2", { text: "Sync activity" });
        el.createEl("p", { text: this.plugin.settings.deviceName });
        const title = el.createEl("h3");
        const detail = el.createEl("p");
        const history = el.createEl("p", { cls: "obsetync-status-label" });
        const status = el.createEl("pre", { cls: "obsetync-progress" });
        const summary = el.createEl("p");
        el.createEl("button", { text: "Find deleted files" }).onclick = () => this.plugin.showHistory(null);
        let path = "";
        new Setting(el).setName("Find a queued file").addText(input =>
            input.setPlaceholder("Exact vault path").onChange(value => { path = value; refresh(); }));
        const list = el.createEl("ul");
        const reason = el.createEl("p");
        let previousList: string | null = null;
        const refresh = () => {
            status.setText(this.plugin.activityStatus());
            const engine = this.plugin.syncEngineOrNull();
            const view = syncOverview(engine);
            title.setText(view.title);
            detail.setText(view.detail);
            history.setText(view.history);
            summary.setText(view.queue + (engine?.getPendingChangeCount() ?
                (path ? " · exact path lookup" : " · showing up to 30") : ""));
            const rows = engine?.pendingPreview(path) ?? [];
            const text = [path, ...rows].join("\n");
            if (previousList !== text) {
                list.empty();
                for (const row of rows) list.createEl("li", { text: row });
                if (path && !rows.length) list.createEl("li", { text: "No queued match." });
                previousList = text;
            }
            const error = engine?.getLastError();
            reason.setText(engine?.getRootSyncStatus().reason ||
                (error ? `Last ${error.origin} error · ${new Date(error.ts).toLocaleTimeString()} · ${error.message}` : ""));
        };
        refresh();
        this.timer = window.setInterval(refresh, 1000);
    }
    onClose(): void { window.clearInterval(this.timer); this.contentEl.empty(); }
}

export class FileHistoryModal extends Modal {
    private generation = 0;
    constructor(app: App, private plugin: ObsetyncPlugin, private path: string | null,
        private assertScope: () => void) { super(app); }

    onOpen(): void {
        const el = this.contentEl;
        el.createEl("h2", { text: this.path ? "Note history" : "Deleted files" });
        const input = el.createEl("input", { type: "search" });
        input.setAttribute("aria-label", this.path ? "Exact vault path" : "Deleted path contains");
        input.placeholder = this.path ? "Exact vault path" : "Filter deleted paths";
        input.value = this.path ?? "";
        const button = el.createEl("button", { text: "Search recent revisions" });
        const status = el.createEl("p");
        const rows = el.createDiv();
        input.oninput = () => { this.generation++; rows.empty(); status.setText(""); button.disabled = false; };
        button.onclick = async () => {
            const generation = ++this.generation;
            const query = input.value;
            button.disabled = true;
            rows.empty();
            status.setText("Loading recent revisions…");
            try {
                this.assertScope();
                const entries = await this.plugin.getRootHistory();
                let count = 0;
                for (const [index, entry] of entries.entries()) {
                    let cursor: Uint8Array | null = null;
                    do {
                        if (this.generation !== generation) return;
                        this.assertScope();
                        status.setText(`Checking revision ${index + 1} of ${entries.length}…`);
                        const page = await this.plugin.readHistoryPage(entry, cursor);
                        if (this.generation !== generation) return;
                        this.assertScope();
                        for (const delta of page.deltas) {
                            if (this.path ? delta.path !== query && delta.old_path !== query :
                                delta.action !== "deleted" || !delta.path.includes(query)) continue;
                            this.row(rows, entry.created_ms, delta, generation);
                            if (++count === 50) {
                                status.setText("Showing the 50 newest matches. Narrow the path to search again.");
                                return;
                            }
                        }
                        cursor = page.nextCursor;
                    } while (cursor);
                }
                if (this.generation === generation) status.setText(`${count} matches across ${entries.length} recent revisions.`);
            } catch (e) {
                if (this.generation === generation) status.setText(`History unavailable: ${String(e)}`);
            } finally { if (this.generation === generation) button.disabled = false; }
        };
        if (this.path) button.click();
    }

    private row(parent: HTMLElement, time: number, delta: FileDelta, generation: number): void {
        const row = parent.createDiv();
        row.createEl("p", { text: `${new Date(time).toLocaleString()} · ${delta.action} · ${delta.path}` });
        if (delta.action === "deleted") {
            if (!this.path) row.createEl("button", { text: "Earlier versions" }).onclick = () => this.plugin.showHistory(delta.path);
            return;
        }
        const { hash, size } = delta;
        if (!hash || size === undefined || size > 65536 || !/\.(md|txt)$/i.test(delta.path)) return;
        const preview = row.createEl("button", { text: "Preview version" });
        preview.onclick = async () => {
            preview.disabled = true;
            try {
                this.assertScope();
                const text = await this.plugin.readHistoryText(hash, size);
                if (generation !== this.generation) return;
                this.assertScope();
                row.createEl("pre", { text });
                const copy = row.createEl("button", { text: "Restore a copy in vault root" });
                copy.onclick = async () => {
                    if (generation !== this.generation) return;
                    copy.disabled = true;
                    try {
                        this.assertScope();
                        const file = await this.plugin.restoreHistoryCopy(delta.path, text);
                        if (generation === this.generation) row.createEl("p", { text: `Created ${file}` });
                    } catch (e) {
                        if (generation === this.generation) { row.createEl("p", { text: String(e) }); copy.disabled = false; }
                    }
                };
            } catch (e) {
                if (generation === this.generation) { row.createEl("p", { text: String(e) }); preview.disabled = false; }
            }
        };
    }

    onClose(): void { this.generation++; this.contentEl.empty(); }
}
