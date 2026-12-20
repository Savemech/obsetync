import { App, Modal, Setting } from "obsidian";
import { syncOverview } from "./sync-health";
import type ObsetyncPlugin from "./main";
import type { FileDelta } from "./api";
import type { FullScanReview } from "./bulk-change-review";

export class FullScanModal extends Modal {
    private closed = false;
    private submitted = false;

    constructor(app: App, private target: string, private review: FullScanReview,
        private submit: () => void, private release: (submitted: boolean) => void) { super(app); }

    onOpen(): void {
        const el = this.contentEl;
        el.addClass("obsetync-modal");
        const { components, created, modified, deleted } = this.review;
        el.createEl("h2", { text: "Review full rescan" });
        el.createEl("p", { text: this.target, cls: "obsetync-history-row" });
        el.createEl("p", { text: `${deleted} deletions · ${created} new · ${modified} changed` });
        if (deleted) el.createEl("p", { cls: "obsetync-status-error",
            text: "Deletions appear first. Sync can remove these files from the server and other devices. Check your backup." });
        el.createEl("p", { text: "These candidates come from paths, dates, sizes and queued edits. The scan will check contents before sending changes." });
        if (components.length) {
            const range = el.createEl("p");
            range.setAttribute("role", "status");
            const list = el.createEl("ol", { cls: "obsetync-history-list" });
            list.setAttribute("tabindex", "0");
            const pages = el.createDiv({ cls: "obsetync-modal-actions" });
            const previous = pages.createEl("button", { text: "Previous" });
            const next = pages.createEl("button", { text: "Next" });
            const size = 25;
            const show = (start: number) => {
                const end = Math.min(start + size, components.length);
                range.setText(`${start + 1}–${end} of ${components.length} paths`);
                list.empty();
                list.start = start + 1;
                list.scrollTop = 0;
                for (let i = start; i < end; i++) {
                    const { path, action } = components[i];
                    list.createEl("li", { text: `${action} · ${path}` });
                }
                previous.disabled = start === 0;
                next.disabled = end === components.length;
                previous.onclick = () => show(Math.max(0, start - size));
                next.onclick = () => { if (end < components.length) show(end); };
            };
            pages.hidden = components.length <= size;
            show(0);
        }
        const controls = el.createDiv({ cls: "obsetync-modal-actions" });
        controls.createEl("button", { text: "Cancel" }).onclick = () => this.close();
        const confirm = controls.createEl("button", { cls: deleted ? "mod-warning" : "mod-cta",
            text: deleted ? `Scan and sync including ${deleted} deletions` : "Scan and sync" });
        confirm.onclick = () => {
            if (this.closed || this.submitted) return;
            this.submitted = true;
            this.close();
            this.submit();
        };
    }

    onClose(): void {
        if (this.closed) return;
        this.closed = true;
        this.contentEl.empty();
        this.release(this.submitted);
    }
}

export class ActivityModal extends Modal {
    private timer?: number;
    private visibility?: () => void;
    constructor(app: App, private plugin: ObsetyncPlugin) { super(app); }

    onOpen(): void {
        const el = this.contentEl;
        el.addClass("obsetync-modal");
        el.createEl("h2", { text: "Sync activity" });
        el.createEl("p", { text: this.plugin.settings.deviceName });
        const title = el.createEl("h3");
        const detail = el.createEl("p");
        const history = el.createEl("p", { cls: "obsetync-status-label" });
        const status = el.createEl("pre", { cls: "obsetync-progress" });
        const summary = el.createEl("p");
        el.createEl("button", { text: "Find deleted files" }).onclick = () => this.plugin.showHistory(null);
        let path = "";
        new Setting(el).setName("Find a queued file")
            .setDesc("Searches the first 1,000 queued paths. Enter an exact path to check the whole queue; prefix root files with ./.")
            .addText(input => {
            input.inputEl.setAttribute("aria-label", "Find a queued file by name or exact path");
            input.setPlaceholder("File name or exact vault path").onChange(value => { path = value; if (!document.hidden) refresh(); });
        });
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
            const preview = engine?.pendingPreview(path);
            summary.setText(view.queue + (preview ? preview.exact
                ? " · exact path lookup in the current queue"
                : ` · checked first ${preview.scanned} of ${preview.total} queued paths · up to 30 matches`
                : ""));
            const rows = preview?.rows ?? [];
            const text = [path, preview ? "available" : "unavailable", ...rows].join("\n");
            if (previousList !== text) {
                list.empty();
                for (const row of rows) list.createEl("li", { text: row });
                if (path && !rows.length) list.createEl("li", { text: preview
                    ? "No match in the checked paths." : "Queue unavailable while sync is starting." });
                previousList = text;
            }
            const error = engine?.getLastError();
            reason.setText(engine?.getRootSyncStatus().reason ||
                (error ? `Last ${error.origin} error · ${new Date(error.ts).toLocaleTimeString()} · ${error.message}` : ""));
        };
        this.visibility = () => {
            window.clearInterval(this.timer);
            this.timer = undefined;
            if (document.hidden) return;
            refresh();
            this.timer = window.setInterval(() => { if (!document.hidden) refresh(); }, 1000);
        };
        document.addEventListener("visibilitychange", this.visibility);
        this.visibility();
    }
    onClose(): void {
        window.clearInterval(this.timer);
        if (this.visibility) document.removeEventListener("visibilitychange", this.visibility);
        this.visibility = undefined;
        this.contentEl.empty();
    }
}

export class FileHistoryModal extends Modal {
    private generation = 0;
    private visibilityWaiters = new Set<() => void>();
    constructor(app: App, private plugin: ObsetyncPlugin, private path: string | null,
        private assertScope: () => void) { super(app); }

    private async visible(generation: number): Promise<boolean> {
        if (generation !== this.generation) return false;
        if (typeof document === "undefined" || !document.hidden) return true;
        await new Promise<void>(resolve => {
            const finish = () => {
                document.removeEventListener("visibilitychange", changed);
                this.visibilityWaiters.delete(finish);
                resolve();
            };
            const changed = () => { if (!document.hidden) finish(); };
            this.visibilityWaiters.add(finish);
            document.addEventListener("visibilitychange", changed);
        });
        return generation === this.generation;
    }

    onOpen(): void {
        const el = this.contentEl;
        el.addClass("obsetync-modal");
        el.createEl("h2", { text: this.path ? "Note history" : "Deleted files" });
        el.createEl("p", { text: "Searches the server's recent revisions, up to 50 matches. Older versions may no longer be available." });
        const input = el.createEl("input", { type: "search" });
        input.setAttribute("aria-label", this.path ? "Exact vault path" : "Deleted path contains");
        input.placeholder = this.path ? "Exact vault path" : "Filter deleted paths";
        input.value = this.path ?? "";
        const button = el.createEl("button", { text: "Search recent revisions" });
        const status = el.createEl("p");
        status.setAttribute("role", "status");
        const rows = el.createDiv();
        input.onkeydown = event => {
            if (event.key === "Enter" && !button.disabled) { event.preventDefault(); button.click(); }
        };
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
                if (!await this.visible(generation)) return;
                let count = 0;
                for (const entry of entries) {
                    let cursor: Uint8Array | null = null;
                    do {
                        if (this.generation !== generation) return;
                        this.assertScope();
                        const page = await this.plugin.readHistoryPage(entry, cursor);
                        if (!await this.visible(generation)) return;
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
                if (await this.visible(generation)) status.setText("History unavailable. Check the connection, then close and reopen history.");
            } finally { if (this.generation === generation) button.disabled = false; }
        };
        if (this.path) void this.visible(this.generation).then(visible => { if (visible) button.click(); });
    }

    private row(parent: HTMLElement, time: number, delta: FileDelta, generation: number): void {
        const row = parent.createDiv({ cls: "obsetync-history-row" });
        row.createEl("p", { text: `${new Date(time).toLocaleString()} · ${delta.action} · ${delta.path}` });
        if (delta.action === "deleted") {
            if (!this.path) row.createEl("button", { text: "Earlier versions" }).onclick = () => this.plugin.showHistory(delta.path);
            return;
        }
        const { hash, size } = delta;
        if (!hash || !Number.isSafeInteger(size) || size! < 0) {
            row.createEl("p", { text: "Preview unavailable: this revision lacks content details. Try another version or the server version explorer." });
            return;
        }
        if (!/\.(md|txt)$/i.test(delta.path) || size! > 65536) {
            row.createEl("p", { text: "Preview and copy support Markdown or text up to 64 KiB. Try another version or the server version explorer." });
            return;
        }
        const preview = row.createEl("button", { text: "Preview version" });
        preview.onclick = async () => {
            preview.disabled = true;
            try {
                this.assertScope();
                const text = await this.plugin.readHistoryText(hash, size!);
                if (!await this.visible(generation)) return;
                this.assertScope();
                row.createEl("pre", { text, cls: "obsetync-history-preview" });
                const name = delta.path.split("/").pop()!;
                const dot = name.lastIndexOf(".");
                row.createEl("p", { text: `Creates ${name.slice(0, dot)} (restored <time>)${name.slice(dot)} in the vault root. Existing files are not overwritten.` });
                const copy = row.createEl("button", { text: "Restore a copy in vault root" });
                copy.onclick = async () => {
                    if (generation !== this.generation) return;
                    copy.disabled = true;
                    try {
                        this.assertScope();
                        const file = await this.plugin.restoreHistoryCopy(delta.path, text);
                        if (await this.visible(generation)) {
                            row.createEl("p", { text: `Created ${file}` });
                            const open = row.createEl("a", { text: `Open ${file}`, href: "#" });
                            open.onclick = async event => {
                                event.preventDefault();
                                try { this.assertScope(); await this.app.workspace.openLinkText(file, "", false); }
                                catch { if (await this.visible(generation)) row.createEl("p", { text: "Could not open the copy. Find it in the vault root." }); }
                            };
                        }
                    } catch (e) {
                        if (await this.visible(generation)) { row.createEl("p", { text: "Could not create the copy. Check vault access and free space, then try again." }); copy.disabled = false; }
                    }
                };
            } catch (e) {
                if (await this.visible(generation)) { row.createEl("p", { text: "Could not load this version. Check the connection and try again." }); preview.disabled = false; }
            }
        };
    }

    onClose(): void {
        this.generation++;
        for (const finish of [...this.visibilityWaiters]) finish();
        this.contentEl.empty();
    }
}
