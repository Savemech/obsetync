import { App, Modal, Setting } from "obsidian";
import { syncOverview } from "./sync-health";
import type ObsetyncPlugin from "./main";
import type { FileDelta } from "./api";
import type { FullScanReview } from "./bulk-change-review";
import type { FirstSyncConflictReview } from "./first-sync-conflict";
import type { FirstNotePreview } from "./first-note-preview";

/** A verified server copy is only ever rendered as text in the two sync views. */
export class FirstNoteViews {
    private note: FirstNotePreview | null = null;
    private readonly views = new Set<HTMLDetailsElement>();

    attach(parent: HTMLElement): () => void {
        const view = parent.createEl("details", { cls: "obsetync-note-preview" });
        this.views.add(view);
        this.render(view);
        return () => { this.views.delete(view); view.empty(); view.remove(); };
    }

    show(note: FirstNotePreview | null): void {
        this.note = note;
        for (const view of this.views) this.render(view);
    }

    private render(view: HTMLDetailsElement): void {
        view.empty();
        view.open = false;
        view.hidden = !this.note;
        if (!this.note) return;
        const { path, text } = this.note;
        view.createEl("summary", { text: `Preview · ${path.split("/").pop()}` });
        view.createEl("p", { text: "Read-only server copy. Sync is still in progress." });
        view.createEl("pre", { text, attr: { dir: "auto", tabindex: "0" } });
        view.createEl("p", { text: path, attr: { dir: "auto" } });
    }
}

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
        const deletions = `${deleted} ${deleted === 1 ? "deletion" : "deletions"}`;
        el.createEl("p", { text: `${deletions} · ${created} new · ${modified} changed` });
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
            if (components.length > size) el.createEl("p", {
                text: `Approval covers actions on all ${components.length} paths across all pages. File contents may change before upload.`
            });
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
            text: deleted ? `Scan and sync including ${deletions}` : "Scan and sync" });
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
    private detachNote?: () => void;
    private timer?: number;
    private visibility?: () => void;
    private generation = 0;
    private conflictReview: FirstSyncConflictReview | null = null;
    constructor(app: App, private plugin: ObsetyncPlugin) { super(app); }

    onOpen(): void {
        const generation = ++this.generation;
        const el = this.contentEl;
        el.addClass("obsetync-modal");
        el.createEl("h2", { text: "Sync activity" });
        el.createEl("p", { text: this.plugin.settings.deviceName });
        const title = el.createEl("h3");
        const detail = el.createEl("p");
        const history = el.createEl("p", { cls: "obsetync-status-label" });
        const status = el.createEl("pre", { cls: "obsetync-progress" });
        const summary = el.createEl("p");
        this.detachNote = this.plugin.firstNoteViews?.attach(el);
        const incoming = this.plugin.incomingView;
        const browse = incoming && el.createEl("button", { text: "Browse incoming files" });
        if (browse) browse.onclick = () => {
            if (this.generation !== generation || !this.plugin.syncEngineOrNull()?.incomingFiles()) return;
            this.close();
            incoming.open();
        };
        const localFailures = el.createDiv();
        localFailures.setAttribute("aria-live", "polite");
        const conflictButton = el.createEl("button", { text: "Compare first sync conflict", cls: "mod-cta" });
        conflictButton.hidden = true;
        const conflictArea = el.createDiv({ cls: "obsetync-first-sync-review" });
        let ticket = 0, busy = false;
        let reviewOwner: ReturnType<ObsetyncPlugin["syncEngineOrNull"]> = null;
        const current = (own: NonNullable<ReturnType<ObsetyncPlugin["syncEngineOrNull"]>>, n: number) =>
            this.generation === generation && ticket === n && this.plugin.syncEngineOrNull() === own;
        const clearReview = () => { this.conflictReview = null; reviewOwner = null; conflictArea.empty(); };
        const showError = (paths?: { path: string; copyPath: string | null }) => {
            clearReview();
            const message = conflictArea.createEl("p", { text: paths
                ? "The operation may be partly complete. Keep existing files and check these paths. Use Sync Now, then compare again."
                : "The comparison could not be completed. Your files and queued changes need attention. Use Sync Now, then compare again." });
            message.setAttribute("role", "status");
            message.setAttribute("tabindex", "-1");
            message.focus();
            if (paths) {
                conflictArea.createEl("p", { text: `Original path · ${paths.path}` });
                if (paths.copyPath) conflictArea.createEl("p", { text: `Proposed copy path · ${paths.copyPath}` });
            }
            const retrySync = conflictArea.createEl("button", { text: "Sync Now" });
            retrySync.onclick = async () => {
                const own = this.plugin.syncEngineOrNull();
                if (!own || this.generation !== generation) return;
                retrySync.disabled = true;
                try { await this.plugin.syncNow(); } catch { /* No private errors in the UI. */ }
                if (this.generation === generation && this.plugin.syncEngineOrNull() === own) retrySync.disabled = false;
            };
        };
        conflictButton.onclick = async () => {
            const own = this.plugin.syncEngineOrNull();
            if (!own || busy || this.generation !== generation || !own.hasFirstSyncConflict()) return;
            const n = ++ticket;
            busy = true;
            conflictButton.disabled = true;
            clearReview();
            try {
                const review = await own.reviewFirstSyncConflict();
                if (!current(own, n)) return;
                const validText = (text: unknown): text is string => typeof text === "string" && text.length <= 16_384 &&
                    new TextEncoder().encode(text).byteLength <= 16_384;
                if (!review || typeof review.path !== "string" || !/\.(md|txt)$/i.test(review.path) ||
                    (review.copyPath !== null && typeof review.copyPath !== "string") ||
                    !validText(review.localText) || !validText(review.remoteText)) { showError(); return; }
                this.conflictReview = review;
                reviewOwner = own;
                const description = conflictArea.createEl("p", { text: review.copyPath
                    ? "These versions differ. The original file on this device will be replaced by the server version. This device's version will first be saved as a separate file. Both will sync to other devices."
                    : "The files have identical bytes. Confirm the match to continue sync; no separate copy is needed." });
                description.setAttribute("role", "status");
                conflictArea.createEl("p", { text: `${review.copyPath ? "Server version" : "Both versions"} · ${review.path}` });
                if (review.copyPath) conflictArea.createEl("p", { text: `This device's saved copy · ${review.copyPath}` });
                const cancel = conflictArea.createEl("button", { text: "Cancel" });
                cancel.onclick = () => { ++ticket; clearReview(); conflictButton.focus(); };
                cancel.focus();
                conflictArea.createEl("h3", { text: "This device" });
                const local = conflictArea.createEl("pre", { cls: "obsetync-conflict-preview", text: review.localText });
                local.setAttribute("aria-label", "This device version"); local.setAttribute("tabindex", "0");
                conflictArea.createEl("h3", { text: "Server" });
                const remote = conflictArea.createEl("pre", { cls: "obsetync-conflict-preview", text: review.remoteText });
                remote.setAttribute("aria-label", "Server version"); remote.setAttribute("tabindex", "0");
                const confirm = conflictArea.createEl("button", { cls: "mod-cta",
                    text: review.copyPath ? "Keep both and sync" : "Confirm match and sync" });
                confirm.onclick = async () => {
                    let selected = this.conflictReview;
                    if (busy) return;
                    if (!selected || !current(own, n)) {
                        if (this.generation === generation && ticket === n) { ++ticket; showError(); }
                        return;
                    }
                    busy = true;
                    confirm.disabled = true; cancel.disabled = true; conflictButton.disabled = true;
                    const paths = { path: selected.path, copyPath: selected.copyPath };
                    try {
                        const pending = own.confirmFirstSyncConflict(selected);
                        selected = null;
                        await pending;
                        if (!current(own, n)) return;
                        clearReview();
                        await this.plugin.syncNow();
                        if (current(own, n)) ++ticket;
                    } catch {
                        if (current(own, n)) showError(paths);
                    } finally {
                        busy = false;
                        if (this.generation === generation && this.plugin.syncEngineOrNull() === own) conflictButton.disabled = false;
                    }
                };
            } catch {
                if (current(own, n)) showError();
            } finally {
                busy = false;
                if (this.generation === generation) conflictButton.disabled = false;
            }
        };
        el.createEl("button", { text: "Find deleted files" }).onclick = () => this.plugin.showHistory(null);
        let path = "";
        new Setting(el).setName("Find a queued file")
            .setDesc("Search the first 1,000 queued paths by name or enter an exact path to check the whole queue. Use ./ for root files.")
            .addText(input => {
            input.inputEl.setAttribute("aria-label", "Find a queued file by name or exact path");
            input.setPlaceholder("Name or exact path").onChange(value => { path = value; if (!document.hidden) refresh(); });
        });
        const list = el.createEl("ul");
        const reason = el.createEl("p");
        let previousList: string | null = null;
        let previousFailures: readonly string[] = [];
        const refresh = () => {
            status.setText(this.plugin.activityStatus());
            const engine = this.plugin.syncEngineOrNull();
            const failedPaths = engine?.getLocalCheck?.()?.failedPaths?.slice(0, 8) ?? [];
            if (failedPaths.length !== previousFailures.length || failedPaths.some((path, i) => path !== previousFailures[i])) {
                previousFailures = failedPaths;
                localFailures.empty();
                if (failedPaths.length) {
                    localFailures.createEl("p", { text: "Local files that could not be checked (up to 8):" });
                    const paths = localFailures.createEl("ul");
                    paths.setAttribute("aria-label", "Local files that could not be checked");
                    for (const path of failedPaths) paths.createEl("li").textContent = path;
                }
            }
            if (reviewOwner && (reviewOwner !== engine || (!busy && !engine?.hasFirstSyncConflict()))) { ++ticket; clearReview(); }
            if (browse) browse.hidden = !engine?.incomingFiles();
            conflictButton.hidden = !engine?.hasFirstSyncConflict();
            const view = syncOverview(engine);
            title.setText(view.title);
            detail.setText(view.detail);
            history.setText(view.history);
            const preview = engine?.pendingPreview(path);
            const limited = preview && !preview.exact && preview.scanned < preview.total;
            summary.setText(view.queue + (limited
                ? ` · checked first ${preview.scanned} of ${preview.total} queued paths · up to 30 matches`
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
        this.generation++;
        this.detachNote?.();
        this.conflictReview = null;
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
