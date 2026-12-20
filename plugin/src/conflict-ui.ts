import { App, Modal, Notice, Setting, TFile } from "obsidian";
import { PlatformIO } from "./platform";
import { isSafeVaultPath } from "./delta-validation";
import { reserveTransientWorkset } from "./transient-memory";
import type { FileStat } from "./file-safety";
export { conflictCopyPath } from "./conflict-path";

const COMPARISON_LIMIT = 16 * 1024;

function safeConflictPath(path: string): boolean {
    return isSafeVaultPath(path) && !path.toLowerCase().startsWith(".obsidian/");
}

interface ConflictInfo {
    original: string | null;
    preservedAs: string;
}

/**
 * Modal for resolving sync conflicts.
 * Shows conflicted files without mutating either version.
 */
export class ObsetyncConflictModal extends Modal {
    private conflicts: ConflictInfo[];
    private io: PlatformIO;
    private revoked = false;
    private readonly abortController = new AbortController();
    private activeHandlers = 0;
    private readonly resolving = new Set<ConflictInfo>();
    private drainWork: Promise<void> | null = null;
    private resolveDrain: (() => void) | null = null;

    constructor(
        app: App,
        io: PlatformIO,
        conflicts: ConflictInfo[]
    ) {
        super(app);
        this.io = io;
        this.conflicts = conflicts;
    }

    onOpen(): void {
        const { contentEl } = this;
        contentEl.empty();
        contentEl.addClass("obsetync-modal");
        contentEl.createEl("h2", { text: "Sync conflicts" });
        contentEl.createEl("p", { text: "Available files are kept. Open them and merge the changes into the note you want to keep. " +
            "Save and check the result before you rename or remove the conflict copy. " +
            "It stays in this list while its name is unchanged. Changes can sync to other devices." });

        for (const conflict of this.conflicts) {
            const div = contentEl.createDiv({ cls: "obsetync-conflict" });
            const original = conflict.original;
            if (original) div.createEl("p", { text: `Original: ${original}` });
            else div.createEl("p", { text: "The original path cannot be identified safely." });
            div.createEl("p", { text: `Conflict copy: ${conflict.preservedAs}` });

            const preview = div.createDiv();
            preview.setAttribute("aria-live", "polite");
            if (original) new Setting(div).addButton(btn => btn.setButtonText("Compare").onClick(() =>
                this.runAction(conflict, async () => {
                    try {
                        if (!safeConflictPath(original) || !safeConflictPath(conflict.preservedAs) ||
                            original === conflict.preservedAs || !/\.(md|txt)$/i.test(original)) {
                            throw new Error("Comparison unavailable for these paths or file types.");
                        }
                        const paths = [original, conflict.preservedAs];
                        const stats = await Promise.all(paths.map(path => this.io.stat(path)));
                        if (stats.some(stat => !stat || !Number.isSafeInteger(stat.size) || stat.size < 0 ||
                            stat.size > COMPARISON_LIMIT || !Number.isFinite(stat.mtime) || stat.mtime < 0)) {
                            throw new Error("Comparison unavailable: a file is missing or too large.");
                        }
                        const before = stats as [FileStat, FileStat];
                        const first = await this.readComparison(paths[0], before[0]);
                        if (this.revoked) return;
                        const second = await this.readComparison(paths[1], before[1]);
                        if (this.revoked) return;
                        if (JSON.stringify(before) !== JSON.stringify(await Promise.all(paths.map(path => this.io.stat(path))))) {
                            throw new Error("Files changed during comparison. Compare again.");
                        }
                        const a = first.split("\n"), b = second.split("\n");
                        let i = 0;
                        while (i < a.length && i < b.length && a[i] === b[i]) i++;
                        const description = i === a.length && i === b.length ? "Identical text." :
                            `First difference at line ${i + 1}\nOriginal:\n${a.slice(i, i + 6).join("\n").slice(0, 1000)}\nConflict copy:\n${b.slice(i, i + 6).join("\n").slice(0, 1000)}`;
                        if (!this.revoked) {
                            preview.empty();
                            preview.createEl("p", { text: "Comparison is a snapshot; files may change afterwards. Neither file is changed." });
                            const output = preview.createEl("pre", { cls: "obsetync-conflict-preview", text: description });
                            output.tabIndex = 0;
                            output.setAttribute("aria-label", "Conflict comparison");
                        }
                    } catch (error) {
                        if (!this.revoked) {
                            preview.empty();
                            const reason = error instanceof Error && /^(Comparison unavailable|Files changed)/.test(error.message)
                                ? error.message : "Comparison unavailable because a file could not be read safely.";
                            preview.createEl("p", { text: `${reason} Available files remain unchanged. Open them to compare manually.` });
                        }
                    }
                })));
            const actions = new Setting(div).setName("Open files").setDesc(
                "Opening a file closes this window. Use Show sync conflicts to return.");
            if (original) actions.addButton(btn => btn.setButtonText("Open both files").onClick(() =>
                this.runAction(conflict, () => this.openConflictFiles([original, conflict.preservedAs]))));
            if (original) actions.addButton(btn => btn.setButtonText("Open original").onClick(() =>
                this.runAction(conflict, () => this.openConflictFiles([original]))));
            actions.addButton(btn => btn.setButtonText("Open conflict copy").onClick(() =>
                this.runAction(conflict, () => this.openConflictFiles([conflict.preservedAs]))));
        }
        new Setting(contentEl).addButton(btn => btn.setButtonText("Keep both and close").setCta().onClick(() => this.close()));
    }

    private async readComparison(path: string, stat: FileStat): Promise<string> {
        if (this.io.readFileIdentityVerified) {
            const lease = await reserveTransientWorkset(stat.size * 3 + 65536, { signal: this.abortController.signal });
            try {
                const bytes = await this.io.readFileIdentityVerified(path, stat, this.abortController.signal);
                if (bytes !== null) {
                    if (bytes.byteLength !== stat.size || bytes.buffer.byteLength > COMPARISON_LIMIT) throw new Error("invalid bounded read");
                    return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
                }
            } finally { lease.release(); }
        }
        if (!stat.size || !this.io.openMobileRangeReader) throw new Error("bounded reader unavailable");
        const reader = await this.io.openMobileRangeReader(path, stat, this.abortController.signal);
        if (!reader) throw new Error("bounded reader unavailable");
        try {
            const part = await reader.read(0, stat.size, this.abortController.signal);
            try {
                if (part.bytes.byteLength !== stat.size || part.bytes.buffer.byteLength > COMPARISON_LIMIT) throw new Error("invalid bounded read");
                return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(part.bytes);
            } finally { part.release(); }
        } finally { reader.close(); }
    }

    private async openConflictFiles(paths: string[]): Promise<void> {
        if (paths.some(path => !safeConflictPath(path))) { new Notice("This file path cannot be opened safely."); return; }
        try {
            const files = paths.map(path => this.app.vault.getAbstractFileByPath(path));
            if (files.some(file => !(file instanceof TFile))) { new Notice("File unavailable. All available versions remain unchanged."); return; }
            for (const file of files) {
                if (this.revoked) return;
                await this.app.workspace.getLeaf(true).openFile(file as TFile);
            }
            if (!this.revoked) this.close();
        } catch { if (!this.revoked) new Notice("Could not open the file. Available files remain unchanged."); }
    }

    /** Close UI admission synchronously and drain already-started reads. */
    revoke(): void {
        if (this.revoked) return;
        this.revoked = true;
        this.abortController.abort();
        this.close();
    }

    /** Repeated terminal owners join the same exact admitted-handler tail. */
    closeAndDrain(): Promise<void> {
        this.revoke();
        if (!this.drainWork) {
            this.drainWork = new Promise<void>(resolve => { this.resolveDrain = resolve; });
            this.completeDrainIfReady();
        }
        return this.drainWork;
    }

    private runAction(conflict: ConflictInfo, operation: () => Promise<void>): Promise<void> {
        if (this.revoked || !this.conflicts.includes(conflict) || this.resolving.has(conflict)) return Promise.resolve();
        this.resolving.add(conflict);
        this.activeHandlers++;
        return Promise.resolve().then(() => {
            if (!this.revoked) return operation();
        }).finally(() => {
            this.resolving.delete(conflict);
            this.activeHandlers--;
            this.completeDrainIfReady();
        });
    }

    private completeDrainIfReady(): void {
        if (!this.revoked || this.activeHandlers !== 0 || !this.resolveDrain) return;
        const resolve = this.resolveDrain;
        this.resolveDrain = null;
        resolve();
    }

    onClose(): void {
        // Obsidian's close button is also a synchronous admission cut.
        this.revoked = true;
        this.abortController.abort();
        this.contentEl.empty();
        this.completeDrainIfReady();
    }
}

const CONFLICT_COPY_RE = /^(.*) \(conflict (?:[^()/]+ [0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{4}|(sync [a-f0-9]{64}))\)(\.[^./]+)?$/;

/** Scan the vault for conflict-copy files and return conflict info. */
export function findConflicts(io: PlatformIO): ConflictInfo[] {
    const files = io.listFiles();
    const conflicts: ConflictInfo[] = [];

    for (const path of files) {
        const parts = path.match(CONFLICT_COPY_RE);
        if (parts) {
            conflicts.push({
                original: parts[2] ? null : parts[1] + (parts[3] ?? ""),
                preservedAs: path,
            });
        }
    }

    return conflicts;
}
