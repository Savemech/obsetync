import { App, Modal, Notice, Setting } from "obsidian";
import { PlatformIO } from "./platform";
export { conflictCopyPath } from "./conflict-path";

interface ConflictInfo {
    original: string | null;
    preservedAs: string;
}

/**
 * Modal for resolving sync conflicts.
 * Shows a list of conflicted files and lets the user choose which to keep.
 */
export class ObsetyncConflictModal extends Modal {
    private conflicts: ConflictInfo[];
    private io: PlatformIO;
    private onResolved: () => void;
    private revoked = false;
    private activeHandlers = 0;
    private readonly resolving = new Set<ConflictInfo>();
    private drainWork: Promise<void> | null = null;
    private resolveDrain: (() => void) | null = null;

    constructor(
        app: App,
        io: PlatformIO,
        conflicts: ConflictInfo[],
        onResolved: () => void
    ) {
        super(app);
        this.io = io;
        this.conflicts = conflicts;
        this.onResolved = onResolved;
    }

    onOpen(): void {
        const { contentEl } = this;
        contentEl.empty();
        contentEl.createEl("h2", { text: "Sync Conflicts" });
        contentEl.createEl("p", {
            text: `${this.conflicts.length} file(s) have conflicting changes.`,
        });

        for (const conflict of this.conflicts) {
            const div = contentEl.createDiv({ cls: "obsetync-conflict" });
            if (conflict.original === null) {
                div.createEl("strong", { text: conflict.preservedAs });
                div.createEl("p", { text: "Compare this copy with the original in your vault. Its filename may contain a shortened original name." });
                continue;
            }
            const original = conflict.original;
            div.createEl("strong", { text: original });

            const preview = div.createDiv();
            const paths = [original, conflict.preservedAs];
            const stats = () => Promise.all(paths.map(path => this.io.stat(path)));
            let reviewed: string | undefined;
            let needsPreview = false;
            const stillCurrent = async () => {
                if (!needsPreview) return true;
                if (reviewed && reviewed === JSON.stringify(await stats())) return true;
                new Notice("Files changed or preview unavailable. Compare again or keep both files.");
                return false;
            };
            new Setting(div).addButton(btn => btn.setButtonText("Compare").onClick(() =>
                this.runResolution(conflict, async () => {
                    needsPreview = true;
                    reviewed = undefined;
                    try {
                        const before = await stats();
                        let description = paths.map((path, i) => `${path}: ${before[i]?.size ?? "missing"} bytes`).join("\n");
                        if (before.some(stat => stat === null)) throw new Error("One file is missing.");
                        if (/\.(md|txt)$/i.test(original) && before.every(stat => stat && stat.size <= 65536)) {
                            const [remote, local] = await Promise.all(paths.map(async path =>
                                new TextDecoder("utf-8", { fatal: true }).decode(await this.io.readFile(path))));
                            const a = remote.split("\n"), b = local.split("\n");
                            let i = 0;
                            while (i < a.length && i < b.length && a[i] === b[i]) i++;
                            description += i === a.length && i === b.length ? "\nIdentical text." :
                                `\nFirst difference at line ${i + 1}\nRemote:\n${a.slice(i, i + 6).join("\n").slice(0, 1000)}\nLocal copy:\n${b.slice(i, i + 6).join("\n").slice(0, 1000)}`;
                        }
                        if (JSON.stringify(before) !== JSON.stringify(await stats())) throw new Error("Files changed. Compare again.");
                        reviewed = JSON.stringify(before);
                        if (!this.revoked) { preview.empty(); preview.createEl("pre", { text: description }); }
                    } catch (e) {
                        if (!this.revoked) { preview.empty(); preview.createEl("p", { text: String(e) }); }
                    }
                    return false;
                })));
            new Setting(div)
                .setName("Resolution")
                .setDesc(
                    `Conflict copy saved as: ${conflict.preservedAs}`
                )
                .addButton((btn) =>
                    btn.setButtonText("Keep Remote").onClick(() => this.runResolution(conflict, async () => {
                        if (needsPreview && !await stillCurrent()) return false;
                        // Delete the conflict copy, keep the winner.
                        await this.io.deleteFile(conflict.preservedAs);
                    }))
                )
                .addButton((btn) =>
                    btn.setButtonText("Keep Local").onClick(() => this.runResolution(conflict, async () => {
                        // Replace winner with preserved copy.
                        const data = await this.io.readFile(conflict.preservedAs);
                        if (needsPreview && !await stillCurrent()) return false;
                        await this.io.writeFile(original, data);
                        await this.io.deleteFile(conflict.preservedAs);
                    }))
                )
                .addButton((btn) =>
                    btn.setButtonText("Keep Both").onClick(() => this.runResolution(conflict, async () => {
                        // Just remove from conflict list, files stay as-is.
                    }))
                );
        }
    }

    /** Close UI admission synchronously. Operations that entered before this
     * cut retain ownership of their complete read/write/delete sequence. */
    revoke(): void {
        if (this.revoked) return;
        this.revoked = true;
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

    private runResolution(conflict: ConflictInfo, operation: () => Promise<void | false>): Promise<void> {
        if (this.revoked || !this.conflicts.includes(conflict) || this.resolving.has(conflict)) {
            return Promise.resolve();
        }
        this.resolving.add(conflict);
        this.activeHandlers++;
        const release = () => {
            this.resolving.delete(conflict);
            this.activeHandlers--;
            this.completeDrainIfReady();
        };
        try {
            return Promise.resolve(operation()).then(result => {
                if (!this.revoked && result !== false) this.removeConflict(conflict);
            }).finally(release);
        } catch (error) {
            release();
            return Promise.reject(error);
        }
    }

    private completeDrainIfReady(): void {
        if (!this.revoked || this.activeHandlers !== 0 || !this.resolveDrain) return;
        const resolve = this.resolveDrain;
        this.resolveDrain = null;
        resolve();
    }

    private removeConflict(conflict: ConflictInfo): void {
        this.conflicts = this.conflicts.filter((c) => c !== conflict);
        if (this.conflicts.length === 0) {
            this.close();
            this.onResolved();
        } else {
            this.onOpen(); // Refresh.
        }
    }

    onClose(): void {
        // Obsidian's close button is also a synchronous admission cut.
        this.revoked = true;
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
