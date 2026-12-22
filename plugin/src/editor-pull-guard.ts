/// <reference lib="es2021.weakref" />
import type { App, Editor, EventRef, MarkdownFileInfo, MarkdownView, TFile } from "obsidian";
import { isSafeVaultPath } from "./delta-validation";

const MAX_OPEN_EDITOR_PATHS = 64;
const MAX_EDITOR_BASELINE_BYTES = 1024 * 1024;
export const EDIT_QUIET_MS = 250;

type EditorInfo = MarkdownView | MarkdownFileInfo;
type OpenEditor = {
    info: EditorInfo;
    editor: Editor;
};

function editorMatchesDisk(editor: Editor, disk: string): boolean {
    if (disk.length > MAX_EDITOR_BASELINE_BYTES || typeof editor.lineCount !== "function" ||
        typeof editor.getLine !== "function") return false;
    const count = editor.lineCount();
    if (!Number.isSafeInteger(count) || count < 1 || count > MAX_EDITOR_BASELINE_BYTES + 1) return false;
    let offset = 0;
    let observedUnits = 0;
    for (let line = 0; line < count; line++) {
        const nextNewline = disk.indexOf("\n", offset);
        const finalLine = line === count - 1;
        if ((!finalLine && nextNewline < 0) || (finalLine && nextNewline >= 0)) return false;
        const end = nextNewline < 0 ? disk.length : nextNewline;
        const value = editor.getLine(line);
        if (typeof value !== "string") return false;
        observedUnits += value.length + (finalLine ? 0 : 1);
        if (observedUnits > MAX_EDITOR_BASELINE_BYTES || value !== disk.slice(offset, end)) return false;
        offset = end + (nextNewline < 0 ? 0 : 1);
    }
    return offset === disk.length;
}

/** UI only. Never retain a closed editor or copy the text on each keystroke. */
export class EditorSaveHints {
    private readonly waiting = new Map<TFile, WeakRef<Editor> | undefined>();
    uncertain = false;
    get pending(): boolean { return this.uncertain || this.waiting.size > 0; }

    edited(file: TFile, editor: Editor): void {
        if (this.waiting.has(file) && this.waiting.get(file)?.deref() === editor) return;
        if (this.waiting.size >= MAX_OPEN_EDITOR_PATHS) { this.uncertain = true; return; }
        this.waiting.set(file, editor && typeof WeakRef === "function" ? new WeakRef(editor) : undefined);
    }

    clear(file: TFile): void { this.waiting.delete(file); }

    // A delayed save of A must not clear edit B, even after switching tabs.
    indexed(app: App, file: TFile, text: string): void {
        if (!this.waiting.has(file)) return;
        try {
            const source = this.waiting.get(file)?.deref();
            if (source && !editorMatchesDisk(source, text)) return;
            let matched = !!source;
            const leaves = app.workspace.getLeavesOfType("markdown");
            if (leaves.length > MAX_OPEN_EDITOR_PATHS) return;
            for (const leaf of leaves) {
                const info = leaf.view as EditorInfo;
                if (info.file !== file) continue;
                if (!info.editor || (info.editor !== source && !editorMatchesDisk(info.editor, text))) return;
                matched = true;
            }
            if (matched) this.clear(file);
        } catch { /* Wait for the next positive editor check. */ }
    }
}

/**
 * Pull-scoped protection for editor bytes which have not reached the vault
 * adapter yet. The ordinary journal/dirty guard cannot see those bytes.
 *
 * The editor-change listener is attached before the baseline audit. Once a
 * path is protected it stays protected for the lifetime of this pull: a later
 * autosave may enqueue it, but cannot make an older remote delta applicable
 * again. Baseline reads are sequential and capped; an oversized or malformed
 * open-editor set fails closed for this pull rather than allocating without a
 * bound or overwriting an editor we could not classify.
 */
export class EditorPullGuard {
    private readonly protectedPaths = new Set<string>();
    private eventRef: EventRef | null = null;
    private protectAll = false;
    private editingUntil = 0;
    private closed = false;

    private constructor(
        private readonly app: Pick<App, "vault" | "workspace">,
        private readonly assertCurrent: () => void,
    ) {}

    static async open(
        app: Pick<App, "vault" | "workspace">,
        assertCurrent: () => void = () => {},
        saves?: EditorSaveHints,
    ): Promise<EditorPullGuard> {
        const guard = new EditorPullGuard(app, assertCurrent);
        try {
            await guard.start(saves);
            if (saves) saves.uncertain = guard.protectedCount > 0;
            return guard;
        } catch (error) {
            guard.close();
            throw error;
        }
    }

    editing(now = performance.now()): boolean {
        return !this.closed && now < this.editingUntil;
    }

    // Protection only grows during a pull, including while a replay is being verified.
    get protectedCount(): number { return this.protectAll ? Infinity : this.protectedPaths.size; }

    has(path: string): boolean {
        return this.protectAll || this.protectedPaths.has(path);
    }

    close(): void {
        if (this.closed) return;
        this.closed = true;
        const ref = this.eventRef;
        this.eventRef = null;
        if (ref) {
            try { this.app.workspace.offref(ref); }
            catch (error) {
                console.warn("[obsetync] failed to detach pull editor guard:", error);
            }
        }
    }

    private async start(saves?: EditorSaveHints): Promise<void> {
        const workspace = this.app.workspace;
        // Narrow compatibility for old embeddings and structural engine tests.
        // Current Obsidian exposes both methods; a partially exposed capability
        // is unsafe and therefore protects every path for this pull.
        const canListen = typeof workspace.on === "function";
        const canEnumerate = typeof workspace.getLeavesOfType === "function";
        const canClose = typeof workspace.offref === "function";
        if (!canListen && !canEnumerate) return;
        if (!canListen || !canEnumerate || !canClose) {
            this.protectAll = true;
            return;
        }

        this.eventRef = workspace.on("editor-change", (_editor, info) => {
            if (this.closed) return;
            this.editingUntil = performance.now() + EDIT_QUIET_MS;
            const path = info?.file?.path;
            if (typeof path === "string" && isSafeVaultPath(path)) {
                this.protectedPaths.add(path);
            }
        });
        this.assertOpenAndCurrent();

        let leaves: ReturnType<typeof workspace.getLeavesOfType>;
        try {
            leaves = workspace.getLeavesOfType("markdown");
        } catch {
            this.protectAll = true;
            return;
        }
        if (!Array.isArray(leaves) || leaves.length > MAX_OPEN_EDITOR_PATHS) {
            this.protectAll = true;
            return;
        }

        const byPath = new Map<string, OpenEditor[]>();
        for (const leaf of leaves) {
            const info = leaf?.view as EditorInfo | undefined;
            const path = info?.file?.path;
            const editor = info?.editor;
            if (typeof path !== "string" || !isSafeVaultPath(path)) continue;
            if (!editor || typeof editor.lineCount !== "function" || typeof editor.getLine !== "function") {
                this.protectedPaths.add(path);
                continue;
            }
            const existing = byPath.get(path);
            const opened = { info, editor };
            if (existing) existing.push(opened);
            else byPath.set(path, [opened]);
        }

        for (const [path, editors] of byPath) {
            this.assertOpenAndCurrent();
            if (this.protectedPaths.has(path)) continue;
            const size = editors[0].info.file?.stat.size;
            if (!Number.isSafeInteger(size) || size! < 0 || size! > MAX_EDITOR_BASELINE_BYTES) {
                this.protectedPaths.add(path);
                continue;
            }
            let disk: string;
            try {
                disk = await this.app.vault.adapter.read(path);
            } catch {
                this.protectedPaths.add(path);
                this.assertOpenAndCurrent();
                continue;
            }
            this.assertOpenAndCurrent();
            if (this.protectedPaths.has(path)) continue;
            try {
                const stable = editors.every(({ info, editor }) =>
                    info.file?.path === path && info.editor === editor && editorMatchesDisk(editor, disk));
                if (!stable) {
                    this.protectedPaths.add(path);
                } else if (saves && editors[0].info.file) {
                    saves.clear(editors[0].info.file);
                }
            } catch {
                this.protectedPaths.add(path);
            }
        }
    }

    private assertOpenAndCurrent(): void {
        if (this.closed) throw new Error("editor pull guard closed during baseline audit");
        this.assertCurrent();
        if (this.closed) throw new Error("editor pull guard closed during baseline audit");
    }
}
