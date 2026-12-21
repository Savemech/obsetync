import { ItemView, Notice } from "obsidian";
import type { Plugin, WorkspaceLeaf } from "obsidian";
import { renderIncomingList, type IncomingFiles } from "./incoming-list";

const VIEW_TYPE = "obsetync-incoming";

/** Install once on mobile. Starting a new pull refreshes only an already-open view. */
export function installIncomingView(plugin: Plugin, getSource: () => IncomingFiles | undefined) {
    let disposed = false;
    let opening: Promise<void> | null = null;
    const views = new Set<IncomingView>();

    class IncomingView extends ItemView {
        private release?: () => void;

        constructor(leaf: WorkspaceLeaf) {
            super(leaf);
            this.navigation = false;
        }
        getViewType(): string { return VIEW_TYPE; }
        getDisplayText(): string { return "Incoming files"; }
        getIcon(): string { return "cloud-download"; }

        async onOpen(): Promise<void> {
            if (disposed) return;
            views.add(this);
            let source: IncomingFiles | undefined;
            try { source = getSource(); } catch { /* Treat a retired scope as inactive. */ }
            this.render(source);
        }
        async onClose(): Promise<void> {
            views.delete(this);
            this.clear();
        }
        clear(): void {
            this.release?.();
            this.release = undefined;
            this.contentEl.replaceChildren();
        }
        render(source: IncomingFiles | undefined): void {
            this.clear();
            if (disposed) return;
            if (source && !source.signal.aborted) {
                const detach = renderIncomingList(this.contentEl, source);
                const ended = () => this.render(undefined);
                source.signal.addEventListener("abort", ended, { once: true });
                this.release = () => {
                    source.signal.removeEventListener("abort", ended);
                    detach();
                };
                return;
            }
            const section = document.createElement("section");
            section.className = "obsetync-incoming";
            const title = document.createElement("h2");
            title.className = "obsetync-incoming-title";
            title.textContent = "Incoming files";
            const message = document.createElement("p");
            message.className = "obsetync-incoming-status";
            message.textContent = "During the first sync you can find files here. Downloaded files are in Files.";
            section.append(title, message);
            this.contentEl.append(section);
        }
    }

    plugin.registerView(VIEW_TYPE, leaf => new IncomingView(leaf));
    const open = () => {
        if (disposed || opening) return;
        const work = (async () => {
            const workspace = plugin.app.workspace;
            let leaf: WorkspaceLeaf | null = workspace.getLeavesOfType(VIEW_TYPE)[0] ?? null;
            if (!leaf) {
                // The public API creates a new sidebar leaf, leaving Files intact.
                leaf = workspace.getLeftLeaf(false);
                if (!leaf) throw new Error("Sidebar unavailable");
                await leaf.setViewState({ type: VIEW_TYPE, active: true });
            }
            if (!disposed) await workspace.revealLeaf(leaf);
            else if (leaf.view?.getViewType() === VIEW_TYPE) leaf.detach();
        })();
        opening = work;
        void work.catch(() => {
            if (!disposed) new Notice("Could not open incoming files. Try again.");
        }).finally(() => { if (opening === work) opening = null; });
    };
    plugin.addCommand({ id: "incoming-files", name: "Browse incoming files", callback: open });
    plugin.addRibbonIcon("cloud-download", "Browse incoming files", open);
    plugin.register(() => {
        if (disposed) return;
        disposed = true;
        for (const view of views) view.clear();
        views.clear();
    });

    return {
        open,
        ready(source: IncomingFiles) {
            if (disposed) return;
            // Refresh in place. Never reveal or focus the sidebar on a new pull.
            for (const view of views) view.render(source);
        },
    };
}
