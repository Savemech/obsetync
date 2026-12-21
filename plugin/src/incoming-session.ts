import type { FileDelta, ObsetyncApi } from "./api";
import { IncomingCatalog, isIncomingPath, type IncomingCursor, type IncomingPage } from "./incoming-catalog";
import { canOpenIncoming, type IncomingFiles } from "./incoming-list";

export interface IncomingHost {
    approvedRoot?: string;
    current(): boolean;
    indexed(path: string): boolean;
    open(path: string, signal: AbortSignal): Promise<void>;
    ready(source: IncomingFiles): void;
}

interface Selection {
    delta: FileDelta;
    current(): boolean;
    finish(saved: boolean): void;
}

/** One foreground reader for a verified first pull. Only the pull owner can write. */
export class IncomingSession implements IncomingFiles {
    private readonly controller = new AbortController();
    readonly signal = this.controller.signal;
    readonly progress = new EventTarget();
    private active?: AbortController;
    private work = Promise.resolve();
    private selection?: Selection;
    private indexing?: { path: string; done(): void };
    private catalog?: IncomingCatalog;
    private root?: string;

    constructor(private readonly api: Pick<ObsetyncApi, "withBoundedDiffPage" | "previewHeadMatches">,
        private readonly vaultId: string, private readonly host: IncomingHost,
        private readonly excluded: (path: string) => boolean, private readonly verified: (path: string) => boolean) {}

    begin(root: string, count: number): void {
        if (this.catalog || !count || this.signal.aborted || !this.host.current() ||
            (this.host.approvedRoot && root !== this.host.approvedRoot)) return;
        this.catalog = new IncomingCatalog(this.api, this.vaultId, root, count, this.excluded);
        this.root = root;
        try { this.host.ready(this); }
        catch { this.close(); }
    }

    available(): boolean { return !!this.catalog && !this.signal.aborted && this.host.current(); }
    pending(): boolean { return !!this.selection?.current(); }

    local(path: string): boolean {
        return this.available() && isIncomingPath(path) && !this.excluded(path) &&
            this.verified(path) && this.host.indexed(path);
    }

    page(query: string, cursor: IncomingCursor | null, signal: AbortSignal): Promise<IncomingPage> {
        return this.run(signal, (catalog, current) => catalog.page(query, cursor, current));
    }

    open(path: string, signal: AbortSignal): Promise<void> {
        return this.run(signal, async (catalog, current) => {
            if (!this.local(path)) {
                const delta = await catalog.resolve(path, current);
                if (!delta || current.aborted || !this.available() ||
                    !await this.api.previewHeadMatches(this.vaultId, this.root!, current))
                    throw new Error("Incoming file changed");
                if (!this.local(path)) {
                    const valid = () => !current.aborted && this.available() && !this.excluded(path);
                    if (!valid()) throw new Error("Inactive selection");
                    const saved = await new Promise<boolean>(resolve => {
                        const cancel = () => finish(false);
                        const finish = (ok: boolean) => {
                            current.removeEventListener("abort", cancel);
                            if (this.selection?.finish === finish) this.selection = undefined;
                            resolve(ok);
                        };
                        current.addEventListener("abort", cancel, { once: true });
                        this.selection = { delta, current: valid, finish };
                    });
                    if (!saved) throw new Error("Incoming file was not saved");
                }
            }
            // The adapter can finish a staged copy before Obsidian indexes the new file.
            if (!current.aborted && this.available() && this.verified(path) && !this.host.indexed(path)) {
                await new Promise<void>(resolve => {
                    const done = () => {
                        clearTimeout(timer);
                        current.removeEventListener("abort", done);
                        this.indexing = undefined;
                        resolve();
                    };
                    const timer = setTimeout(done, 3000);
                    this.indexing = { path, done };
                    current.addEventListener("abort", done, { once: true });
                });
            }
            if (current.aborted || !this.local(path)) throw new Error("Incoming file unavailable");
            if (canOpenIncoming(path)) await this.host.open(path, current);
        });
    }

    created(path: string): void {
        if (this.indexing?.path === path) this.indexing.done();
    }

    take(root: string): Selection | undefined {
        if (root !== this.root || !this.available()) return;
        const request = this.selection;
        this.selection = undefined;
        return request;
    }

    close = (): void => {
        this.controller.abort();
        this.active?.abort();
    };

    drain(): Promise<void> { return this.work; }

    /** An aborted native read can still own its response. Join before replacing it. */
    private async run<T>(caller: AbortSignal, read: (catalog: IncomingCatalog, signal: AbortSignal) => Promise<T>): Promise<T> {
        if (caller.aborted || !this.available()) throw new Error("Incoming files inactive");
        this.active?.abort();
        const request = this.active = new AbortController();
        const cancel = () => request.abort();
        caller.addEventListener("abort", cancel, { once: true });
        const result = this.work.then(async () => {
            if (request.signal.aborted || !this.available()) throw new Error("Request cancelled");
            const response = await read(this.catalog!, request.signal);
            if (request.signal.aborted || !this.available()) throw new Error("Request cancelled");
            return response;
        });
        this.work = result.then(() => {}, () => {});
        try { return await result; }
        finally {
            caller.removeEventListener("abort", cancel);
            if (this.active === request) this.active = undefined;
        }
    }
}
