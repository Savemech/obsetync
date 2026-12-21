import type { IncomingCursor, IncomingPage } from "./incoming-catalog";

/** The catalog and opener own all snapshot, conflict and storage checks. */
export interface IncomingFiles {
    readonly signal: AbortSignal;
    readonly progress: EventTarget;
    page(query: string, cursor: IncomingCursor | null, signal: AbortSignal): Promise<IncomingPage>;
    local(path: string): boolean;
    open(path: string, signal: AbortSignal): Promise<void>;
}

// Built-in formats listed in https://obsidian.md/help/file-formats.
const OPENABLE_EXTENSIONS = new Set([
    "md", "base", "canvas", "avif", "bmp", "gif", "jpeg", "jpg", "png", "svg", "webp",
    "flac", "m4a", "mp3", "ogg", "wav", "webm", "3gp", "mkv", "mov", "mp4", "ogv", "pdf",
]);

export function canOpenIncoming(path: string): boolean {
    const name = path.slice(path.lastIndexOf("/") + 1);
    const dot = name.lastIndexOf(".");
    return dot > 0 && OPENABLE_EXTENSIONS.has(name.slice(dot + 1).toLowerCase());
}

const MAX_PAGE_ROWS = 40;
const MAX_PREVIOUS_PAGES = 32;

type PageRequest = {
    query: string;
    cursor: IncomingCursor | null;
    previous: Array<IncomingCursor | null>;
    number: number;
};

/** Render only the current page; the returned function releases this view. */
export function renderIncomingList(el: HTMLElement, source: IncomingFiles): () => void {
    const root = document.createElement("section");
    root.className = "obsetync-incoming";
    const title = document.createElement("h2");
    title.className = "obsetync-incoming-title";
    title.textContent = "Incoming files";
    const form = document.createElement("form");
    form.className = "obsetync-incoming-search";
    form.setAttribute("role", "search");
    const input = document.createElement("input");
    input.type = "search";
    input.placeholder = "File or folder";
    input.setAttribute("aria-label", "Search incoming files and folders");
    const search = document.createElement("button");
    search.type = "submit";
    search.textContent = "Search";
    form.append(input, search);

    const status = document.createElement("p");
    status.className = "obsetync-incoming-status";
    status.setAttribute("role", "status");
    status.setAttribute("aria-live", "polite");
    const list = document.createElement("ul");
    list.className = "obsetync-incoming-list";
    list.setAttribute("aria-label", "Incoming files");
    const retry = document.createElement("button");
    retry.className = "obsetync-incoming-retry";
    retry.type = "button";
    retry.textContent = "Retry";
    retry.hidden = true;
    const navigation = document.createElement("nav");
    navigation.className = "obsetync-incoming-navigation";
    navigation.setAttribute("aria-label", "Incoming file pages");
    const previous = document.createElement("button");
    previous.type = "button";
    previous.textContent = "Previous";
    const pageLabel = document.createElement("span");
    pageLabel.className = "obsetync-incoming-page";
    const next = document.createElement("button");
    next.type = "button";
    next.textContent = "Next";
    navigation.append(previous, pageLabel, next);
    root.append(title, form, status, list, retry, navigation);
    el.append(root);

    let disposed = false;
    let unavailable = false;
    let pageGeneration = 0;
    let pageController: AbortController | null = null;
    let openController: AbortController | null = null;
    let openingButton: HTMLButtonElement | null = null;
    let page: PageRequest = { query: "", cursor: null, previous: [], number: 1 };
    let nextCursor: IncomingCursor | null = null;
    let failedPage: PageRequest | null = null;
    let rows: Array<{ path: string; label: HTMLElement }> = [];

    const isActive = () => !disposed && !unavailable && !source.signal.aborted;
    const cancelOpen = () => {
        openController?.abort();
        openController = null;
        if (openingButton) openingButton.disabled = false;
        openingButton = null;
    };
    const refreshAvailability = () => {
        if (!isActive()) return;
        for (const row of rows) {
            try {
                const available = source.local(row.path);
                const state = available ? "available" : "pending";
                if (row.label.dataset.state === state) continue;
                row.label.textContent = available ? "Available" : "Pending";
                row.label.dataset.state = state;
            } catch {
                row.label.textContent = "Status unavailable";
                row.label.dataset.state = "unknown";
            }
        }
    };
    const setNavigation = (enabled: boolean) => {
        previous.disabled = !enabled || page.previous.length === 0;
        next.disabled = !enabled || nextCursor === null;
        pageLabel.textContent = `Page ${page.number}`;
    };
    const showOpen = async (path: string, button: HTMLButtonElement) => {
        if (!isActive()) return;
        cancelOpen();
        const controller = new AbortController();
        openController = controller;
        openingButton = button;
        button.disabled = true;
        const openable = canOpenIncoming(path);
        status.textContent = openable ? "Opening file…" : "Downloading file…";
        try {
            await source.open(path, controller.signal);
            if (isActive() && openController === controller && !controller.signal.aborted) {
                refreshAvailability();
                status.textContent = openable ? "File opened." : "File saved to vault.";
            }
        } catch {
            if (isActive() && openController === controller && !controller.signal.aborted) {
                refreshAvailability();
                status.textContent = openable ? "Could not open this file. Try again." : "Could not download this file. Try again.";
            }
        } finally {
            if (openController === controller) {
                openController = null;
                openingButton = null;
                button.disabled = false;
            }
        }
    };
    const loadPage = async (request: PageRequest) => {
        if (!isActive()) return;
        cancelOpen();
        pageController?.abort();
        const controller = new AbortController();
        pageController = controller;
        const generation = ++pageGeneration;
        failedPage = null;
        nextCursor = null;
        rows = [];
        list.replaceChildren();
        list.setAttribute("aria-busy", "true");
        retry.hidden = true;
        setNavigation(false);
        status.textContent = "Loading files…";
        try {
            const result = await source.page(request.query, request.cursor, controller.signal);
            if (!isActive() || generation !== pageGeneration || controller.signal.aborted) return;
            if (!result || !Array.isArray(result.rows) || result.rows.length > MAX_PAGE_ROWS ||
                result.rows.some(row => !row || typeof row.path !== "string" || !row.path ||
                    !Number.isSafeInteger(row.size) || row.size < 0) || result.next === undefined) {
                throw new Error("Invalid incoming page");
            }
            page = request;
            nextCursor = result.next;
            for (const item of result.rows) {
                const li = document.createElement("li");
                const button = document.createElement("button");
                button.className = "obsetync-incoming-row";
                button.type = "button";
                const description = document.createElement("span");
                description.className = "obsetync-incoming-description";
                const name = document.createElement("span");
                name.className = "obsetync-incoming-name";
                name.textContent = item.path.slice(item.path.lastIndexOf("/") + 1);
                name.dir = "auto";
                const path = document.createElement("span");
                path.className = "obsetync-incoming-path";
                path.textContent = item.path;
                path.dir = "auto";
                const availability = document.createElement("span");
                availability.className = "obsetync-incoming-availability";
                description.append(name, path);
                button.append(description, availability);
                button.addEventListener("click", () => { void showOpen(item.path, button); });
                li.append(button);
                list.append(li);
                rows.push({ path: item.path, label: availability });
            }
            refreshAvailability();
            status.textContent = result.rows.length
                ? `${result.rows.length} ${result.rows.length === 1 ? "file" : "files"} on this page.`
                : nextCursor ? "No files on this page. More may be available." : "No files found.";
            if (page.number > 1 && !page.previous.length) {
                status.textContent += " Earlier pages unavailable. Search to start over.";
            }
            setNavigation(true);
        } catch {
            if (!isActive() || generation !== pageGeneration || controller.signal.aborted) return;
            failedPage = request;
            retry.hidden = false;
            status.textContent = "Could not load files. Try again.";
            setNavigation(false);
        } finally {
            if (generation === pageGeneration) {
                list.removeAttribute("aria-busy");
                if (pageController === controller) pageController = null;
            }
        }
    };

    form.addEventListener("submit", event => {
        event.preventDefault();
        void loadPage({ query: input.value, cursor: null, previous: [], number: 1 });
    });
    previous.addEventListener("click", () => {
        if (!isActive() || previous.disabled) return;
        const history = page.previous.slice();
        const cursor = history.pop();
        if (cursor === undefined) return;
        void loadPage({ query: page.query, cursor, previous: history, number: page.number - 1 });
    });
    next.addEventListener("click", () => {
        if (!isActive() || next.disabled || nextCursor === null) return;
        const history = [...page.previous, page.cursor].slice(-MAX_PREVIOUS_PAGES);
        void loadPage({ query: page.query, cursor: nextCursor, previous: history, number: page.number + 1 });
    });
    retry.addEventListener("click", () => { if (failedPage) void loadPage(failedPage); });
    root.addEventListener("focusin", refreshAvailability);
    const onVisibility = () => { if (!document.hidden) refreshAvailability(); };
    document.addEventListener("visibilitychange", onVisibility);
    source.progress.addEventListener("progress", onVisibility);
    const onSourceAbort = () => {
        if (disposed || unavailable) return;
        unavailable = true;
        pageGeneration++;
        pageController?.abort();
        cancelOpen();
        rows = [];
        list.replaceChildren();
        list.removeAttribute("aria-busy");
        retry.hidden = true;
        input.disabled = true;
        search.disabled = true;
        setNavigation(false);
        status.textContent = "Incoming files are unavailable.";
    };
    source.signal.addEventListener("abort", onSourceAbort, { once: true });
    if (source.signal.aborted) onSourceAbort();
    else void loadPage(page);

    return () => {
        if (disposed) return;
        disposed = true;
        pageGeneration++;
        pageController?.abort();
        cancelOpen();
        rows = [];
        source.signal.removeEventListener("abort", onSourceAbort);
        document.removeEventListener("visibilitychange", onVisibility);
        source.progress.removeEventListener("progress", onVisibility);
        root.remove();
    };
}
