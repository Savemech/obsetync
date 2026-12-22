import type ObsetyncPlugin from "./main";
import { FILE_LIMIT_HOLD, syncOverview } from "./sync-health";
import type { SyncProgressWork } from "./sync-status";

type Runtime = ReturnType<ObsetyncPlugin["syncProgress"]>;
type Overview = ReturnType<typeof syncOverview>;
type FirstStep = ObsetyncPlugin["firstSyncStep"];
type Engine = NonNullable<ReturnType<ObsetyncPlugin["syncEngineOrNull"]>>;
const DETAILS_KEY = "obsetync:show-sync-details";
const countFiles = new Intl.NumberFormat("en").format;

const stages = {
    pull: "Receiving files", push: "Uploading a batch", verify: "Checking saved files",
    scan: "Scanning this device", reconcile: "Reconciling files",
};

function timeLeft(ms: number, kind: SyncProgressWork["kind"]): string {
    const time = ms < 10_000 ? "Under 10 sec" : ms < 60_000 ? `About ${Math.ceil(ms / 5_000) * 5} sec` :
        ms < 3_600_000 ? `About ${Math.round(ms / 60_000)} min` :
        `About ${(ms / 3_600_000).toFixed(1)} h`;
    return time + (kind === "push" ? " left to process this batch" : " left in this step");
}

/** A completed file count can still have an uncommitted root or another batch. */
export function progressMessage(view: Overview, runtime: Runtime, first?: FirstStep, error?: string) {
    const { mobile, paused, interrupted, starting, delay, automatic, stopped } = runtime;
    const stay = mobile ? "Keep Obsidian on screen. Switching apps pauses sync." : "Keep Obsidian open.";
    const message = (title: string, guidance: string, work?: SyncProgressWork, ready = false) => {
        let count = "", estimate = "";
        const publishing = work?.kind === "push" && work.operation?.activePhases.some(
            p => p.name === "root_commit" || p.name === "tree_index_upload");
        if (work) {
            const { total, completed, quietMs, etaMs, kind } = work;
            const done = countFiles(completed);
            const fraction = total === 1 ? (completed ? "1 file" : "0 of 1 file") :
                total ? `${done} of ${countFiles(total)} files` : "";
            if (publishing) {
                count = total ? fraction + " processed in this batch" : "";
                estimate = work.operation?.activePhases.some(p => p.name === "root_commit")
                    ? "Waiting for server confirmation…" : "Uploading the file index…";
            } else if (total && completed < total) {
                count = `${fraction} · ${countFiles(total - completed)} left`;
                estimate = etaMs === null ? "Estimating time…" : timeLeft(etaMs, kind);
            } else if (total === null) {
                count = `${done} processed · total unknown`;
                estimate = "Time unknown until the file count is available.";
            } else {
                count = total ? fraction + " processed" : "";
                estimate = kind === "push" ? "Waiting for publication to finish…" : "Finishing this step…";
            }
            if (quietMs >= 10_000) {
                const stall = `No progress for ${Math.floor(quietMs / 1000)}s · time unknown`;
                estimate = publishing ? `${estimate} ${stall}` : stall;
            }
        }
        return { title, guidance, count, estimate, work, ready, publishing };
    };
    if (error) return message("First sync stopped", error);
    if (interrupted) return message("Paused after an interruption", "Sync is incomplete. Use Sync Now to resume.");
    if (paused) return message("Sync paused", "Reopen Obsidian and keep it on screen to continue.");
    if (first && !runtime.work) {
        const seconds = Math.floor((Date.now() - first.since) / 1000);
        return message(first.phase + (seconds >= 5 ? ` · ${seconds}s` : ""),
            first.starting ? stay + " You can leave Settings." : "Checking both vaults. Your files stay untouched.");
    }
    if (runtime.setup) return message(runtime.setup, "Open ObsetyNC settings to continue.");
    if (delay !== null) return message(`Sync starts in ${delay}s`, stay + " Use Sync Now to start sooner.");
    if (stopped) return message("Sync stopped", "Sync is incomplete. Use Sync Now to restart.");
    if (view.mode === "attention") return message(view.title, view.detail);
    if (runtime.work) return message(stages[runtime.work.kind], first ? stay + " You can leave Settings." : stay, runtime.work);
    if (starting) return message("Starting sync", stay);
    if (view.confirmed) return message(view.title, "Saved changes match the server." +
        (mobile ? " You can close Obsidian." : ""), undefined, true);
    if (view.mode === "saving") return message(view.title, view.detail);
    if (view.mode === "queued" && !automatic) return message(view.title, "Automatic uploads are off. Use Sync Now before closing Obsidian.");
    return message(view.title, [view.detail, stay].filter(Boolean).join(" "));
}

function attentionReason(engine: Engine, view: Overview) {
    if (engine.isReenrollmentRequired()) return "enrollment";
    if (engine.isBulkChangeReviewRequired() || engine.isPushBlocked()) return "review";
    const error = engine.getLastError();
    if (error?.limit && (engine.getState() === "error" || (error.limit === "input" && error.origin === "pull"))) return error.limit;
    if (engine.hasPendingRootWork()) return "recovery";
    if (view.local?.failed) return "local_check";
    const incoming = engine.getIncomingStatus();
    if (incoming.unverified || incoming.unfetched) return "incoming";
    const hold = view.queued && engine.getRootSyncStatus()?.reason;
    if (hold === "candidate memory admission") return "memory";
    if (hold === FILE_LIMIT_HOLD) return "input";
    if (hold) return "root";
    if (incoming.excluded) return "excluded";
    switch (error?.origin) {
        case "pull": case "push": case "reconcile": return error.origin;
        case "full-scan": return "scan";
        case "local-check": return "local_check";
        case "root-recovery": return "recovery";
        default: return null;
    }
}

/** Project the same decision as the phone. Never serialize host errors, file
 * lists, the progress view or the engine itself into an admin report. */
export function syncReport(plugin: ObsetyncPlugin, engine: Engine) {
    const view = syncOverview(engine);
    const runtime = plugin.syncProgress(view.mode === "working" ? view.local : null);
    const { ready, work } = progressMessage(view, runtime, plugin.firstSyncStep);
    const state = ready ? "ready" : runtime.interrupted || runtime.paused ? "paused" :
        work?.kind ?? (engine.getState() === "error" || runtime.stopped ? "error" :
            view.mode === "attention" ? "attention" : runtime.starting ? "starting" :
            view.mode === "working" ? "syncing" : view.mode === "ready" ? "waiting" : view.mode);
    const incoming = engine.getIncomingStatus();
    const missing = incoming.unverified + incoming.unfetched + incoming.held + incoming.excluded;
    const last = engine.getLastSyncTimestamp();
    const recent = work ? undefined : plugin.recentTransfer();
    const op = work?.operation ?? recent;
    const ms = (value?: number | null) => value != null && Number.isFinite(value) && value >= 0 ? Math.round(value) : null;
    const sync = {
        state, reason: state === "attention" || state === "error" ? attentionReason(engine, view) : null,
        recent: recent && { kind: recent.kind, outcome: recent.outcome, files: recent.filesCompleted,
            age_ms: Math.max(0, Date.now() - recent.finishedAt) },
        phase: work?.phaseKey ?? null,
        phase_count: work?.operation?.activePhases.find(p => p.name === work.phaseKey)?.count,
        completed: work?.completed ?? null, total: work?.total ?? null,
        eta_ms: ms(work?.etaMs), quiet_ms: ms(work?.quietMs), elapsed_ms: ms(op?.durationMs),
        file_rate: work?.fileRate ?? null, byte_rate: work?.byteRate ?? null,
        bytes: op?.bytesTransferred ?? null, lag_ms: ms(op?.eventLoopLagP95Ms),
        accepted: op?.kind === "push" ? op.serverConfirmedFiles : null,
        published: op?.kind === "push" ? op.rootCommittedPaths : null,
        download_ms: ms(op?.phases.download), write_ms: ms(op?.phases.write), verify_ms: ms(op?.phases.pull_echo),
        mkdir_ms: ms(op?.phases.mkdir), checkpoint_ms: ms(op?.phases.checkpoint), scheduler_wait_ms: ms(op?.phases.scheduler_wait),
        queued: view.queued ?? null, deferred: engine.getDeferredChangeCount(),
        incoming: incoming.needsCheck && !missing ? null : missing, since_confirm_ms: last ? ms(Date.now() - last) : null,
        ...plugin.syncResources(),
    };
    return { sync, until: ready ? engine.untilNextWork() : undefined };
}

// Activity can open over Settings. Share one clock per visible document.
const clocks = new WeakMap<Document, { timer: number; ticks: Set<() => void> }>();

/** Refresh only an open, visible surface. Never schedule sync work from the UI. */
export function watchProgress(doc: Document, refresh: () => AbortSignal | undefined): () => void {
    const host = doc.defaultView ?? window;
    let ready: AbortSignal | undefined;
    const tick = () => {
        if (doc.hidden) return;
        const next = refresh();
        if (next === ready) return;
        ready?.removeEventListener("abort", tick);
        ready = next;
        ready?.addEventListener("abort", tick, { once: true });
    };
    const stop = () => {
        ready?.removeEventListener("abort", tick);
        ready = undefined;
        const clock = clocks.get(doc);
        if (clock && clock.ticks.delete(tick) && !clock.ticks.size) {
            host.clearInterval(clock.timer);
            clocks.delete(doc);
        }
    };
    const visibility = () => {
        stop();
        if (doc.hidden) return;
        tick();
        const clock = clocks.get(doc);
        if (clock) clock.ticks.add(tick);
        else {
            const ticks = new Set([tick]);
            const timer = host.setInterval(() => { for (const update of ticks) update(); }, 1000);
            clocks.set(doc, { timer, ticks });
        }
    };
    doc.addEventListener("visibilitychange", visibility);
    doc.addEventListener("freeze", stop);
    doc.addEventListener("resume", visibility);
    host.addEventListener?.("pagehide", stop);
    host.addEventListener?.("pageshow", visibility);
    visibility();
    return () => {
        stop();
        doc.removeEventListener("visibilitychange", visibility);
        doc.removeEventListener("freeze", stop);
        doc.removeEventListener("resume", visibility);
        host.removeEventListener?.("pagehide", stop);
        host.removeEventListener?.("pageshow", visibility);
    };
}

export function syncProgressPanel(parent: HTMLElement, plugin: ObsetyncPlugin, first = false) {
    const panel = parent.createDiv({ cls: "obsetync-sync-progress" });
    const live = panel.createDiv({ cls: first ? "obsetync-first-progress" : "obsetync-live" });
    live.setAttribute("role", "status");
    const title = live.createEl(first ? "p" : "h3");
    const guidance = live.createEl("p");
    const count = panel.createEl("p", { cls: "obsetync-count" });
    const bar = panel.createEl("progress", { attr: { "aria-label": "Files processed in this step" } });
    const estimate = panel.createEl("p", { cls: "obsetync-estimate" });
    const queue = panel.createEl("p", { cls: "obsetync-status-label" });
    const history = panel.createEl("p", { cls: "obsetync-status-label" });
    const toggle = panel.createEl("label", { cls: "obsetync-detail-toggle" });
    // The second tap on Start can land on the newly revealed label.
    if (first) toggle.onclick = event => { if (event.detail > 1) event.preventDefault(); };
    const checkbox = toggle.createEl("input", { type: "checkbox" });
    toggle.createEl("span", { text: "Show sync details" });
    const details = panel.createDiv({ cls: "obsetync-progress" });
    if (plugin.showSyncDetails === undefined) {
        try { plugin.showSyncDetails = plugin.app?.loadLocalStorage?.(DETAILS_KEY) === true; }
        catch { plugin.showSyncDetails = false; }
    }
    let work: SyncProgressWork | undefined;
    const set = (el: HTMLElement, value: string) => {
        if (el.textContent !== value) el.setText(value);
        if (el.hidden !== !value) el.hidden = !value;
    };
    const showDetails = () => {
        if (checkbox.checked !== plugin.showSyncDetails) checkbox.checked = !!plugin.showSyncDetails;
        set(details, checkbox.checked ? plugin.syncDetails(work).join("\n") : "");
    };
    checkbox.onchange = () => {
        plugin.showSyncDetails = checkbox.checked;
        showDetails();
        try { plugin.app?.saveLocalStorage?.(DETAILS_KEY, checkbox.checked); } catch { /* Per-view only. */ }
    };
    return (view: Overview, error?: string) => {
        const step = plugin.firstSyncStep;
        const runtime = plugin.syncProgress(view.mode === "working" ? view.local : null);
        const display = progressMessage(view, runtime, step, error);
        work = display.work;
        set(title, display.title);
        title.classList.toggle("obsetync-confirmed", display.ready);
        title.classList.toggle("obsetync-status-error", !!error || view.mode === "attention");
        set(guidance, display.guidance);
        set(count, display.count);
        const total = work?.total;
        const hideBar = display.publishing || !work || !total || total === work.completed;
        if (bar.hidden !== hideBar) bar.hidden = hideBar;
        if (work && total) {
            if (bar.max !== total) bar.max = total;
            if (!bar.hasAttribute("value") || bar.value !== work.completed) bar.value = work.completed;
        } else if (bar.hasAttribute("value")) bar.removeAttribute("value");
        set(estimate, display.estimate);
        set(queue, step && !work ? "" : view.queue);
        set(history, step ? "" : view.history);
        showDetails();
        return display.ready ? plugin.syncEngineOrNull()?.untilNextWork() : undefined;
    };
}
