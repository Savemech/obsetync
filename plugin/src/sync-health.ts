import type { App } from "obsidian";
import type { ObsetyncSyncEngine } from "./sync";
import type { PullResult } from "./pull";
import { PULL_REMOVAL_RECOVERY } from "./pull-removal";
import { fingerprintLegacyCopies } from "./legacy-source";

export const FILE_LIMIT_HOLD = "file limit reached";

export interface IncomingStatus {
    unfetched: number;
    unverified: number;
    held: number;
    excluded: number;
    needsCheck: boolean;
}

export function incomingMessage(status: IncomingStatus | undefined): string | null {
    if (!status) return null;
    const parts: string[] = [];
    if (status.unfetched) parts.push(`${status.unfetched} not received`);
    if (status.unverified) parts.push(`${status.unverified} awaiting file verification`);
    if (status.held) parts.push(`${status.held} held for local changes`);
    if (status.excluded) parts.push(`${status.excluded} excluded`);
    return parts.length ? parts.join(" · ") : null;
}

export function localCheckFailure(check?: { remaining: number; failed: number } | null): string | null {
    if (!check?.failed || check.remaining) return null;
    return `${check.failed} local file${check.failed === 1 ? "" : "s"} unverified`;
}

/** Shared words for settings, activity and the manual sync result. */
export function syncOverview(engine: ObsetyncSyncEngine | null) {
    const incoming = engine?.getIncomingStatus();
    const waiting = incomingMessage(incoming);
    const state = engine?.getState();
    const queued = engine?.getVisibleQueueSize();
    const duringPush = state === "pushing" && queued === undefined ? engine?.getPendingChangeCount() : undefined;
    const oldest = queued ? engine?.getOldestPendingTimestamp() : 0;
    const when = engine?.getLastSyncTimestamp();
    const days = when ? Math.floor((Date.now() - when) / 86_400_000) : 0;
    const time = (stamp: number) => new Date(stamp).toLocaleString(undefined, {
        day: "numeric", month: "short", hour: "2-digit", minute: "2-digit", hourCycle: "h23",
    });
    const history = !when ? "No confirmed match yet" :
        "Last confirmed match · " + (days >= 1 ? `${days} day${days === 1 ? "" : "s"} ago` : time(when));
    const queue = [
        queued !== undefined ? `${queued} queued locally` : duringPush ? `At least ${duringPush} queued locally` :
            state === "pushing" ? "Upload in progress" : "Local queue unknown",
        oldest ? "oldest since " + time(oldest) : "",
        waiting || (!incoming || incoming.needsCheck ? "Incoming changes unverified" : "0 incoming"),
    ].filter(Boolean).join(" · ");
    const local = engine?.getLocalCheck?.();
    const warning = engine?.getSyncWarning();
    const summary = (title: string, detail = "", mode: "attention" | "waiting" | "working" | "queued" | "saving" | "ready" = "attention") =>
        ({ title, detail, history, queue, queued, local, mode, confirmed: mode === "ready" });
    if (!engine) return summary("Waiting for sync to start", "", "waiting");
    if (engine.hasInterruptedRemoval?.()) return summary("Check files after an interrupted move", PULL_REMOVAL_RECOVERY);
    if (engine.isReenrollmentRequired()) return summary("Reconnect this device", "Back up local files. Then review Device and connection to use a new code.");
    const issue = engine.getLastError?.();
    const limit = state === "error" ? issue?.limit : undefined;
    if ((state === "idle" || state === "error") && issue?.limit === "input" && issue.origin === "pull")
        return summary("Incoming changes exceed an index limit",
            "Keep your files and queue. Check for a plugin update that supports this vault size before retrying.");
    if (limit === "merge") return summary("Combined changes exceed the file limit",
        "Your edits are queued. Retry sync to check the latest server version.");
    if (limit) return summary(limit === "input" ? "Local index exceeds a safety limit" : "Sync paused at the memory limit",
        "Keep your notes and queue. Back up the entire vault including .obsidian. " +
        (limit === "input" ? "Check for a plugin update. Repeating the same rebuild cannot fix this limit." :
            "Retry once. If it stops again, open the support summary."));
    // A normal upload already owns a pending root while awaiting the server.
    if (state !== "error" && !engine.isStopped?.() && engine.getRootSyncStatus?.().recovering)
        return summary("Recovering local sync state", "", "working");
    if ((state === "pushing" || state === "pulling") && !engine.isStopped?.())
        return summary("Sync in progress", "", "working");
    if (engine.hasPendingRootWork()) return summary(state === "error" ? "Local recovery stopped" : "Local recovery pending",
        "Keep your files and sync data. Retry sync to finish recovery before uploading changes.");
    if (local?.changed && engine.isBulkChangeReviewRequired()) {
        return summary("Local changes need review",
            `Changes found by content check · ${local.changed}. Choose Review changes before uploading.`);
    }
    if (engine.isBulkChangeReviewRequired() || engine.isPushBlocked()) {
        return summary("Publishing paused", "Review the local changes and exclusions before starting a full rescan.");
    }
    if (state === "error") return summary("Sync stopped", warning || "Check the error in Activity, then retry sync.");
    if (engine.isStopped?.()) return summary("Sync stopped", "Use Sync Now to restart.");
    if (engine.isBusy()) return summary("Sync in progress", "", "working");
    if (engine.getLastRepairSummary()?.incomplete) return summary("Content repair incomplete", "Retry Reconcile with server.");
    const failed = localCheckFailure(local);
    if (failed) return summary(failed, "Check file access and retry with Sync Now.");
    const hold = queued ? engine.getRootSyncStatus?.().reason : null;
    const capacityHold = hold === FILE_LIMIT_HOLD;
    if (warning && !capacityHold) return summary("Sync needs attention", warning);
    if (incoming?.unverified) return summary("File verification pending", "Keep both copies. Retry with Sync Now when the local files are readable.");
    if (incoming?.unfetched) return summary("Some files could not be received", "Check free space, file access and the connection. Retry with Sync Now.");
    if (capacityHold) return summary("Local file limit reached",
        "New files are queued. Existing notes can still sync. Back up the vault before reducing its file count.");
    if (hold === "candidate memory admission") return summary("Upload paused at the memory limit",
        "Your edits are queued. Use Sync Now to retry. If it stops again, open the support summary.");
    if (hold && !hold.startsWith("mobile ")) return summary("Upload paused",
        "Local changes still need confirmation. Check Activity and retry with Sync Now.");
    if (engine.hasUnsavedEdits?.()) return summary("Waiting for Obsidian to save", "Save open notes. If this message stays, use Sync Now to check again.", "saving");
    if (local?.remaining) return summary("Checking saved files", `${local.remaining} left to check against saved content.`, "working");
    if (incoming?.held || queued) return summary("Changes pending", "", "queued");
    if (incoming?.excluded) return summary("Some files excluded", "Review the ignore patterns on this device.");
    if (state === "idle" && queued === 0 && incoming && !incoming.needsCheck && engine.hasConfirmedMatch())
        return summary("In sync", "", "ready");
    return summary("Awaiting verification", "", "waiting");
}

const STORAGE_KEY = "obsetync:sync-health-v1";

/** Advisory, path-free UI history. Never use these hints as sync authority or
 * as a reason to skip a pull. In particular a restart always needs a check. */
export class SyncHealth {
    private incoming: IncomingStatus = { unfetched: 0, unverified: 0, held: 0, excluded: 0, needsCheck: true };
    private confirmedAt = 0;
    private scope = "";
    private previousId: number | null = null;
    private uploadAttempts = 0;
    private downloadAttempts = 0;
    private previousMissing = 0;
    private stalled = false;
    private recovery = false;

    constructor(private readonly app: App) {}

    async restore(stream: Promise<string>, config: boolean, ignores: string[]): Promise<void> {
        if (!this.app.loadLocalStorage) return;
        try {
            this.scope = await fingerprintLegacyCopies([{ role: "sync-health-v1",
                raw: JSON.stringify([await stream, config, ignores]) }]);
            const row = this.app.loadLocalStorage(STORAGE_KEY);
            if (!row || row.scope !== this.scope ||
                ![row.confirmedAt, row.unfetched, row.unverified ?? 0, row.held, row.excluded]
                    .every(value => Number.isSafeInteger(value) && value >= 0)) return;
            if (row.confirmedAt <= Date.now()) this.confirmedAt = row.confirmedAt;
            this.stalled = row.stalled === true;
            this.recovery = row.recovery === true;
            this.incoming = { unfetched: row.unfetched, unverified: row.unverified ?? 0, held: row.held, excluded: row.excluded, needsCheck: true };
        } catch { /* Older hosts and private storage may have no UI history. */ }
    }

    snapshot(): IncomingStatus { return { ...this.incoming }; }
    get lastConfirmedAt(): number { return this.confirmedAt <= Date.now() ? this.confirmedAt : 0; }

    get warning(): string | null {
        if (this.recovery) return "Sync stopped during local recovery. Keep your files and retry recovery.";
        return this.stalled ? "Sync is still incomplete after repeated attempts. Activity shows pending work." : null;
    }

    recoveryFailed(): void {
        this.invalidate();
        this.recovery = true;
        this.save();
    }

    /** Sample completed automatic pulls only. A newer upload cannot hide
     * an older journal generation that still has no acknowledgement. */
    checkProgress(oldestId: number | null): boolean {
        const missing = this.incoming.unfetched + this.incoming.unverified;
        this.uploadAttempts = oldestId === null ? 0 : oldestId === this.previousId ? this.uploadAttempts + 1 : 1;
        this.downloadAttempts = !missing ? 0 : missing < this.previousMissing ? 1 : this.downloadAttempts + 1;
        this.previousId = oldestId;
        this.previousMissing = missing;
        if (this.stalled || this.recovery || Math.max(this.uploadAttempts, this.downloadAttempts) < 3) return false;
        this.stalled = true;
        this.save();
        return true;
    }

    pulled(result: PullResult, verified: boolean): void {
        const { deferredCount, localDeferredCount: held, unverifiedCount: unverified = 0, remoteOmissionCount: excluded } = result;
        const before = this.incoming;
        this.incoming = { unfetched: deferredCount - held - unverified, held, unverified, excluded,
            needsCheck: !verified || deferredCount > 0 || excluded > 0 };
        if (before.unfetched !== this.incoming.unfetched || before.held !== held || before.unverified !== unverified || before.excluded !== excluded) {
            this.save();
        }
    }

    invalidate(): void { this.incoming.needsCheck = true; }

    confirmed(): void {
        if (this.incoming.needsCheck) return;
        this.confirmedAt = Date.now();
        this.recovery = this.stalled = false;
        this.uploadAttempts = this.downloadAttempts = 0;
        this.save();
    }

    private save(): void {
        if (!this.scope) return;
        const { unfetched, unverified, held, excluded } = this.incoming;
        try {
            this.app.saveLocalStorage(STORAGE_KEY, { scope: this.scope, confirmedAt: this.confirmedAt,
                unfetched, unverified, held, excluded, stalled: this.stalled, recovery: this.recovery });
        } catch { /* Diagnostics cannot interrupt publication or journal recovery. */ }
    }
}
