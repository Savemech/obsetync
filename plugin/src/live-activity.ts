import { isValidVaultId } from "./enrollment";
import type { BulkRuntime } from "./bulk-codec";

/** Optional, process-local admin samples. No reporting work is awaited by sync. */
export const MAX_ACTIVITY_BYTES = 16 * 1024;
const DEMAND_MS = 10_000;
const encoder = new TextEncoder();

export type LiveOperation = "pull" | "push";
type Probe = (body: Uint8Array, current: () => boolean) => Promise<boolean | null>;

export function liveClientVersion(semver: string): string | undefined {
    return /^(?:0|[1-9]\d{0,8})\.(?:0|[1-9]\d{0,8})\.(?:0|[1-9]\d{0,8})$/.test(semver) ? semver : undefined;
}

function safePath(path: string): boolean {
    return path.length > 0 && path.length <= 2048 && !/[\x00-\x1f\x7f-\x9f\\\ud800-\udfff]/u.test(path) &&
        path[1] !== ":" && path.split("/").every(part => !!part && part !== "." && part !== "..") &&
        encoder.encode(path).length <= 2048;
}

export class LiveActivityRun {
    completed = 0;
    bytes = 0;
    paths: string[] = [];
    total: number | null;
    ended = false;
    dirty = false;

    constructor(readonly owner: LiveActivityReporter, readonly vault: string, readonly operation: LiveOperation, total: number | null) {
        this.total = total;
    }

    setTotal(total: number): void {
        if (Number.isSafeInteger(total) && total >= this.completed) this.total = total;
    }

    advance(bytes: number, path?: string): void {
        if (this.ended || !Number.isSafeInteger(bytes) || bytes < 0) return;
        this.completed = Math.min(Number.MAX_SAFE_INTEGER, this.completed + 1);
        this.bytes = Math.min(Number.MAX_SAFE_INTEGER, this.bytes + bytes);
        if (path) this.remember(path);
        this.dirty = true;
        this.owner.kick();
    }

    /** A path is retained only while viewer demand is authenticated. */
    remember(path: string, fetching = false): void {
        if (this.ended || !this.owner.wantsPaths(this) || !path || path.length > 2048) return;
        const index = this.paths.indexOf(path);
        if (index >= 0) this.paths.splice(index, 1);
        this.paths.push(path);
        if (this.paths.length > 5) this.paths.shift();
        this.dirty = true;
        if (fetching) this.owner.kick();
    }

    finish(): void {
        if (this.ended) return;
        this.ended = true;
        this.owner.finish(this);
    }

    cancel(): void {
        this.ended = true;
        this.owner.cancel(this);
    }

    encode(): Uint8Array | null {
        // Validate at most five paths per report, not every file in a large pull.
        const paths = this.paths.filter(safePath);
        for (;;) {
            const body = encoder.encode(JSON.stringify({ vault_id: this.vault, operation: this.operation,
                paths, completed: this.completed, total: this.total === null ? null : Math.max(this.total, this.completed), bytes: this.bytes }));
            if (body.length <= MAX_ACTIVITY_BYTES) return body;
            if (!paths.length) return null;
            paths.shift();
        }
    }
}

/** A plaintext hint permits only a sealed empty probe. A sealed yes grants
 * recent viewer demand; the next authenticated refusal or expiry clears it. */
export class LiveActivityReporter {
    private run?: LiveActivityRun;
    private pending?: LiveActivityRun;
    private grantedUntil = 0;
    private demandRevision = 0;
    private hintUntil = 0;
    private nextAt = 0;
    private inflight = false;
    private sending?: LiveActivityRun;
    private closed = false;
    private timer?: ReturnType<typeof setTimeout>;

    constructor(private readonly send: Probe, private readonly now = () => performance.now(),
        private readonly runtime: BulkRuntime = "desktop") {}

    begin(vault: string, operation: LiveOperation, total: number | null = null): LiveActivityRun | undefined {
        if (this.closed || !isValidVaultId(vault)) return undefined;
        if (this.run) this.run.paths.length = 0;
        const run = this.run = new LiveActivityRun(this, vault, operation, total);
        this.kick();
        return run;
    }

    hint(): void {
        if (this.closed) return;
        this.hintUntil = this.now() + DEMAND_MS;
        this.kick();
    }

    demand(requested: boolean): void {
        if (this.closed) return;
        const now = this.now();
        this.demandRevision++;
        this.hintUntil = 0;
        if (!requested || now >= this.grantedUntil) {
            if (this.run) this.run.paths.length = 0;
            this.pending = undefined;
            this.cancelTimer();
        }
        this.grantedUntil = requested ? now + DEMAND_MS : 0;
        this.kick();
    }

    wantsPaths(run: LiveActivityRun): boolean { return this.grantedUntil !== 0 && this.run === run && this.now() < this.grantedUntil; }

    cancel(run: LiveActivityRun): void {
        run.paths.length = 0;
        if (this.pending === run) this.pending = undefined;
        if (this.run === run) this.run = undefined;
        if (!this.pending && !this.run) this.cancelTimer();
    }

    finish(run: LiveActivityRun): void {
        if (this.run !== run) return;
        if (this.wantsPaths(run) && (run.dirty || this.sending === run)) this.pending = run;
        this.run = undefined;
        this.kick();
    }

    close(): void {
        this.closed = true;
        if (this.run) this.cancel(this.run);
        this.pending = undefined;
        this.cancelTimer();
        this.grantedUntil = this.hintUntil = 0;
    }

    private cancelTimer(): void {
        if (this.timer !== undefined) clearTimeout(this.timer);
        this.timer = undefined;
    }

    kick(): void {
        if (this.closed || this.inflight || (!this.grantedUntil && !this.hintUntil)) return;
        const now = this.now(), granted = now < this.grantedUntil;
        if (!granted) {
            if (this.run) this.run.paths.length = 0;
            this.pending = undefined;
        }
        const run = granted ? (this.run?.dirty ? this.run : this.pending) : this.run;
        if (!run) return;
        if ((!granted && now >= this.hintUntil) || (granted && !run.dirty)) {
            if (!granted) this.grantedUntil = this.hintUntil = 0;
            this.cancelTimer();
            if (run.ended) this.run = undefined;
            return;
        }
        if (now < this.nextAt) {
            // Schedule a final/update sample only during authenticated viewer
            // demand. An unauthenticated hint never creates a timer.
            if (granted && this.timer === undefined && this.nextAt < this.grantedUntil) {
                this.timer = setTimeout(() => { this.timer = undefined; this.kick(); }, Math.ceil(this.nextAt - now));
            }
            return;
        }
        this.cancelTimer();
        const body = granted ? run.encode() : new Uint8Array();
        if (!body) { this.cancel(run); return; }
        // Object rates already come from the server. Coalesce mobile path updates.
        this.nextAt = now + (this.runtime === "mobile" ? 2_000 : 1_000);
        this.inflight = true;
        // A newer WS or capability decision supersedes a delayed HTTP probe.
        const revision = this.demandRevision;
        const superseded = () => this.closed || revision !== this.demandRevision ||
            (this.run !== run && this.pending !== run);
        const observedUntil = Math.max(this.hintUntil, this.grantedUntil);
        if (granted) {
            this.sending = run;
            run.dirty = false;
            if (this.pending && this.pending !== run) this.pending = undefined;
        }
        else this.hintUntil = 0;
        let failed = false;
        const unavailable = () => {
            // A busy local budget or transport error has no authenticated
            // meaning. Retain only the prior short-lived probe opportunity,
            // and wait for actual sync work rather than retrying on a timer.
            if (superseded()) return;
            const hintUntil = Math.max(observedUntil, this.hintUntil);
            this.demand(false);
            this.hintUntil = hintUntil;
            failed = true;
        };
        const current = () => !this.closed && (this.run === run || this.pending === run) && (!granted || this.now() < this.grantedUntil);
        void Promise.resolve().then(() => current() ? this.send(body, current) : null).then(requested => {
            if (superseded()) return;
            if (requested === null) unavailable();
            else this.demand(requested);
        }, unavailable).finally(() => {
            this.inflight = false;
            this.sending = undefined;
            if (this.pending === run && !run.dirty) this.pending = undefined;
            if (!failed) this.kick();
        });
    }
}
