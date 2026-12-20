import type { LegacyDowngradeHostState } from "./legacy-downgrade-host";

interface CacheSnapshot {
    ready: boolean;
    closed: boolean;
    records: number;
    estimatedRetainedBytes: number;
    limits: { records: number; retainedBytes: number };
}

export interface LocalStorageReportInput {
    /** Only supply journal counts after the current epoch was validated. */
    journalEntries?: number;
    oldestPendingAt?: number;
    queuedPaths?: number;
    trackedFiles?: number;
    root?: { loaded: boolean; pending: boolean; recovering: boolean; recoveryRequired: boolean };
    prepared?: CacheSnapshot;
    confirmations?: CacheSnapshot;
    legacyState?: LegacyDowngradeHostState;
}

const unavailable = "unavailable";

// Only inspect the fixed fields in detached snapshots. Never invoke getters
// or format free-form values (including paths, recovery reasons and errors).
function field(source: unknown, key: string): unknown {
    if (!source || typeof source !== "object") return undefined;
    try { return Object.getOwnPropertyDescriptor(source, key)?.value; } catch { return undefined; }
}

function count(value: unknown): value is number {
    return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 && value <= 1_000_000_000;
}

function age(timestamp: unknown, now: number): string {
    if (typeof timestamp !== "number" || !Number.isSafeInteger(timestamp) || timestamp <= 0 ||
        !Number.isSafeInteger(now) || timestamp > now) return unavailable;
    const minutes = Math.floor((now - timestamp) / 60_000);
    if (minutes < 1) return "under 1 min";
    if (minutes < 60) return `${minutes} min`;
    if (minutes < 1440) return `${Math.floor(minutes / 60)} h`;
    return `${Math.floor(minutes / 1440)} d`;
}

function publication(root: unknown): string {
    if (field(root, "recovering") === true) return "recovering";
    if (field(root, "recoveryRequired") === true) return "recovery needed";
    if (field(root, "loaded") !== true) return unavailable;
    const pending = field(root, "pending");
    return pending === true ? "pending" : pending === false ? "none pending" : unavailable;
}

function cache(snapshot: unknown): string {
    if (field(snapshot, "ready") !== true || field(snapshot, "closed") !== false) return unavailable;
    const records = field(snapshot, "records"), bytes = field(snapshot, "estimatedRetainedBytes");
    const limits = field(snapshot, "limits");
    const maxRecords = field(limits, "records"), maxBytes = field(limits, "retainedBytes");
    if (!count(records) || !count(bytes) || !count(maxRecords) || !count(maxBytes) ||
        !maxRecords || !maxBytes || records > maxRecords || bytes > maxBytes) return unavailable;
    return `${records} of ${maxRecords.toLocaleString("en-US")} records · ` +
        `${bytes.toLocaleString("en-US")} of ${maxBytes.toLocaleString("en-US")} B`;
}

/** DataAdapter.list materializes whole directories and stat cannot exclude
 * links. Use loaded counters only, including on mobile and during recovery. */
export function formatLocalStorageReport(input: LocalStorageReportInput, now = Date.now()): string {
    const journal = field(input, "journalEntries");
    const queue = field(input, "queuedPaths"), tracked = field(input, "trackedFiles");
    const waiting = count(journal) && journal > 0
        ? ` · first pending entry age ${age(field(input, "oldestPendingAt"), now)}` : "";
    const legacy = field(input, "legacyState");
    const lines = [
        "Local sync data · partial view",
        "Loaded counters only. Disk use and free space are unknown. No files scanned or changed.",
        "",
        "Sync engine · keep for recovery",
        `Pending journal records · ${count(journal) ? journal : unavailable}${waiting}`,
        `Queued paths · ${count(queue) ? queue : unavailable}`,
        `Files tracked by the sync base · ${count(tracked) ? tracked : unavailable}`,
        `Snapshot publication · ${publication(field(input, "root"))}`,
        "",
        "Plugin caches · estimated metadata in memory",
        `Prepared transfers · ${cache(field(input, "prepared"))}`,
        `Server object hints · ${cache(field(input, "confirmations"))}`,
        "The plugin can rebuild these hints. They cannot confirm a backup.",
        "",
        "Outside these counts",
        "Keep unfinished downloads and compatibility archives for recovery.",
        "Conflict copies can contain unique edits. Preserve them and any unidentified files.",
    ];
    if (legacy === "interrupted" || legacy === "active-awaiting-import" || legacy === "import-authorized") {
        lines.push("A version change needs recovery. Preserve the existing plugin state.");
    }
    return lines.join("\n");
}
