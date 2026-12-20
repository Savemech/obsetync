/** Only these scalar fields can appear in the shareable summary. */
export interface DebugSummaryInput {
    version?: string;
    platform?: "desktop" | "mobile";
    engineState?: "idle" | "pulling" | "pushing" | "scanning" | "error";
    enrolled?: boolean;
    autoSync?: boolean;
    pendingChanges?: number;
    deferredChanges?: number;
    treeFileCount?: number;
    baseFileCount?: number;
    treeVersion?: 1 | 2;
    hasError?: boolean;
    requiresReview?: boolean;
    pushBlocked?: boolean;
    rootsMatch?: boolean;
}

/** Read own data properties only: never invoke caller getters or stringify an
 * object that might contain paths, identities, errors or credentials. */
function value(input: unknown, key: keyof DebugSummaryInput): unknown {
    if (input === null || typeof input !== "object") return undefined;
    try { return Object.getOwnPropertyDescriptor(input, key)?.value; } catch { return undefined; }
}
function bool(input: unknown): string {
    return input === true ? "yes" : input === false ? "no" : "unavailable";
}
function count(input: unknown): string {
    return typeof input === "number" && Number.isSafeInteger(input) && input >= 0 && input <= 1_000_000_000
        ? String(input) : "unavailable";
}
function choice(input: unknown, values: readonly string[]): string {
    return typeof input === "string" && values.includes(input) ? input : "unavailable";
}

export function formatDebugSummary(input: DebugSummaryInput): string {
    const version = value(input, "version");
    const safeVersion = typeof version === "string" && /^\d{1,4}\.\d{1,4}\.\d{1,4}$/.test(version)
        ? version : "unavailable";
    const treeVersion = value(input, "treeVersion");
    return [
        "ObsetyNC support summary",
        `Plugin version: ${safeVersion}`,
        `Platform: ${choice(value(input, "platform"), ["desktop", "mobile"])}`,
        `Sync state: ${choice(value(input, "engineState"), ["idle", "pulling", "pushing", "scanning", "error"])}`,
        `Enrolled: ${bool(value(input, "enrolled"))}`,
        `Auto-sync: ${bool(value(input, "autoSync"))}`,
        `Pending changes: ${count(value(input, "pendingChanges"))}`,
        `Deferred changes: ${count(value(input, "deferredChanges"))}`,
        `Tree files: ${count(value(input, "treeFileCount"))}`,
        `Tracked files: ${count(value(input, "baseFileCount"))}`,
        `Tree format: ${treeVersion === 1 || treeVersion === 2 ? `v${treeVersion}` : "unavailable"}`,
        `Error recorded: ${bool(value(input, "hasError"))}`,
        `Review required: ${bool(value(input, "requiresReview"))}`,
        `Publishing blocked: ${bool(value(input, "pushBlocked"))}`,
        `Tree matches observed server: ${bool(value(input, "rootsMatch"))}`,
    ].join("\n");
}
