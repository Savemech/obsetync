import type { DataAdapter } from "obsidian";
import { digestConflictCopyPath } from "./conflict-path";
import { isSafeVaultPath } from "./delta-validation";
import { isMissingPathError } from "./file-safety";
import type { PlatformIO } from "./platform";

const DIRECTORY = ".obsidian/plugins/obsetync/pending-removal-v1";
const RECOVERY = `Sync paused. Save a private copy of the vault including ${DIRECTORY}. Check the original and .trash for matching files before resuming.`;

export { RECOVERY as PULL_REMOVAL_RECOVERY };

export function isPendingRemovalPath(path: string): boolean {
    return path.startsWith(DIRECTORY + "/") &&
        /^[0-9a-f]{32}-[A-Za-z0-9_-]{1,32}\.pending$/.test(path.slice(DIRECTORY.length + 1));
}

function validSource(path: string): boolean {
    return isSafeVaultPath(path) && !/:|[. ](?:\/|$)/.test(path) &&
        !/^(?:\.trash|\.obsidian\/plugins\/obsetync|\.obsetync-crash\.log)(?:\/|$)/i.test(path);
}

/** Only this in-memory operation knows which source was authorized. A file in
 * the vault (including a well-formed record) cannot grant write permission. */
export class PullRemovals {
    private active = 0;
    interrupted = false;

    constructor(private readonly io: Pick<PlatformIO, "mkdir" | "stat" | "readFile">) {}

    async recover(adapter: DataAdapter): Promise<void> {
        if (this.active) throw new Error("File removal in progress");
        this.interrupted = true;
        try {
            const present = await adapter.exists(DIRECTORY).catch(error => {
                if (isMissingPathError(error)) return false;
                throw error;
            });
            if (present !== false) {
                // DataAdapter has no paginated listing. List this private directory
                // once, never enumerate the vault/trash or follow a persisted path.
                if ((await adapter.stat(DIRECTORY))?.type !== "folder") throw new Error(RECOVERY);
                const { files, folders } = await adapter.list(DIRECTORY);
                if (!Array.isArray(files) || !Array.isArray(folders) || files.length || folders.length)
                    throw new Error(RECOVERY);
            }
        } catch { throw new Error(RECOVERY); }
        this.interrupted = false;
    }

    async retire(adapter: DataAdapter, path: string, matches: (stagedPath: string) => Promise<boolean>,
        replace?: () => Promise<void>): Promise<boolean> {
        if (this.interrupted) throw new Error(RECOVERY);
        if (!validSource(path) || typeof adapter.rename !== "function" || typeof adapter.copy !== "function" ||
            typeof adapter.trashLocal !== "function") return false;
        const token = Array.from(crypto.getRandomValues(new Uint8Array(16)),
            byte => byte.toString(16).padStart(2, "0")).join("");
        const hint = path.slice(path.lastIndexOf("/") + 1).slice(0, 32).replace(/[^A-Za-z0-9_-]/g, "_");
        const staged = `${DIRECTORY}/${token}-${hint}.pending`;
        const record = `${DIRECTORY}/${token}.json`;
        const expected = new TextEncoder().encode(JSON.stringify({ version: 1, path, token }));
        const verifyRecord = async () => {
            if ((await this.io.stat(record))?.size !== expected.length) throw new Error(RECOVERY);
            const bytes = await this.io.readFile(record);
            if (bytes.length !== expected.length || bytes.some((byte, i) => byte !== expected[i])) throw new Error(RECOVERY);
        };
        let matched = false, failed: { error: unknown } | undefined;
        this.active++;
        try {
            await this.io.mkdir(DIRECTORY);
            if (await adapter.exists(record) || await adapter.exists(staged)) throw new Error(RECOVERY);
            await adapter.writeBinary(record, expected.slice().buffer);
            await verifyRecord();
            if (!await this.io.stat(path) || await adapter.exists(staged)) throw new Error(RECOVERY);
            // One host move to a fresh private name. Never rename onto a user path.
            await adapter.rename(path, staged);
            const moved = await this.io.stat(staged);
            if (!moved) throw new Error(RECOVERY);
            try { matched = await matches(staged) === true; }
            catch { /* unreadable or cancelled: restore and defer */ }
            // Keep the original and its path until the host has installed the
            // replacement. A crash in this gap must never look like a local delete.
            if (matched && replace) {
                try { await replace(); }
                catch (error) { failed = { error }; }
            }
            if (!matched || (failed && !await adapter.exists(path))) {
                let target = path;
                if (await adapter.exists(path)) {
                    target = digestConflictCopyPath(path, token);
                    if (!validSource(target) || await adapter.exists(target)) throw new Error(RECOVERY);
                }
                // SDK copy rejects a destination that appears in the final gap.
                await adapter.copy(staged, target);
                if ((await this.io.stat(target))?.size !== moved.size) throw new Error(RECOVERY);
            }
            await adapter.trashLocal(staged);
            if (await adapter.exists(staged)) throw new Error(RECOVERY);
            await verifyRecord();
            await adapter.remove(record);
        } catch (error) {
            this.interrupted = true;
            throw error;
        } finally { this.active--; }
        if (failed) throw failed.error;
        return matched;
    }
}
