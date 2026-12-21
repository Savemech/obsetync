// Keep the full disk trial and the published rebuild oracle on the same path distribution.
export function longNotePath(i) {
    const folder = String(Math.floor(i / 100)).padStart(4, "0"), group = Math.floor(i / 10) % 10;
    const name = "long-directory-name-".repeat(4) + "note-" + String(i).padStart(6, "0") + "-" + "x".repeat(18);
    return `folder-${folder}/group-${group}/${name}.md`;
}

export const shortNotePath = i => `notes/group-${String(Math.floor(i / 100)).padStart(4, "0")}/note-${String(i).padStart(6, "0")}.md`;
export const noteBytes = i => new TextEncoder().encode(`Synthetic file ${i}\n` + "abc123xyz\n".repeat(12));

// Populate a synthetic V1 server snapshot before measuring the receiving client.
export async function publishNotes(wasm, api, { vaultId, deviceId }, count, path = longNotePath, data = noteBytes) {
    const source = new wasm.WasmTree(vaultId, deviceId);
    try {
        const entries = [], records = [];
        for (let i = 0; i < count; i++) {
            const bytes = data(i), hash = wasm.wasm_hash(bytes);
            entries.push({ path: path(i), hash, mtime_ms: 1700000000000 + (path === longNotePath ? i : 0), size: bytes.length });
            records.push({ kind: 0, hash, data: bytes });
            if (records.length === 128) await api.putObjects(records.splice(0));
        }
        source.rebuild_from_entries_in_version(1, JSON.stringify(entries));
        if (records.length) await api.putObjects(records);
        let chunks = [], chunkBytes = 0;
        for (const hash of wasm.wasm_tree_committed_chunk_hashes(source)) {
            const bytes = wasm.wasm_tree_get_chunk(source, hash);
            if (chunks.length && (chunks.length === 128 || chunkBytes + bytes.byteLength > 1024 * 1024)) {
                await api.putObjects(chunks);
                chunks = [];
                chunkBytes = 0;
            }
            chunks.push({ kind: 2, hash, data: bytes });
            chunkBytes += bytes.byteLength;
        }
        if (chunks.length) await api.putObjects(chunks);
        const head = source.root_hash_hex();
        await api.putRoot(vaultId, source.root_bytes(), "");
        return head;
    } finally {
        source.free();
    }
}
