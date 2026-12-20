// Keep the full disk trial and the published rebuild oracle on the same path distribution.
export function longNotePath(i) {
    const folder = String(Math.floor(i / 100)).padStart(4, "0"), group = Math.floor(i / 10) % 10;
    const name = "long-directory-name-".repeat(4) + "note-" + String(i).padStart(6, "0") + "-" + "x".repeat(18);
    return `folder-${folder}/group-${group}/${name}.md`;
}

export const shortNotePath = i => `notes/group-${String(Math.floor(i / 100)).padStart(4, "0")}/note-${String(i).padStart(6, "0")}.md`;
export const noteBytes = i => new TextEncoder().encode(`Synthetic file ${i}\n` + "abc123xyz\n".repeat(12));
