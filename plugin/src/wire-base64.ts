export function toBase64(bytes: Uint8Array): string {
    let binary = "";
    for (const byte of bytes) binary += String.fromCharCode(byte);
    return btoa(binary);
}

/** Decode one canonical, fixed-size public wire field before allocating. */
export function fromBase64(input: unknown, length: number): Uint8Array {
    if (typeof input !== "string" || input.length !== Math.ceil(length / 3) * 4 ||
        !/^[A-Za-z0-9+/]+={0,2}$/.test(input)) throw new Error("invalid base64 key field");
    const binary = atob(input);
    if (binary.length !== length || btoa(binary) !== input) throw new Error("invalid base64 key field");
    const bytes = new Uint8Array(length);
    for (let i = 0; i < length; i++) bytes[i] = binary.charCodeAt(i);
    return bytes;
}
