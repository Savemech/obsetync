import jsQR from "jsqr";

const MAX_FILE_BYTES = 12 * 1024 * 1024;
const MAX_SOURCE_PIXELS = 16_000_000;
const MAX_SOURCE_SIDE = 8192;
const HEADER_BYTES = 256 * 1024;
const MAX_CANVAS_PIXELS = 1024 * 1024;
const MAX_CANVAS_SIDE = 1280;

interface ImageSize { width: number; height: number }
interface ImageHeader extends ImageSize { type: "image/jpeg" | "image/png" | "image/webp" }

function jpegSize(bytes: Uint8Array, view: DataView): ImageSize | undefined {
    let offset = 2;
    while (offset + 4 <= bytes.length && bytes[offset] === 0xff) {
        while (bytes[offset] === 0xff) offset++;
        const marker = bytes[offset++];
        if (marker === 0xda || marker === 0xd9 || offset + 2 > bytes.length) return;
        const length = view.getUint16(offset);
        if (length < 2 || offset + length > bytes.length) return;
        if (marker >= 0xc0 && marker <= 0xcf && ![0xc4, 0xc8, 0xcc].includes(marker)) {
            if (length < 7) return;
            return { width: view.getUint16(offset + 5), height: view.getUint16(offset + 3) };
        }
        offset += length;
    }
}

function imageHeader(bytes: Uint8Array): ImageHeader | undefined {
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const tag = (offset: number, value: string) =>
        Array.from(value).every((char, index) => bytes[offset + index] === char.charCodeAt(0));
    if (bytes.length >= 24 && view.getUint32(0) === 0x89504e47 && view.getUint32(4) === 0x0d0a1a0a &&
        view.getUint32(8) === 13 && tag(12, "IHDR")) {
        return { type: "image/png", width: view.getUint32(16), height: view.getUint32(20) };
    }
    if (bytes[0] === 0xff && bytes[1] === 0xd8) {
        const size = jpegSize(bytes, view);
        if (size) return { type: "image/jpeg", ...size };
    }
    if (bytes.length < 30 || !tag(0, "RIFF") || !tag(8, "WEBP")) return;
    if (tag(12, "VP8X") && !(bytes[20] & 2)) {
        return { type: "image/webp", width: 1 + (view.getUint32(24, true) & 0xffffff),
            height: 1 + (bytes[27] | bytes[28] << 8 | bytes[29] << 16) };
    }
    if (tag(12, "VP8L") && bytes[20] === 0x2f) {
        const bits = view.getUint32(21, true);
        return { type: "image/webp", width: 1 + (bits & 0x3fff), height: 1 + ((bits >>> 14) & 0x3fff) };
    }
    if (tag(12, "VP8 ") && bytes[23] === 0x9d && bytes[24] === 0x01 && bytes[25] === 0x2a) {
        return { type: "image/webp", width: view.getUint16(26, true) & 0x3fff, height: view.getUint16(28, true) & 0x3fff };
    }
}

function checkCancelled(signal: AbortSignal): void {
    if (signal.aborted) throw new DOMException("QR reading cancelled.", "AbortError");
}

function validSourceSize(width: number, height: number): boolean {
    return Number.isSafeInteger(width) && Number.isSafeInteger(height) && width > 0 && height > 0 &&
        width <= MAX_SOURCE_SIDE && height <= MAX_SOURCE_SIDE && width * height <= MAX_SOURCE_PIXELS;
}

function drawAndDecode(source: CanvasImageSource, width: number, height: number, canvas: HTMLCanvasElement): string | null {
    const scale = Math.min(1, MAX_CANVAS_SIDE / Math.max(width, height), Math.sqrt(MAX_CANVAS_PIXELS / (width * height)));
    canvas.width = Math.max(1, Math.floor(width * scale));
    canvas.height = Math.max(1, Math.floor(height * scale));
    const context = canvas.getContext("2d", { willReadFrequently: true });
    if (!context) throw new Error("Image reading unavailable.");
    context.fillStyle = "#fff";
    context.fillRect(0, 0, canvas.width, canvas.height);
    context.drawImage(source, 0, 0, canvas.width, canvas.height);
    const pixels = context.getImageData(0, 0, canvas.width, canvas.height);
    return jsQR(pixels.data, pixels.width, pixels.height, { inversionAttempts: "dontInvert" })?.data ?? null;
}

/** Local raster-only decoder. Inspect dimensions before asking the browser to decode. */
export async function readQrImage(file: File, signal: AbortSignal): Promise<string> {
    checkCancelled(signal);
    if (!Number.isSafeInteger(file.size) || file.size <= 0 || file.size > MAX_FILE_BYTES) {
        throw new Error("Image too large or empty. Crop it and try again.");
    }
    const type = file.type.toLowerCase();
    if (type && !["image/jpeg", "image/jpg", "image/png", "image/webp"].includes(type)) {
        throw new Error("Select a PNG, JPEG or WebP image.");
    }
    let bytes: Uint8Array;
    try { bytes = new Uint8Array(await file.slice(0, HEADER_BYTES).arrayBuffer()); }
    catch { checkCancelled(signal); throw new Error("Could not read the image."); }
    checkCancelled(signal);
    const header = imageHeader(bytes);
    if (!header || (type && type !== header.type && !(type === "image/jpg" && header.type === "image/jpeg"))) {
        throw new Error("Select a valid PNG, JPEG or WebP image.");
    }
    if (!validSourceSize(header.width, header.height)) throw new Error("Image too large. Crop it and try again.");

    let bitmap: ImageBitmap | undefined;
    let image: HTMLImageElement | undefined;
    let url: string | undefined;
    let canvas: HTMLCanvasElement | undefined;
    let result: string | null;
    try {
        if (typeof createImageBitmap === "function") {
            try { bitmap = await createImageBitmap(file); }
            catch { checkCancelled(signal); }
        }
        checkCancelled(signal);
        if (!bitmap) {
            // Some WebKit hosts lack ImageBitmap but support the same local raster formats.
            const element = image = new Image();
            url = URL.createObjectURL(file);
            await new Promise<void>((resolve, reject) => {
                const abort = () => finish(new DOMException("QR reading cancelled.", "AbortError"));
                const finish = (error?: Error) => {
                    signal.removeEventListener("abort", abort);
                    element.onload = element.onerror = null;
                    if (error) reject(error); else resolve();
                };
                element.onload = () => finish();
                element.onerror = () => finish(new Error("Could not decode the image."));
                signal.addEventListener("abort", abort, { once: true });
                if (signal.aborted) abort(); else element.src = url!;
            });
        }
        checkCancelled(signal);
        const width = bitmap?.width ?? image!.naturalWidth;
        const height = bitmap?.height ?? image!.naturalHeight;
        if (!validSourceSize(width, height)) throw new Error("Invalid image dimensions.");
        canvas = document.createElement("canvas");
        result = drawAndDecode(bitmap ?? image!, width, height, canvas);
        checkCancelled(signal);
    } catch {
        checkCancelled(signal);
        throw new Error("Could not decode the image.");
    } finally {
        bitmap?.close();
        if (image) { image.onload = image.onerror = null; image.removeAttribute("src"); }
        if (url) URL.revokeObjectURL(url);
        if (canvas) canvas.width = canvas.height = 0;
    }
    if (!result) throw new Error("No QR code found. Crop the image and try again.");
    return result;
}
