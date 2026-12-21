import assert from "node:assert/strict";
import { readQrImage } from "./qr-image";

/** Only the header is needed to exercise preflight with a mocked browser decoder. */
function png(width: number, height: number, type = "image/png"): File {
    const bytes = new Uint8Array(24);
    const header = new DataView(bytes.buffer);
    header.setUint32(0, 0x89504e47);
    header.setUint32(4, 0x0d0a1a0a);
    header.setUint32(8, 13);
    header.setUint32(12, 0x49484452);
    header.setUint32(16, width);
    header.setUint32(20, height);
    return new File([bytes], "synthetic.png", { type });
}

async function run(): Promise<void> {
    const savedBitmap = Object.getOwnPropertyDescriptor(globalThis, "createImageBitmap");
    const savedDocument = Object.getOwnPropertyDescriptor(globalThis, "document");
    let decoded = 0, closed = 0;
    const bitmap = { width: 4032, height: 3024, close: () => { closed++; } };
    const canvas = {
        width: 0, height: 0,
        getContext: () => ({
            fillRect() {}, drawImage() {},
            getImageData: (_x: number, _y: number, width: number, height: number) => {
                assert.ok(width * height <= 1024 * 1024);
                return { width, height, data: new Uint8ClampedArray(width * height * 4).fill(255) };
            },
        }),
    };
    Object.defineProperty(globalThis, "createImageBitmap", { configurable: true, value: async () => {
        decoded++;
        return bitmap;
    } });
    Object.defineProperty(globalThis, "document", { configurable: true, value: { createElement: () => canvas } });
    const signal = () => new AbortController().signal;
    try {
        await assert.rejects(readQrImage(new File(["<svg/>"], "qr.svg", { type: "image/svg+xml" }), signal()), /PNG, JPEG or WebP/);
        await assert.rejects(readQrImage(png(100, 100, "image/jpeg"), signal()), /valid PNG/);
        await assert.rejects(readQrImage(png(8192, 8192), signal()), /too large/);
        assert.equal(decoded, 0, "unsafe input reached the browser decoder");
        await assert.rejects(readQrImage(png(4032, 3024, ""), signal()), /No QR code found/);
        assert.equal(decoded, 1);
        assert.equal(closed, 1);
        assert.deepEqual([canvas.width, canvas.height], [0, 0]);

        const cancel = new AbortController();
        Object.defineProperty(globalThis, "createImageBitmap", { configurable: true, value: async () => {
            cancel.abort();
            return bitmap;
        } });
        await assert.rejects(readQrImage(png(4032, 3024), cancel.signal), { name: "AbortError" });
        assert.equal(closed, 2, "cancelled native decode retained its bitmap");
    } finally {
        if (savedBitmap) Object.defineProperty(globalThis, "createImageBitmap", savedBitmap);
        else Reflect.deleteProperty(globalThis, "createImageBitmap");
        if (savedDocument) Object.defineProperty(globalThis, "document", savedDocument);
        else Reflect.deleteProperty(globalThis, "document");
    }
    console.log("qr-image.test: raster preflight, canvas bound and abort cleanup passed");
}

void run();
