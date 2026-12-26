import { hashTuningGeneration } from "./hash-runtime";

export const IOS_NORMAL_FILES = 64;
export const IOS_TINY_FILES = 2 * IOS_NORMAL_FILES;

// Echo latency governs write batching separately. Compare only completed,
// equally sized batches after the echo queue has drained.
export class IosVerificationProbe {
    private baseline?: { files: number; verify: number; total: number };
    private generation = hashTuningGeneration;
    private sizeClass = -1;
    private rejected = false;

    constructor(private readonly allowed: () => boolean) {}

    begin(files: number, bytes: number): void {
        const sizeClass = Math.ceil(bytes / files / 2048);
        if (this.generation !== hashTuningGeneration || sizeClass !== this.sizeClass ||
            files !== this.baseline?.files) this.reset();
        this.generation = hashTuningGeneration;
        this.sizeClass = sizeClass;
    }

    reset(): void { this.baseline = undefined; }

    canPair(files: number): boolean {
        return !this.rejected && this.baseline?.files === files &&
            this.generation === hashTuningGeneration && this.allowed();
    }

    observe(files: number, paired: boolean, verify: number, total: number): void {
        if (this.generation !== hashTuningGeneration) return this.reset();
        if (paired) {
            const serial = this.baseline;
            this.rejected = !serial || !this.canPair(files) || verify <= 0 || total < verify ||
                !(verify < serial.verify * 0.92 && total < serial.total * 0.97);
        } else if (verify >= 16 && verify >= total * 0.2 && total >= verify &&
            Number.isFinite(total) && this.allowed()) {
            this.baseline = { files, verify, total };
        } else this.baseline = undefined;
    }
}

interface BatchTimes {
    prepare: number;
    download: number;
    write: number;
    echo: number;
    verify: number;
    checkpoint: number;
}

// A fresh controller per iOS first pull. It can only narrow an otherwise eligible batch.
// Measure end-to-end cost per committed file, including the echo fence and durable checkpoint.
export class IosPullPacer {
    private generation = hashTuningGeneration;
    private sizeClass = -1;
    private cost = 0;
    private slower = 0;
    private compareWide = 0;
    private compareApply = 0;
    private checkedWrites = false;
    private normalLeft = 0;
    private reducedLeft = 0;
    private summary?: string;

    get allowWide(): boolean { return !this.compareWide && !this.compareApply && !this.normalLeft; }

    begin(files: number, bytes: number): void {
        const sizeClass = Math.ceil(bytes / files / 2048);
        if (this.generation !== hashTuningGeneration || this.sizeClass !== sizeClass) this.reset();
        this.sizeClass = sizeClass;
    }

    applyLimit(limit: number): number {
        return this.compareApply || this.reducedLeft ? Math.max(1, Math.floor(limit / 2)) : limit;
    }

    describe(): string | undefined { return this.summary; }

    reset(): void {
        this.generation = hashTuningGeneration;
        this.sizeClass = -1;
        this.checkedWrites = false;
        this.cost = this.slower = 0;
        this.compareWide = this.compareApply = 0;
        this.normalLeft = this.reducedLeft = 0;
    }

    observe(files: number, limit: number, times: BatchTimes): void {
        const stages = Object.entries(times);
        const elapsed = stages.reduce((sum, [, ms]) => sum + ms, 0);
        if (this.generation !== hashTuningGeneration || this.sizeClass < 0 ||
            (files !== IOS_NORMAL_FILES && files !== IOS_TINY_FILES) || !Number.isFinite(elapsed) ||
            elapsed < 16 || stages.some(([, ms]) => ms < 0)) return this.reset();

        const price = elapsed / files;
        const [phase, ms] = stages.reduce((a, b) => a[1] >= b[1] ? a : b);
        const apply = this.applyLimit(limit);
        const writeShare = limit > 2 ? times.write / elapsed : 0;
        const decision = this.next(files, price, writeShare);
        this.summary = `${files} files · apply ≤${apply} · ${(1000 / price).toFixed(1)} files/s · ` +
            `${phase} ${Math.round(100 * ms / elapsed)}% · ${decision}`;
    }

    private next(files: number, price: number, writeShare: number): string {
        if (this.compareApply) {
            // Require a clear gain at the same width before keeping a lower write limit.
            if (price < this.compareApply * 0.92) this.reducedLeft = 3 * IOS_TINY_FILES;
            this.compareApply = 0;
            this.cost = this.reducedLeft ? price : 0;
            return this.reducedLeft ? "smaller write window retained" : "write window restored";
        }
        if (this.compareWide) {
            const faster = price < this.compareWide * 0.92;
            this.compareWide = 0;
            this.cost = price;
            if (faster) {
                this.normalLeft = 6 * IOS_NORMAL_FILES;
                return "normal batch retained";
            }
            // Smaller requests did not help. Test one lower write limit at the same width.
            if (writeShare >= 0.4) {
                this.compareApply = price;
                return "testing smaller write window";
            }
            return "normal batch gave no gain";
        }
        if (this.normalLeft || this.reducedLeft) {
            // Count useful files, not elapsed time. No timers or probes while idle.
            this.normalLeft = Math.max(0, this.normalLeft - files);
            this.reducedLeft = Math.max(0, this.reducedLeft - files);
            if (!this.normalLeft && !this.reducedLeft) {
                this.cost = price;
                return "retrying full limits";
            }
            return "holding lower limits";
        }
        // A device can be write-bound from the start. Check that plateau once,
        // then probe only on two slow batches or one large step in cost.
        const saturated = !this.checkedWrites && writeShare >= 0.6 && price >= 2;
        if (this.cost && files === IOS_TINY_FILES && (saturated || price > this.cost * 1.12)) {
            if (++this.slower < 2 && price < this.cost * 1.35) return "checking throughput";
            if (writeShare >= 0.4) this.checkedWrites = true;
            this.compareWide = price;
            this.slower = 0;
            return "testing normal batch";
        }
        this.slower = 0;
        this.cost = this.cost ? (this.cost + price) / 2 : price;
        return files === IOS_NORMAL_FILES ? "testing wider batch" : "wide batch retained";
    }
}
