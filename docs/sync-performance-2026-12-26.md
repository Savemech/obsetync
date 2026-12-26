# Sync performance on 26 December 2026

The largest measured delay was the desktop content check. With 12,000 notes
and 16 offline edits, the median time from engine start to verified sync fell
from **28.52 s to 8.80 s**. Peak client RSS rose by 3.0% at the median.
Initial download, upload and restart have different bottlenecks.

## Results

Each cell lists three runs in seconds. Speedup divides the baseline median
by the new median. Both sides use the same test scripts, SIMD WASM, server
and resource profiles. The baseline uses plugin sources at `95b8044`.

| Workload | Before | After | Median before → after | Speedup |
| --- | --- | --- | --- | --- |
| Desktop resume through verified sync | 33.668, 28.524, 24.670 | 8.869, 8.799, 7.560 | 28.524 → 8.799 s | 3.24× |
| Desktop prepared push through saved-file verification | 3.160, 3.081, 2.995 | 1.487, 1.656, 1.694 | 3.081 → 1.656 s | 1.86× |
| First pull with synthetic iOS adapter delay | 18.301, 18.308, 17.675 | 15.141, 15.519, 15.244 | 18.301 → 15.244 s | 1.20× |

**Desktop resume.** Each fresh Node process seeds a private vault with
12,000 distinct 4 KiB notes, then changes and journals 16 before starting
the production engine. The timer includes journal replay, remote pull,
publication, metadata scan and full saved-file verification. The local
check after start took 27.989 → 8.387 s at the median. Seeding, loading
the initial stores and the independent final audit are outside the timer.
The server snapshot matched every base hash. A second process read all
sources and persisted state, found an empty journal and no pending root
intent, and rebuilt the same WASM root.

Client process high-water RSS through verification, including seeding,
was 167.28, 161.63, 169.23 MiB before and 169.43, 173.50, 172.33 MiB after
(`process.resourceUsage().maxRSS`). The ratio of medians was 1.03×.
The largest observed peaks were 169.23 and 173.50 MiB.

**Desktop push.** The quiet case uses 512 changed 4 KiB notes. For each
run add `durationMs` and `publicationCheckMs`. Verification may begin
during maintenance joins. The drain alone took 1.754 → 1.656 s at the
median. Both clients used two bulk content checks, two bulk puts and
16 bridge requests per run. Both peaked at 13,171,772 transient bytes.

**Mobile first pull.** Two synthetic devices use a real server. The
receiver creates 512 tiny notes with long paths, newest first, with 3 ms
added to each selected adapter and vault operation. The balanced iOS
profile permits two reads. The test checks the bytes twice across reopen,
the root, journal and released reservations. The managed peak stayed at
15,729,057 bytes. Median Node RSS sampled every 16 ms during pull went
from 129.73 to 121.23 MiB. This sample can miss brief peaks. The mobile
recovery and conservative profiles still allow one read.

## Changes and remaining limits

1. **Scan and verification.** The existing metadata scan and complete hash
   checks remain. Desktop maintenance yields a scheduler turn between
   slices instead of sleeping 8 ms. Up to four files of at most 64 KiB
   can be read together under the configured read limit. Larger files and
   mobile background checks stay serial. An interruption retains unfinished
   rows. Results are applied in order with fresh path and generation checks.
   Offline differences still require a durable journal entry and review.
2. **Hash and send.** The desktop stream sizes its buffer from the expected
   size and still reads through EOF. The worker caps its buffer to the
   opened file size. Browser fallback reuses the digest it just computed.
   Bulk checks deduplicate object IDs per kind within the batch. Every
   path keeps its own generation check. Shared publication checks run once
   per synchronous pass and repeat at the next asynchronous boundary.
3. **Receive and write.** After the write fence, independent new notes of
   at most 8 KiB can share a 256 KiB verification reservation. At most
   three reads overlap, subject to the live read and apply limits. The
   client joins outstanding reads and settles event claims before proceeding
   to checkpoint. An edited or unreadable file cannot count as verified.
4. **Next measurement.** The mobile event drain still took a median 7.71 s
   while download took 0.048 s. Measure adapter serialization, editor
   latency, memory pressure and energy on devices before changing callback
   concurrency. On large cold pulls the server recomputes and sorts the
   full diff per page (`api.rs`) and opens a segment per object
   (`pack_store.rs`). Profile page materialization and segment opens
   separately before changing cache lifetimes or storage handling.

## Reproduction and safeguards

Use the [native harness prerequisites](responsive-native-root-benchmark.md#running-it).
Run from the plugin directory with the release server binary in `SERVER`.
For a comparison, use the same diagnostics with the baseline plugin sources.
Collect `firstMs` from three independent mobile invocations per revision.

```sh
rtk proxy node scripts/bench-native-root.mjs --binary "$SERVER" --case resume --files 12000 --runs 3
rtk proxy node scripts/bench-native-root.mjs --binary "$SERVER" --case quiet --files 512 --runs 3
rtk proxy node scripts/bench-mobile-first-pull.mjs --binary "$SERVER" --count 512 --paths long --priority newest --profile balanced --delay adapter
```

The stand used Linux x64 under WSL2, Node 22.23.2, a Ryzen 9 5950X,
local disk fixtures, a Rust 2.0.2 server on isolated loopback and
authenticated HTTP v3. Desktop tests used renderer SIMD hashing without
a worker pool. The Node host replaces Obsidian. Three runs on a shared
machine give indicative results only. Physical iOS, Windows Obsidian,
large attachments, battery use and power loss remain unmeasured.

Independent crash tests killed a client after object acknowledgement
before root submission and after server acceptance before local receipt.
Both recovered in fresh clients. The native WebSocket test covered
fragmented transfers, cancellation, session loss and 128 control checks
on one stable socket. The wire protocol, server durability policy, access
settings and device profiles are unchanged.
