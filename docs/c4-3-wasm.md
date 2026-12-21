# C4 Level 3 — sync-core WASM components

[Context](c4-1-context.md) · [Containers](c4-2-containers.md) · [Plugin](c4-3-plugin.md) · [Server](c4-3-server.md)

The plugin embeds the Rust `sync-core` crate as WASM for content hashing, chunking and local Merkle tree transactions. The server links the same crate natively for snapshot validation, diff, merge and format projection. Each target has its own execution and storage boundary.

```mermaid
flowchart TB
    accTitle: Plugin WASM and native Rust
    accDescr: WASM exports provide hashing, chunking and local tree operations. The native server computes diffs and merges against stored objects.
    Plugin["ObsetyNC plugin"]
    subgraph WASM["WASM instance"]
        direction TB
        Bindings["wasm-bindgen exports"]
        Content["BLAKE3 / FastCDC<br/>Hash and chunk streams"]
        Tree["WasmTree · v1 / v2<br/>Transactions and codecs"]
        Memory["MemoryChunkStore<br/>In-memory index chunks"]
        Bindings --> Content
        Bindings --> Tree
        Tree --> Memory
    end
    Server["Native Rust server<br/>Diff, merge and validation"]
    Storage["StorageWriter · pack store<br/>Index and content objects"]

    Plugin -->|Local calls| WASM
    Plugin -->|Sealed sync API| Server
    Server --> Storage
```

## Components

| Component and source | Responsibility |
|---|---|
| [WASM bindings](../crates/sync-core/src/wasm.rs) | Expose `WasmTree`, hashing, streaming chunking, root decoding, chunk access and job APIs through wasm-bindgen. Each tree owns either a v1 or v2 transactional tree. |
| [Hash](../crates/sync-core/src/hash.rs) and [FastCDC](../crates/sync-core/src/fastcdc_chunker.rs) | BLAKE3 provides 32-byte content and node addresses. FastCDC incrementally produces the content-defined chunk manifest and whole-file hash. |
| [Tree v1](../crates/sync-core/src/tree.rs) and [codec](../crates/sync-core/src/chunk.rs) | Group entries by top-level prefix, build leaves of up to 1,000 entries and re-chunk touched prefixes. Deterministic FlatBuffers encode leaves, internal nodes and the root. Iterative traversal bounds work and sorts paths independently of internal child labels. |
| [Tree v2](../crates/sync-core/src/tree_v2.rs) and [versioned roots](../crates/sync-core/src/versioned_root.rs) | Path-ordered content-defined ranges, canonical byte-bounded nodes, localized updates and disjoint `OVL2`, `OVI2`, `OVR2` encodings. `VersionedRoot` validates the layout and version. |
| [Transactional trees v1](../crates/sync-core/src/transactional_tree.rs) and [v2](../crates/sync-core/src/transactional_tree_v2.rs) | Retain committed and candidate roots separately, validate candidate state and track reachable index chunks for commit, abort and retirement. |
| [Memory store](../crates/sync-core/src/store.rs) | Implements the asynchronous `ChunkStore` trait with synchronous in-memory operations. The bindings' single-poll `run_local` executor requires these futures to complete immediately. |
| [Memory observation](../crates/sync-core/src/wasm_memory.rs) | `wasm_memory_snapshot` reports allocator-requested live/peak bytes, allocation counters and WASM linear-memory size per instance. Tree-specific snapshots expose additional resident and transient structures. |

Both tree formats use canonical node addresses and semantic root identities that exclude history metadata such as parent, device and creation timestamp. A v1/v2 transition constructs a complete replacement graph before installing it.

## Build and runtime

[build-wasm.sh](../scripts/build-wasm.sh) builds independent `wasm32-unknown-unknown` packages with wasm-pack and wasm-opt. Scalar uses the `wasm` feature and is validated with SIMD disabled. SIMD adds `wasm-simd`, `blake3/wasm32_simd` and `+simd128`. Both packages expose identical APIs and deterministic hash/chunk/tree semantics.

Both binaries are embedded in `main.js`. The plugin's [WASM loader](../plugin/src/wasm-runtime.ts) validates SIMD at runtime, falls back to scalar on validation or initialization failure, and caches the successful selection for the session. A failure to initialize the compatible module blocks sync.

- A bounded desktop [worker_threads pool](../plugin/src/desktop-hash-workers.ts) gives each SIMD worker an independent WASM instance. Workers open files by absolute path, stream their contents locally and return digest or manifest metadata. Source size, mtime and inode/path identity checks reject concurrent replacement. The renderer handles hashing when the SIMD pool is unavailable.
- A qualified mobile [browser hash worker](../plugin/src/browser-hash-workers.ts) can process bounded transferred buffers using scalar or SIMD. Each admitted worker input is at most 8 MiB, and the worker checks its 16 MiB WASM heap limit. Renderer hashing is the fallback. Mobile file access and full-buffer admission remain plugin responsibilities.
- The [hash tuner](../plugin/src/hash-runtime.ts) and [resource governor](../plugin/src/resource-governor.ts) control feed size and concurrency. The feed can shrink to 64 KiB, with up to 256 KiB on mobile and 1 MiB on desktop. Feed partitioning preserves BLAKE3 and FastCDC output.

## Exported operations and bounded tree work

Every listed operation is exposed through [wasm.rs](../crates/sync-core/src/wasm.rs).

| Operation | WASM interface |
|---|---|
| Hash content | `wasm_hash`, `wasm_hash_batch`, `Hasher.update`, `update_and_hash`, `finalize`. `update_and_hash` advances the ordered file digest and returns a separate chunk hash for verification. |
| Chunk content | `WasmChunker.update` and `finish` return a manifest with file hash, total size and chunk hashes/offsets/sizes. Compatibility helpers include `wasm_should_chunk`, `wasm_chunk_file`, `wasm_get_file_chunk`. |
| Inspect roots | `load_root`, `root_hash_hex`, `root_bytes`, `total_files`, `wasm_root_hash_from_bytes`, `wasm_root_version_from_bytes`, `wasm_root_count_from_bytes`. |
| Candidate state | `begin_candidate_job`, `begin_candidate_update_job`, `begin_candidate_delete_job`, `begin_candidate_chunks_job`, `step_tree_job` and versioned memory-aware variants. Candidate mutation publishes only after successful finish. Commit and abort settle the graph and its output ownership. |
| Rebuild | `begin_replacement_rebuild_job`, `append_replacement_rebuild_job`, `start_replacement_rebuild_job`, `step_replacement_rebuild_job`, versioned memory plan/resume calls and `finish_replacement_rebuild_job`. |
| Export | `begin_candidate_root_export_job`, `begin_committed_root_export_job`, `read_root_export_job`, `begin_tree_chunk_export_job` and `read_tree_chunk_export_job` provide bounded output transfer. Candidate chunk planning supports sorted hash pages. Direct accessors include `wasm_tree_get_chunk`, `wasm_tree_chunk_byte_length` and committed/candidate/new-candidate chunk hash lists. |
| Synchronous tree compatibility | `begin_candidate`, `update_batch`, `delete_batch`, `candidate_update_batch`, `candidate_delete_batch`, `commit_candidate`, `abort_candidate`, `build_from_entries`, `rebuild_from_entries_in_version`. Current large-tree work uses the job interfaces above. |
| Retire | Deferred finish/cancel, `step_tree_retirement`, `step_reachability_retirement`, `finish_reachability_retirement` and `cancel_tree_job` settle obsolete or cancelled work. |

The plugin drives these jobs cooperatively using [candidate jobs](../plugin/src/tree-candidate-job.ts), [candidate mutation jobs](../plugin/src/tree-candidate-mutation-job.ts), [replacement rebuild](../plugin/src/root-tree-repair.ts), [root export](../plugin/src/tree-root-export-job.ts) and [chunk export](../plugin/src/tree-chunk-export-job.ts). It validates job progress and revision/ownership, yields between steps, reserves memory before admitted allocations, and drains retired work. Rebuilds feed the durable semantic sync-base in bounded pages. Cached root bytes supply a semantic identity for startup. Loading them alone leaves the index store empty. Export jobs pin a root or node and read detached, exact-offset pages into admitted consumer buffers. Memory-aware v1/v2 jobs surface sort, graph and output work requirements before the associated allocation. Failed work keeps the prior committed state, and failed retirement keeps its admission charged until drained.

The current client and shared Rust library enforce these limits.

| Limit | Value |
|---|---|
| FastCDC | Chunking threshold 1 MiB. Minimum/target/maximum chunk 256 KiB / 1 MiB / 4 MiB. Streaming window 4 MiB. |
| Tree traversal | Up to 1,000,000 visited nodes and 10,000,000 loaded entries per bounded traversal. |
| Tree v2 codec | Node ≤256 KiB, leaf ≤1,024 entries, internal ≤256 children, stored root ≤16 KiB, path ≤4,096 UTF-8 bytes, depth ≤16. |
| Client replacement rebuild | ≤65,536 entries, paged serialized input ≤32 MiB (legacy single input ≤8 MiB), each feed ≤256 entries and ≤256 KiB. Ordinary tree job steps ≤256 units. |
| Root/chunk export | Read parts ≤64 KiB. Root-build step limits 4,096 units and 16 MiB, with smaller plugin budgets available. Candidate hash pages ≤256 hashes. |
| Memory admission | 192 MiB desktop / 80 MiB mobile managed sync pool, including an 8 MiB interactive reserve. Separate tree output resident admission starts at 32 MiB and follows the profile’s transient budget target (32–64 MiB iOS, 64–192 MiB on the desktop profile ladders). |

The admission ledgers govern requested/managed allocations independently. WASM linear-memory growth, allocator measurements and physical process memory are distinct measurements. The plugin accounts for temporary work with the [sync memory arbiter](../plugin/src/sync-memory-arbiter.ts) and long-lived tree output with [resident admission](../plugin/src/root-tree-resident-admission.ts). See the [rebuild constants](../plugin/src/root-tree-repair.ts), [Rust job limits](../crates/sync-core/src/wasm.rs) and [runtime setup](../plugin/src/main.ts).

## Native server boundary

The server runs the native `sync-core` build through [bridge.rs](../crates/sync-server/src/bridge.rs), using the pack-backed [StorageWriter](../crates/sync-server/src/storage_writer.rs) as its `ChunkStore`. Native calls use bounded storage reads and a local Tokio executor. The [native root validator](../crates/sync-server/src/bridge.rs) rejects declared counts above 5,000,000. The client rebuild limit is much smaller. The [server merge guard](c4-3-server.md#push-and-ambiguous-outcomes) protects two compatible inputs from producing a result above 65,536 entries.

- [Diff](../crates/sync-core/src/diff.rs) and [merge](../crates/sync-core/src/merge.rs) are native server operations. Diff compares path, content hash, mtime and size. Only unique delete/add hash pairs qualify as renames. Three-way merge resolves single-side changes and attempts deterministic line merges for eligible small UTF-8 conflicts.
- [Paged diff codec](../crates/sync-core/src/diff_page.rs) encodes `OBQ1` requests, `OBD1` responses and exact `OBC1` cursors bound to immutable roots. Page limits are 64 KiB–2 MiB, ≤8,192 records and ≤4,096 UTF-8 path bytes. A separate [TypeScript decoder](../plugin/src/diff-page-codec.ts) validates every response at the plugin boundary. The server still computes a complete delta vector before encoding each bounded page. Tree v2 skips equal ranges during comparison.
- Tree v1 remains the default. Tree v2 activation requires authenticated fleet capability and explicit administrator projection of the current semantic snapshot. See [Tree v2 format](tree-v2-prototype.md).
