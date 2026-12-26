# C4 Level 3 — Plugin components

[Context](c4-1-context.md) · [Containers](c4-2-containers.md) · [Server](c4-3-server.md) · [WASM](c4-3-wasm.md)

The ObsetyNC 2.0.2 plugin runs inside Obsidian. Each open vault has a separate engine and local recovery state. The diagram groups closely related TypeScript components and shows their main call paths.

```mermaid
flowchart TB
    accTitle: Components of the Obsidian plugin
    accDescr: The engine schedules push and pull work within resource limits. File operations, local checkpoints, embedded WASM and the sync API support those operations.
    obs["Obsidian"]
    subgraph plugin["ObsetyNC plugin"]
        ui["Commands and views"]
        engine["Sync engine"]
        pace["Resource governor"]
        changes["Push and pull"]
        io["Vault I/O"]
        wasm["Hashing and trees<br/>Embedded WASM"]
        state[("Journal and base")]
        api["Sync API"]
        ui -->|Requests work| engine
        engine -->|Checks limits| pace
        engine -->|Schedules| changes
        changes -->|Verifies files| io
        changes -->|Builds snapshots| wasm
        changes -->|Checkpoints| state
        changes -->|Exchanges objects| api
    end
    obs -->|Commands and events| ui
    api -->|HTTP and WebSockets| server["Sync server"]
```

## Components

| Component | Source | Responsibility |
|---|---|---|
| ObsetyncPlugin and UI | [main.ts](../plugin/src/main.ts), [settings.ts](../plugin/src/settings.ts), [sync-activity.ts](../plugin/src/sync-activity.ts), [conflict-ui.ts](../plugin/src/conflict-ui.ts) | Initialize services, enforce enrollment and first-sync approval, register commands, surface activity, conflicts and repair actions. |
| Device setup | [enrollment.ts](../plugin/src/enrollment.ts), [qr-image.ts](../plugin/src/qr-image.ts) | Validate pasted text or decode a local QR image, preview the destination and key, then wait for Connect. Manual entry remains available. First sync requires a separate vault check and approval. |
| Admin activity | [sync-progress.ts](../plugin/src/sync-progress.ts), [live-activity.ts](../plugin/src/live-activity.ts), [api.ts](../plugin/src/api.ts) | Project the same readiness decision as Activity and Settings into bounded counters and labels. Share one optional report slot with recent path samples on authenticated viewer demand. Mobile reporting pauses in the background. |
| ObsetyncSyncEngine | [sync.ts](../plugin/src/sync.ts), [startup-activation.ts](../plugin/src/startup-activation.ts) | Own the operation lifecycle and serialize root mutations. Capture local events, guard writes during pull, restore dirty intent, and coordinate pull, push, reconciliation and metadata audit. |
| Pull and incoming files | [pull.ts](../plugin/src/pull.ts), [incoming-session.ts](../plugin/src/incoming-session.ts), [incoming-catalog.ts](../plugin/src/incoming-catalog.ts) | Read a bounded historical diff, verify objects and installed files, checkpoint entries, preserve conflicting local revisions, and serve a selected incoming file during an eligible first pull. |
| Push and root publication | [push.ts](../plugin/src/push.ts), [root-reviewed-queue.ts](../plugin/src/root-reviewed-queue.ts), [root-sync-runtime.ts](../plugin/src/root-sync-runtime.ts) | Materialize queued dirty hints, validate local bytes, prepare ordered content objects and submit a bounded candidate root. Reconcile outcomes and settle the exact published journal cut. |
| Durable local state | [journal.ts](../plugin/src/journal.ts), [sync-base.ts](../plugin/src/sync-base.ts), [root-intent.ts](../plugin/src/root-intent.ts), [root-recovery.ts](../plugin/src/root-recovery.ts), [transfer-plan.ts](../plugin/src/transfer-plan.ts), [object-confirmation-store.ts](../plugin/src/object-confirmation-store.ts) | Own independent recovery records for edits, verified base, root publication and reusable transfer preparation. |
| Resource and lifecycle control | [resource-governor.ts](../plugin/src/resource-governor.ts), [transient-memory.ts](../plugin/src/transient-memory.ts), [ios-pull-pacer.ts](../plugin/src/ios-pull-pacer.ts) | Bound admitted work, adapt concurrency, pause heavy mobile work on suspension, and tune eligible iOS first-pull batches. |
| Platform I/O and hash workers | [platform.ts](../plugin/src/platform.ts), [desktop-hash-workers.ts](../plugin/src/desktop-hash-workers.ts), [browser-hash-workers.ts](../plugin/src/browser-hash-workers.ts) | Use Obsidian adapters for mutations and host-specific verified source reads. Schedule supported worker paths while retaining bounded fallback paths. |
| Secure API and channels | [api.ts](../plugin/src/api.ts), [secure.ts](../plugin/src/secure.ts), [transport-sequence.ts](../plugin/src/transport-sequence.ts), [ws.ts](../plugin/src/ws.ts), [ws-data.ts](../plugin/src/ws-data.ts) | Authenticate requests, negotiate independent capabilities, deliver realtime notifications and presence, and transfer content with bounded RPCs and HTTP fallback. |
| Status and diagnostics | [sync-health.ts](../plugin/src/sync-health.ts), [sync-status.ts](../plugin/src/sync-status.ts), [operation-checkpoint.ts](../plugin/src/operation-checkpoint.ts), [debug-modal.ts](../plugin/src/debug-modal.ts) | Derive status from current obligations and verified agreement, collect aggregate progress and retain a diagnostic checkpoint after an interruption. |

## Startup and lifecycle

1. The entry point loads settings and local persistence, prepares WASM and starts authenticated tree-format negotiation. On engine replacement it hands off event capture and drains the old owners before reloading shared persistence.
2. `prepareLocal()` attaches vault listeners and replays unsynced journal hints, followed by prepared transfers, object confirmations and root-runtime state. Replay coalesces metadata by path without reading file contents. Local capture remains active while negotiation finishes.
3. `activatePreparedSync()` selects the negotiated tree format and starts the current engine only after local preparation. Before ordinary work, the engine recovers pending root outcomes and repairs the verified base/tree relationship.
4. The engine pulls remote changes with local-edit guards, publishes the recovered queue when eligible, and runs its metadata audit. The audit detects stat drift in either time direction and offline deletions. Periodic checks and optional realtime notifications then drive normal operation.

**Sync now** runs a guarded pull, content reconciliation and pending push. An unresolved first-sync, root-recovery or bulk-change review can hold publishing. A busy engine reports that work is already running. A separate **Full Rescan** examines file contents when a metadata-only audit is insufficient. On mobile the engine pauses heavy work when the app is hidden and combines pending checks on return. Desktop can continue while hidden. Unload retires the engine and drains its owned callbacks and operations.

## Durable synchronization and recovery

The observed server head, verified `treeBaseRoot`, volatile WASM tree and dirty local overlay are distinct. A newly observed head alone never authorizes a push parent or confirms agreement.

- **Pull.** Authenticated paged diffs freeze `(fromRoot, toRoot)` and use the bounded [OBQ1/OBD1 codec](../plugin/src/diff-page-codec.ts). Mobile admits at most 512 KiB per plaintext page and desktop at most 2 MiB, further limited by the negotiated cap. Validation covers roots, ordering, paths, record limits and continuation. Local hashes can avoid a download. Remote bytes are verified before installation, and installed bytes are checked before base publication. Exclusive creation, guarded replacements and visible conflict copies protect local edits. Entry WAL checkpoints precede or accompany durable page continuation. Deferred paths hold the cursor before the affected page. Historical root bytes and tree parity are checked before adopting the final merge base. A complete checkpoint can reconstruct the volatile tree after interruption. Legacy whole-diff transport exists for negotiated compatibility paths.
- **Push.** Each queued path carries a journal generation. The engine rechecks the file before sending it. Ordered byte/count-bounded packs submit small objects, file chunks and manifests, with chunk records ahead of the manifest. An acknowledgement for an object confirms only that the server has it. Prepared manifests and positive presence confirmations can survive a restart within their verified scope and server incarnation. They cannot acknowledge edits or authorize a root by themselves.
- **Root transaction.** The root runtime persists a pending intent before an outcome-aware publication. Server acceptance and its receipt share a publication boundary. Recovery rechecks the exact operation identity and outcome after an ambiguous response, publishes the verified base and settles only the journal cut covered by that accepted result. Later edits remain pending. An unreadable recovery record blocks publication and preserves the queue. Legacy downgrade is guarded. See [root outcomes](root-outcome-adr.md), [prepared transfers](prepared-transfer-adr.md) and [object confirmations](object-confirmation-adr.md).
- **Journal and checkpoint.** Segmented stores durably append events, acknowledgements and verified base mutations. Exact per-path acknowledgement watermarks preserve edits made while an older push is in flight. Pull-generated host callbacks are checked against registered write expectations and actual content before their journal records can be retired. Operation checkpoints help diagnose interruptions. They cannot acknowledge edits. An orphaned marker identifies the last recorded phase, but cannot distinguish a renderer kill from other interruption causes.

Keep the vault and plugin directory together when investigating recovery. Back up the server and each local vault before an upgrade, and follow the [recovery guide](after-audit/recovery.md) for a held or ambiguous operation.

## First download and incoming files

On an eligible mobile first pull, **Browse incoming files** displays a paged, searchable list of the frozen remote snapshot. It creates no placeholders. A tap can reorder pending work at a safe batch boundary. The pull owner alone installs and verifies the selected file, checkpoints its entry and waits for the Obsidian index before the session opens it. The selected file does not advance the ordinary diff cursor or bypass local-edit protection. A later selection cancels the previous request while the ordinary queue continues. The separate [recent-note preview](../plugin/src/first-note-preview.ts) is read-only and requires a complete eligible metadata scan.

On iOS, a healthy ordinary batch of 64 tiny additions (up to 8 KiB each) can enable a subsequent batch of 128. Byte limits and the 64-callback echo-queue boundary remain in force. `IosPullPacer` compares cost per successfully checkpointed file, including preparation, fetch, writes, echo drain, verification and durable checkpoint. It can temporarily test smaller batches or fewer simultaneous writes and restore the usual limits. The client discards interrupted, incomplete or duplicate samples and resets its measurements when the resource limits change. It is local to this first pull and does not alter root, journal or page semantics. The latest measured decision appears under **iOS first pull** in Debug info.

After the iOS write callbacks drain, the client can test two independent reads inside one 256 KiB verification reservation. This only applies to new tiny files during the initial pull. It compares batches with matching counts, size class and tuning generation. The trial must cut verification time by over 8% and total time through checkpoint by over 3%. An edit, new foreground request, failed read or loss of permission stops new pairs. All outstanding reads still settle before checkpoint. The global read limit stays unchanged.

## Transport, resource limits and status

- The plugin negotiates bulk HTTP, paged diffs and WebSocket data transfer. [Fragmented frames](ws-data-v2-adr.md) require both `ws-data-v1` and `ws-data-v2`. The [wire-v3 channel](transport.md) combines pinned-static and rotating-server X25519 DH with ML-KEM-768, HKDF-SHA256 and per-message AES-GCM. First contact discovers the public key, then establishes a hybrid channel before the sealed enrollment claim. Discovery alone does not authenticate the pin. Existing devices reconnect using their saved pin. HTTP sequences are reserved durably before use, and encrypted responses bind to their requests. Both sides must be updated together. Use certificate-verified HTTPS for remote enrollment.
- The sync engine owns the [realtime socket](../plugin/src/ws.ts) for root notifications, presence and demand for device reports. When connected, it normally checks for missed changes every four configured intervals. The API owns a separate, lazy [data socket](../plugin/src/ws-data.ts). Concurrent object checks, uploads, downloads and cancellation share it through request IDs, request and byte credits and send-buffer limits. A reconnect uses a new ticket for that purpose. HTTP fallback and object checks keep wire `0x03`. Root publication has its own recovery path.
- On `master` after 2.0.2, desktop visibility changes preserve healthy sessions. Mobile suspension defers notification retries until the next foreground cycle. The 30-second heartbeat also checks for a missing handshake or 90 seconds without an authenticated frame. Repeated failures back off up to 60 seconds. A pong resets the notification delay and a validated RPC response resets the data delay. See [connection checks](operations.md#development).
- `AdaptiveResourceGovernor` uses foreground progress, lag, retries, pressure, backlog and byte-ledger coverage to test one additional slot at a time. It checks transient and shared memory separately and protects the interactive reserve. After three healthy windows, a probe needs two comparable windows with at least 3% more work per second in aggregate. A drop over 5% in either window triggers an early rollback. During pull, only the admitted small-file apply stage can raise a global limit. The [measurements](sync-performance-2026-12-26.md#adaptive-recovery) distinguish buffer reservations from process memory, which includes the host and JavaScript.
- Desktop verified reads and workers can stream source files by absolute path, reject drift and avoid unnecessary renderer copies. The mobile adapter can qualify bounded resource-range reads when available and uses capped whole-file reads otherwise. Chunked transfers, staging quotas and recoverable file replacement remain separate safety mechanisms.
- **In sync** is a verified engine result after startup, current head/base/tree agreement, and completion of outstanding local checks, queued changes, repair and other holds. Connection, transfer progress, a completed batch and a saved historical status are weaker signals. The activity panel and status bar distinguish pending or unverified work from confirmed agreement. Debug info starts with a shareable summary. Local details and a connection check require separate actions.
- [Sync progress](../plugin/src/sync-progress.ts) uses the [health overview](../plugin/src/sync-health.ts) and [status presenter](../plugin/src/sync-status.ts) in first sync, Settings and Activity. Visible panels refresh once per second. New work and mobile edits immediately invalidate permission to close. The UI can withhold confirmation while waiting for a save, but cannot settle the journal or publish a root.
- Time estimates cover one operation or saved-file check. A fresh pull uses the frozen snapshot count. An incremental pull waits for the full change count. Estimates require two consistent foreground samples, or four for projections over two minutes. Longer projections smooth bursts over roughly 20 active seconds. A stall or suspension clears the estimate. **Show sync details** reads worker counters and concurrency limits on demand. Opening a panel does not trigger a pull, a vault scan or a speed test.

Version 2.0.2 requires wire 0x03 on the plugin and server. See the [2.0.2 release notes](releases/2.0.2.md), [mobile implementation and measurements](after-audit/mobile-2.0.0.md), [server components](c4-3-server.md) and [WASM components](c4-3-wasm.md).
