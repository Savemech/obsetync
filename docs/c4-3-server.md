# C4 Level 3 — Server components

[Context](c4-1-context.md) · [Containers](c4-2-containers.md) · [Plugin](c4-3-plugin.md) · [WASM](c4-3-wasm.md)

The Rust server runs two axum listeners in one process. The diagram follows a root publication. Bulk object requests can go directly from the sync listener to storage. Both interfaces use the same device registry.

```mermaid
flowchart TB
    accTitle: Server components for a root publication
    accDescr: Two listeners share device state. Publication uses the native core to validate and merge versions before saving the head and receipt.
    P["ObsetyNC plugin"]
    A["Operator browser"]
    subgraph S["sync-server"]
        H["Sync listener<br/>HTTP and WebSockets"]
        D["Admin listener<br/>Pages and API"]
        C["Devices and enrollment"]
        R["Root publication<br/>and recovery"]
        B["Native sync-core"]
        I["Object storage"]
        H --> C
        D --> C
        H --> R
        D --> R
        R -->|Validates and merges| B
        B -->|Reads objects| I
    end
    P -->|Sync · 27182| H
    A -->|Admin · 27183| D
    C -->|Persists credentials| DS[("Keys and registrations")]
    R -->|Publishes head and receipt| OS[("Versions and objects")]
    I -->|Writes packs| OS
```

## Components and trust boundaries

| Component | Responsibility and implementation |
|---|---|
| HTTP sync API | Routes protected requests through AEAD middleware, then dispatches semantic methods and validates binary/JSON payloads. Provides public health and server-key discovery, plus the sealed enrollment claim on the same listener. [Routes and envelope](../crates/sync-server/src/api.rs) |
| Realtime and bulk WebSockets | Separate hybrid sessions and queues for notifications, presence, CRDT and bulk objects. Sealed HTTP issues purpose-bound tickets. Revocation covers both sockets. Bulk operations share the HTTP object handlers. [Realtime](../crates/sync-server/src/ws.rs), [bulk lane](../crates/sync-server/src/ws_data.rs), [tickets](../crates/sync-server/src/ws_ticket.rs) |
| Admin API and pages | Authenticated dashboard, enrollment, revocation, guarded approval, root history/diff/export, rollback, tree-format changes, purge review and storage maintenance. [Routes](../crates/sync-server/src/admin.rs), [access policy](../crates/sync-server/src/admin_access.rs) |
| Device setup | Generate a local QR and matching setup text with the enrollment code, destination, device name, expiry and public key. [QR encoder](../crates/sync-server/src/enrollment_qr.rs) |
| Live dashboard | Distinguish client-confirmed sync, local stages and worker counts from HTTP and WebSocket object traffic. Notify subscribed clients on first and last viewer changes. Serve up to eight admin viewers without a vault scan or an event queue. [Device observations](../crates/sync-server/src/live.rs), [event stream](../crates/sync-server/src/admin/live.rs), [dashboard](../crates/sync-server/src/admin/dashboard.js), [single-device monitor](../scripts/watch-device.mjs) |
| Authentication and enrollment | Static and rotating X25519 keys, ML-KEM-768 encapsulation, rotating HTTP ticket keys, replay reservations and in-memory device registry backed by durable files. [ML-KEM](../crates/sync-server/src/kem.rs), [Crypto](../crates/sync-server/src/secure.rs), [rotation](../crates/sync-server/src/eph_rotation.rs), [sequence tracker](../crates/sync-server/src/seq_tracker.rs), [devices](../crates/sync-server/src/devices.rs), [enrollment](../crates/sync-server/src/enrollment.rs) |
| Root publication and recovery | Serializes per-vault mutation, validates publication and retains a bounded durable outcome receipt per device. [API](../crates/sync-server/src/api.rs), [head](../crates/sync-server/src/root_head.rs), [outcomes](../crates/sync-server/src/root_outcome.rs), [deletion guard](../crates/sync-server/src/guard.rs) |
| Native sync-core bridge | Runs versioned root validation, diff, merge and format projection within the storage read pool using a current-thread runtime and `LocalSet`. [Bridge](../crates/sync-server/src/bridge.rs), [algorithm components](c4-3-wasm.md) |
| Bounded object storage | Owns immutable-object writes, verified reads, indexes and durable root files. [Storage layout](../crates/sync-server/src/storage.rs), [writer](../crates/sync-server/src/storage_writer.rs), [packed objects](../crates/sync-server/src/pack_store.rs) |

### Listeners and credentials

- Sync defaults to `0.0.0.0:27182`. Admin defaults to `127.0.0.1:27183`. Both routers are mounted separately in [main.rs](../crates/sync-server/src/main.rs). Basic authentication is the default even on loopback. Non-loopback binding requires explicit permission and an exact browser origin. `OBSETYNC_ADMIN_PASSWORDLESS_CIDR` optionally selects a private socket-peer IPv4 subnet with explicit `OBSETYNC_ADMIN_LAN_IP` and non-loopback HTTP origin. All matching peers receive full admin access; others are denied. Host, Origin and cross-site checks remain in force.
- `GET /health` and `GET /api/v1/server-key` are public and plaintext. Discovery returns the long-term public key without authenticating it. The operator creates a single-use enrollment code in admin; the plugin establishes a hybrid channel, then sends a sealed `POST /api/v1/enrollment/claim`. Use certificate-verified HTTPS for remote enrollment. The code expires after ten minutes. The server checks the approved name and saves the registration before consuming the code. The sealed reply contains the bearer token, device ID and server keys. Existing devices reconnect using their saved pin.
- Protected HTTP uses working-tree wire 0x03 (X25519 static and rotating DH, ML-KEM-768, HKDF-SHA256 and AES-256-GCM). The plugin tunnels semantic verbs through POST for iOS compatibility. Middleware opens the request, checks device revocation and the authenticated replay sequence, dispatches the handler, and normally seals status/body into HTTP 200. Malformed pre-authentication envelopes receive a fixed decoy. If the receive buffer budget is exhausted the server can return a retryable HTTP 503. Credential-free bootstrap at `/api/v1/server-eph` uses the pinned static key and accepts exactly 1,184 raw bytes of ML-KEM public key. The server returns the ciphertext and an opaque 92-byte ticket bound to the client public key and rotating slot. Subsequent requests reuse that ticket and the hybrid channel.
- The server rotates its ephemeral and HTTP ticket keys every 24 hours and retains one previous slot. The replay window covers 1,024 sequence numbers. The server persists reservations in blocks of 4,096 before accepting requests. The device registry is reconstructed before listeners open, batches `last_seen` flushes and durably revokes credentials before cancelling active sessions.

Published 2.0.1 uses wire 0x02. The wire-0x03 implementation described here is unreleased and undeployed; both server and plugin require the update, with no wire-0x02 fallback. See [transport.md](transport.md) for wire layouts, key schedules and security limits.

## Data paths

### Pull and object transfer

The plugin reads current or historical `/api/v1/root/{vault_id}[/{hash}]`, then requests `/api/v1/diff-page/{vault_id}`. The first `OBQ1` request fixes a target root. Continuations select the same immutable snapshots and exact ordered cursor. Native `sync-core` computes a versioned diff and the server encodes bounded `OBD1` pages. A concurrent root change alters the next pull. The server still materializes and sorts the complete delta per page. Tree v2 skips equal subtrees but has no direct range-to-page encoder. Legacy JSON `/api/v1/diff/{vault_id}` remains available.

Object routes under `/api/v1/chunk`, `/api/v1/content`, `/api/v1/content/manifest` and `/api/v1/content/chunk` handle index nodes, whole content, manifests and FastCDC segments. `bulk/check`, `bulk/put` and `bulk/get` use strict bounded binary codecs. The server validates object addresses and manifest dependencies before publishing roots.

### Push and ambiguous outcomes

Root publication acquires the per-vault lock in [AppState](../crates/sync-server/src/state.rs), validates tree structure, path safety, counts and referenced objects, then fast-forwards or merges against the submitted parent. The stale-tree guard can hold destructive changes for operator review. Accepted immutable root history is written before the atomic current head update. Root notifications are emitted only after publication.

Legacy `/api/v1/root/{vault_id}` PUT remains supported. `root-commit`, `root-outcome` and `root-cancel` add a durable one-receipt-per-device stream scoped to the vault. The current head and receipt are published together, permitting outcome lookup after a lost response. Process startup changes the server incarnation, including after a backup restore. Unaccepted old submissions cannot silently run in the new incarnation. Cancellation records a terminal outcome under the same vault lock. Tree v2 activation and downgrade are explicit admin operations with capability and validation checks. Ordinary pushes preserve the tree format. When both input trees fit the client’s 65,536-entry rebuild limit, the [merge guard](../crates/sync-server/src/api.rs) rejects a combined tree that would exceed it.

### WebSocket lanes

The sealed `/api/v1/ws-ticket` endpoint mints short-lived, single-use credentials using a fresh X25519/ML-KEM-768 exchange for each authorized `purpose` (`realtime` or `data`). `/api/v1/ws` accepts a wire-v3 auth frame with a ticket in its first text message and uses directional AEAD thereafter. There is no ticket in the URL or plaintext notification fallback. Presence and live CRDT retain their application payloads. Legacy CRDT logs and snapshots use sealed HTTP. Realtime notification loss is repaired by normal polling.

`/api/v1/ws-data` uses a separate ticket and directional AEAD domain. The inner data protocol v1 (`OBW1`) multiplexes CHECK/PUT/GET by request ID. [Negotiated v2](ws-data-v2-adr.md) (`OBW2`) fragments logical RPCs into independently sealed frames. Credit limits, bounded running work and cancellation restrict admission. The client rechecks unfinished work by content address after disconnect, with wire-0x03 bulk HTTP as the fallback.

## Storage, recovery and limits

The [shared state](../crates/sync-server/src/state.rs) owns a two-slot control-I/O pool (enrollment, tickets, replay reservations, admin control), separate from the four-slot storage read pool. The immutable-object writer has a 64 MiB reservation with bounded owner queues, and acknowledges CRC32C-framed group writes after `fdatasync`. Readers verify framing and object hashes. Pack indexes are published after durable writes, and startup recovers them before serving. Legacy loose objects are verified and remain readable during migration.

Root history and device records use same-directory temporary files, file sync, atomic promotion and directory sync. The mutable per-vault `current` head is separate from semantic root identity and can include durable outcome receipts. Untrusted identifiers are mapped within their storage namespaces. The static server key, device records, enrollment, replay reservations, packed and loose objects, root history and current heads all belong to the backup.

| Boundary | Representative limits |
|---|---|
| Transport | 64 MiB HTTP wire body/response cap. 256 MiB process-wide transport-buffer admission shared by HTTP and bulk WS. Exhaustion causes backpressure. |
| Bulk | 8 MiB HTTP request, 256 objects, individual bulk object below 1 MiB. WS logical payload up to 4 MiB, four requests/32 MiB credits, 64 KiB v2 fragment payload and at most two running requests. |
| Diff page | 2 MiB, 8192 records, 4096-byte paths. |
| Root outcomes | 512 KiB submitted root for `root-commit`, 64 KiB receipt, 128 device streams per vault, 2 MiB head. |

The caps describe specific protocol buffers, queues and records. They do not measure total process memory or the maximum supported client vault. See [API capabilities](../crates/sync-server/src/api.rs), [transport admission](../crates/sync-server/src/transport_memory.rs), [root-head bounds](../crates/sync-server/src/root_head.rs) and [diff page codec](../crates/sync-core/src/diff_page.rs).

For backups, stop the server and copy the complete data directory. `sync-server inspect-backup --data-dir …` inspects an isolated stopped copy without modifying its contents. It reports failure when inspection is incomplete or exceeds the [inventory and root limits](../README.md#inspect-an-isolated-backup). `clear-vault-data` is an offline destructive command that requires a separately verified backup and confirmation, and preserves server identity and enrolled devices. Operator rollback/export, historical copies and purges are separate admin actions. The maintenance scan is read-only and has no automatic cleanup. [Backup inspection](../crates/sync-server/src/backup_check.rs), [CLI](../crates/sync-server/src/main.rs), [Recovery guide](after-audit/recovery.md).
