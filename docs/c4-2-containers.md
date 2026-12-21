# C4 Level 2 — Containers

[System context](c4-1-context.md) · [Plugin](c4-3-plugin.md) · [Server](c4-3-server.md) · [Shared Rust core](c4-3-wasm.md)

Each device runs one plugin instance per open vault. A single `sync-server` process serves the sync and administration interfaces. The diagram shows runtime and data boundaries. The same layout works with a native server binary or a container image.

```mermaid
flowchart TB
    accTitle: Runtime and data boundaries
    accDescr: The plugin reads and writes local files and records sync state. One server process exposes separate sync and admin ports and keeps both content and credentials.
    subgraph device["Device · Obsidian"]
        plugin["Plugin<br/>TypeScript + WASM"]
        vault[("Local vault<br/>Notes and files")]
        state[("Plugin state<br/>Journal and base")]
        plugin <-->|File operations| vault
        plugin <-->|Record and replay| state
    end
    operator["Operator browser"]
    subgraph host["Server host"]
        direction TB
        server["sync-server<br/>Rust + sync-core"]
        objects[("Vaults and objects<br/>Heads and packs")]
        auth[("Server state<br/>Keys and devices")]
        server <-->|Read and publish| objects
        server <-->|Authenticate| auth
    end
    plugin <-->|Sync · 27182| host
    operator -->|Admin · 27183| host
```

Port numbers are native defaults. The diagram omits the HTTPS reverse proxy. The two stores on each side are logical groups. The server owns **one data directory** and a device keeps its plugin state alongside its local files.

## Network paths

| Caller | Destination | What crosses the boundary |
|---|---|---|
| An operator | New device, via copied setup text or QR image | The browser presents the sync URL, vault, device name, one-use code, expiration and server public key. The user transfers these directly and reviews them before connecting. |
| A new device | Sync listener, `GET /api/v1/server-key`, `POST /api/v1/server-eph`, `POST /api/v1/enrollment/claim` | The plugin uses the supplied key or discovers one before X25519/ML-KEM-768 channel establishment. The device name and one-use code, and the reply containing the bearer, travel inside the sealed claim. Use certificate-verified HTTPS and verify the pin independently. |
| An enrolled plugin | Sync listener, HTTP and WebSocket | A saved server pin authenticates bootstrap. Wire 0x03 protects semantic HTTP requests using hybrid channel material. Realtime and bulk data use separate purpose-bound hybrid tickets and sessions. Polls recover missed notifications and interrupted objects can resume over sealed HTTP. |
| A visible dashboard | Admin listener, `/admin/api/live` | Server-sent events carry versions, device status, object counters and recent client-reported paths. The plugin sends samples through sealed HTTP when the server signals demand. |
| An operator | Admin listener, `/admin` | A browser manages registrations, reviews versions, exports content and requests rollback. Basic authentication applies by default, including loopback. An explicit private-LAN configuration can allow passwordless access for a configured socket-peer IPv4 subnet. Keep this listener private. |

This working tree uses transport wire 0x03, unlike the published 2.0.1 wire 0x02. Both sides need the update; there is no fallback to 0x02. This change is unreleased and undeployed. Native listeners speak HTTP. For remote devices, proxy the sync listener over HTTPS with WebSocket support and restrict direct access to the backend port. The supplied Compose file publishes admin on host loopback. Sync follows Docker’s default host binding unless `OBSETYNC_SYNC_HOST_IP` is set. See [server setup](../README.md#run-the-server) and [wire formats and trust boundaries](transport.md).

## Following one edit

1. The [plugin](c4-3-plugin.md) records the affected path in its local journal. It rereads the source and uses [sync-core](c4-3-wasm.md) to hash it and build a candidate index. The WASM binaries ship inside `main.js`. Workers run on the device when available.
2. The plugin uploads missing objects, then asks the [server](c4-3-server.md) to publish the new root against its verified base. The server validates references and can merge concurrent changes. Uploading the objects alone leaves the previous version current.
3. With the root-outcome protocol, the server records the accepted head and publication receipt together. After a lost reply the client checks the outcome before settling the journal. A later edit to the same file stays pending.
4. A peer learns about the change from a notification or a poll. It requests a diff against a fixed target, verifies content and checks local edits before applying replacements. Comparing the final tree with the target lets the peer adopt a new base.

## What must survive a restart?

| Location | Persistent state | Rebuilt or refreshed |
|---|---|---|
| Device | Vault files, settings, credentials, journal, sync base, staging, checkpoints and publication intent | WASM tree, workers, incoming file list and connections |
| Server | Identity, admin credentials, devices, replay state, roots, receipts, object packs and legacy migration inputs | In-memory device registry, rotating transport and HTTP-ticket keys and active sessions |

The server can read stored objects. Preserve its [complete data directory](../README.md#server-data-layout) and each device’s vault, including private plugin state. A version export omits credentials and history. A server backup cannot contain a device’s unsent edits. Follow the [restore rehearsal](../README.md#back-up-and-rehearse-a-restore) before an upgrade.
