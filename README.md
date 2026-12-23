# ObsetyNC

[![CI](https://github.com/Savemech/obsetync/actions/workflows/ci.yml/badge.svg)](https://github.com/Savemech/obsetync/actions/workflows/ci.yml)

Sync an [Obsidian](https://obsidian.md) vault between Windows, macOS, Linux, iPhone and iPad through a Rust server you run. Notes stay ordinary local files. Edit offline, open a note while the rest of a new vault downloads, or restore a previous version as a separate file.

**The server can read your notes** to merge changes and serve history. Choose a server you trust and protect its storage and backups.

## Quick start

| What you have | Where to start |
| --- | --- |
| Setup text, a code or a QR image | [Install the plugin](#installing-the-plugin-in-obsidian), then [connect this device](#enroll-a-device). |
| A new server | [Start it with Docker Compose](#run-the-server). Pair the device with your existing notes first. |
| An existing installation | [Check compatibility before updating](#updating-and-rolling-back). Preserve the journal on every device. |
| A sync already running | [Open an incoming note](#first-sync-on-a-phone-or-tablet), [check progress](#check-progress-and-resume) or [watch a device from the dashboard](#live-device-activity). |
| Missing or conflicting notes | [Recover a copy](#review-a-previous-vault-version) or [diagnose a stalled sync](#troubleshooting). |

**[Release 2.0.2](docs/releases/2.0.2.md) requires wire `0x03` on the server and every device.** A device running 2.0.1 uses `0x02` and cannot sync with this server. Existing registrations carry over. Check the version loaded in Obsidian after installing an update.

## Prerequisites

For a new server, use Git and Docker with the Compose plugin. Run the commands from the repository root. Docker builds the toolchain. [Native and Nix builds](docs/operations.md#build) are also available.

For an existing server, ask the operator for a private setup code or QR image and a way to verify the server public key. The plugin manifest requires Obsidian 1.4.0 or later.

## Run the server

### New server with Docker Compose

Use an **empty data directory** for a new installation. Skip `init` on an existing server. Check the [network bindings](#network-access) before starting on a shared or publicly reachable host.

```sh
git clone --branch 2.0.2 --depth 1 https://github.com/Savemech/obsetync.git
cd obsetync
docker compose build server
docker compose run --rm server init --data-dir /data
docker compose up -d server
docker compose ps server
```

Once the container is healthy, check the published addresses and record the **public** key for pairing.

```sh
docker compose port server 27182
docker compose port server 27183
docker compose exec -T server sync-server healthcheck
docker compose exec -T server sync-server show-box-pub --data-dir /data
```

### Network access

| Listener | Compose default | Address to use |
| --- | --- | --- |
| Sync, `27182` | Docker's default host binding, usually all interfaces | On a trusted LAN, use the server's reachable address, for example `http://192.168.10.8:27182`. Loopback on a phone points to the phone. |
| Admin, `27183` | Loopback | On the server host open `http://127.0.0.1:27183/admin`. Use the exact configured host and port. |

For a sync proxy on the same host, set `OBSETYNC_SYNC_HOST_IP=127.0.0.1` in the server's `.env` before starting. On untrusted networks use HTTPS with a verified certificate and forward both [WebSocket routes](#websocket-connections). The native ports speak HTTP. Keep the admin listener private.

### Admin credentials

Sign in as `admin`. The first server start normally creates `data/server/admin-password`. Treat it as a secret. The [access guide](docs/operations.md#admin-access) covers trusted LAN access, passwordless subnets and browser origins. Anyone with admin access can enroll devices, see paths, export notes and roll back a vault.

### Host directory layout

Compose mounts `./data/` at `/data`. Preserve the [complete server directory](#server-data-layout). Local builds write the plugin to `dist/plugin/` and the binary to `dist/bin/sync-server`. Keep server storage separate from Obsidian vaults.

## Installing the plugin in Obsidian

### Install a published version with BRAT

1. Check that the [release](https://github.com/Savemech/obsetync/releases/latest) works with your server before enabling automatic updates.
2. In **Settings → Community plugins**, enable community plugins, install [BRAT](https://github.com/TfTHacker/obsidian42-brat) and enable it.
3. In BRAT choose **Add Beta plugin** and enter `Savemech/obsetync`. Enable **ObsetyNC** under **Community plugins**.

### Install a ZIP or local build

For a new installation, extract the `obsetync/` directory from [the matching release ZIP](https://github.com/Savemech/obsetync/releases/tag/2.0.2) or copy the [seven build files](docs/operations.md#build) into `<vault>/.obsidian/plugins/obsetync/`. Substitute your custom configuration directory if you use one. Check that `main.js` sits next to `manifest.json`, refresh Community plugins and enable ObsetyNC. [Update existing installations in place](#updating-and-rolling-back).

### Enroll a device

1. In the admin dashboard select **+ Add Device**. Choose a distinct device name, the **same Vault ID** as your other devices and a sync URL reachable from this device. For example, use `notes-main` for a vault and `Phone` for its first device.
2. Select **Create QR code → Copy setup**. Paste the setup text into **Settings → ObsetyNC**, paste the QR image or select **Choose QR image**. The plugin reads the image locally. Keep both forms private. The one-use code expires after 10 minutes.
3. Check the URL, vault, device name and server key against a trusted source. Select **Connect**. Direct LAN HTTP asks for confirmation on each enrollment attempt.
4. Under **Review first sync**, verify the key and select **Check vault**. Review counts and ignore rules. The counts can include files filtered out later. If the server looks unexpectedly empty, check the vault ID and history before proceeding.
5. Back up any existing local notes, then select **Start first sync**. Wait for [confirmation](#check-progress-and-resume) on the first device before pairing the next one.

Use 1–128 ASCII letters, digits, dots, underscores or hyphens for the vault ID, starting with a letter or digit. The device name can contain up to 128 UTF-8 bytes.

For manual entry, select **Create enrollment code only** and enter the sync URL, vault ID, exact device name and code. Check the public key independently. Each device needs its own code. Closing Obsidian during review preserves the pause. A changed snapshot or local file count can require another check.

## First sync on a phone or tablet

**Keep Obsidian on screen until it says “In sync” and “You can close Obsidian.”** You can leave Settings and use your notes while files arrive. Switching apps pauses mobile sync. **Connected** confirms enrollment only.

1. Open **Show sync activity → Browse incoming files** or use **Browse incoming files** in the command palette during the first paged download.
2. Search by name or folder, or browse 40 files at a time. Tap a pending note to prioritize it at the next safe point. The plugin opens the verified local copy when Obsidian has indexed it.
3. Edit the note normally. Closing the incoming list leaves the rest of the download running.

The incoming list is a separate view of the server snapshot. Obsidian's file explorer, links and full-text search use downloaded files. To avoid creating an empty note through an unresolved link, open the pending note from the list. Excluded and hidden paths stay out of the list. Unsupported formats can be saved without opening.

**Preview** shows the newest eligible Markdown note as read-only text up to 64 KiB when the plugin can verify the snapshot and local path. Wait for the local copy before editing.

**Download priority → Newest in each batch** sorts independent small files by modification time within each batch on the next pull. Large files, linked changes and server pages keep their order. A newer note may be on a later page. **Upload priority → Newest first** applies to outgoing edits.

### Check progress and resume

Open **Settings → ObsetyNC** or run **Show sync activity**. Enable **Show sync details** for speed, busy hash workers, queued work, parallel limits and time spent downloading, saving and verifying.

| What you see | What to do |
| --- | --- |
| A remaining count or time estimate | The estimate covers the current step. It appears once the total and pace are known. A full batch may still need verification or server confirmation. |
| Files arrive slowly but downloads are short | Compare write and verification time with download time. These phases can overlap. **iOS first pull** in local diagnostics shows how the client adjusts batches and concurrent writes. |
| Paused or interrupted | Preserve the journal. Return to the app for a catch-up check. Review the action in Activity before using **Sync now**. |
| **In sync** | This device has checked its files, cleared outstanding work and confirmed the known server version. Other devices have their own queues. |

### Automatic sync

Startup waits 30 seconds by default. **Sync now** skips this delay. Scheduled checks default to 30 seconds. A live notification channel normally stretches the safety check to about four intervals. Local edits queue while offline.

Turning off **Upload edits automatically** leaves changes queued. Startup, scheduled checks and manual sync still run. **Realtime sync** and **Share presence** default to on. Presence can send the full relative path of the open file to other devices, including a path excluded from file sync. Reload the plugin after changing either setting.

### Live device activity

Open **Admin → Dashboard → Devices → live sync** and find the exact device name. The dashboard shows the server build and wire version. Device versions appear after clients report them. **Online** means an open socket or contact within five minutes. Check the **Device report** for outstanding work.

While the dashboard is open, a device can report progress and up to five recent paths. The view refreshes at most once per second. Samples expire after ten seconds without updates or when the last viewer leaves. Recent transfer timings can remain on the device for five minutes. **Waiting for device report** means the dashboard lacks a current reading. Bring the app to the foreground and check Activity on the device.

To watch counters without printing paths, use the [device monitor](docs/operations.md#watch-one-device). A byte counter measures transferred objects. A confirmed sync also requires local verification and a server version.

## Architecture

1. The [plugin](docs/c4-3-plugin.md) records edits in a local journal and tracks the last verified file versions. The [shared Rust core](docs/c4-3-wasm.md) computes BLAKE3 hashes and builds a Merkle tree for comparing snapshots.
2. The client transfers missing content in bounded packs. Large files use content-defined chunks so unchanged chunks can be reused. A mobile client limits work while the app is visible. Desktop can use more parallel reads, hashing and writes.
3. The [server](docs/c4-3-server.md) publishes a new vault version and records a receipt. A lost response can be resolved using the [publication outcome](docs/root-outcome-adr.md). Concurrent edits can merge against a common base or produce [conflict copies](docs/conflict-resolution.md).
4. Other devices learn of the change, request a paged diff and verify files as they save them. [System context](docs/c4-1-context.md) and [containers](docs/c4-2-containers.md) show where data lives.

### WebSocket connections

One running vault can use **two independent WebSockets**. Each socket gets its own short-lived ticket via `POST /api/v1/ws-ticket`. File batches and control requests share an open data session.

| Path | Purpose |
| --- | --- |
| `/api/v1/ws` | Realtime root notifications, optional presence, dashboard demand and a heartbeat every 30 seconds. |
| `/api/v1/ws-data` | Opens on demand for object checks, uploads, downloads and cancellation. Request IDs separate concurrent operations. The router can also choose bulk HTTP. |
| Other sync HTTP endpoints | Enrollment, tickets, diffs, root publication, recovery and eligible fallback requests. Turning off realtime notifications still allows the data socket. |
| `/admin/api/live` | The admin dashboard uses an HTTP event stream on the admin listener. |

**On `master` after 2.0.2**, minimizing a desktop window keeps healthy sessions. A suspended mobile client waits until the app returns to recover its notification channel. Repeated failures increase the retry delay from one second to a maximum of 60 seconds. The data socket reopens on demand. A fresh ticket is expected after a disconnect or a change of [data frame format](docs/ws-data-v2-adr.md).

### Authentication & transport

[Wire `0x03`](docs/transport.md) combines X25519 and ML-KEM-768 for HTTP and both WebSocket sessions. Enrollment sends the code and device token inside the encrypted channel. The server identity still depends on the pinned X25519 key. Verify it independently on first contact. OBW1 and OBW2 are data frame formats inside that channel.

The admin dashboard uses its own HTTP or HTTPS connection. Protect plugin settings, journals and backup copies. Revoking a registration stops server access and leaves local notes on the device.

## Updating and rolling back

1. Save edits and check each device for pending work. Stop sync on every client and [back up the server and each vault](#back-up-and-rehearse-a-restore), including hidden plugin state.
2. Update the server first. Keep its data directory, keys, bindings and access settings. Check the running version in the dashboard.
3. Update all plugins in place. Use BRAT or disable the plugin and close Obsidian before a manual update. Replace only `styles.css`, `sync_core.js`, `sync_core_bg.wasm`, `sync_core_simd.js`, `sync_core_simd_bg.wasm`, `manifest.json` and finally `main.js` from the same build. Preserve all other files and directories.
4. Reload Obsidian and enable the plugin. Verify **Manifest version**, **Bundle identity** and **HTTP wire** under **Support and diagnostics → View summary → Show local details**. With 2.0.2 expect `0x03`. Confirm a test edit in both directions.

A rollback needs compatible versions on both sides. Replacing the server image leaves its data unchanged. Test the matching binary and data on an isolated copy first. Preserve newer edits separately. The [1.11.3 compatibility handoff](docs/legacy-downgrade-adr.md) covers a specific local transition. It does not enable older clients to use wire `0x03`.

### Reconnect the same vault

An ordinary update keeps the existing registration. For a changed URL, preserve local work and use **Device and connection → Disconnect device → Review disconnection**. Resolve pending recovery before **Disconnect this device**. This clears local credentials and keeps notes, history and the journal. Revoke the old registration on the server. Reconnect using a fresh code with the same vault ID and server key. Use a separate local vault for another server or vault ID.

### Optional sync of your `.obsidian/` folder

**What to sync → Sync Obsidian config (.obsidian/)** is off by default. Enabling it includes themes, hotkeys and other plugin data, which can contain secrets and large caches. ObsetyNC's own state and local trash stay excluded. Review **Ignore patterns** on each device. Excluded files stay on disk. Reload the plugin after changing the rules.

## Maintenance

### Review a previous vault version

- **One note.** Run **Show history for current note**. For a deleted file choose **Find deleted files → Search recent revisions → Earlier versions**. Search returns up to 50 matches. For Markdown and plain text up to 64 KiB, use **Preview version → Restore a copy in vault root**. This leaves existing files intact.
- **Whole vault.** Back up first. In the dashboard open the vault and choose **Review rollback**. Inspect additions and removals before **Confirm rollback**. In the plugin use **History and repair → Load history → Review changes → Restore entire vault**. Rollback affects every device. Pending edits may reappear. A version export contains files from that snapshot only.

### Back up and rehearse a restore

Stop the server and all writers. Copy the complete data directory with ownership and permissions to protected storage. Back up each device's vault including its configuration folder, journal and pending work. Keep the originals unchanged.

[Inspect a read-only copy](#inspect-an-isolated-backup), then rehearse on a separate writable duplicate with the matching server version and no clients connected. Verify the public key, registrations, revocations, vaults, history and representative files. Restore the entire verified directory together. Reconnect one backed-up client first.

### Inspect an isolated backup

Run `sync-server inspect-backup` on a separate copy. Save the sensitive report outside the backup. A successful inspection still needs a restore rehearsal. See [commands, checks and limits](docs/operations.md#inspect-an-isolated-backup).

### Server data layout

The [server directory](docs/operations.md#server-data-layout) contains identity keys, device registrations, vault history, publication receipts, object packs and recovery files. Preserve legacy objects as well as packs. The dashboard calculates storage size on request under **Storage and maintenance**.

The default Compose setting `OBSETYNC_GUARD=warn` logs suspected mass deletions or reversions while allowing them to proceed. Keep independent backups.

### Preview a vault reset

`just clean-server` without arguments only previews the local target. A confirmed reset erases **all vaults on that server**. Read the [reset and backup requirements](docs/operations.md#preview-a-vault-reset) first.

## Reconcile with server

If an existing snapshot has lost content, use **History and repair → Reconcile with server**. The plugin checks stored objects and can restore missing bytes from verified local files. Matching roots alone cannot detect later storage loss. Reconciliation cannot reconstruct erased history, receipts or a missing current version.

## Troubleshooting

| Symptom | First check |
| --- | --- |
| The server responds but sync fails after an update | Compare the running plugin and server versions. Repeated ticket errors with wire `0x02` require a [client update](#updating-and-rolling-back). Verify proxy routes for HTTP and [both sockets](#websocket-connections). |
| Server looks empty or a diff returns 404 | Check the URL, vault ID, proxy path, server permissions and vault history. Preserve both sides. An authenticated empty vault and an HTTP routing error have different causes. |
| **Review changes** blocks uploads | Review the proposed changes before approving. The client pauses for review at 10,000 changes, or when 100 or more tracked deletions cover at least a quarter of the base. |
| First sync stops on a conflict | In Activity use **Compare first sync conflict** for eligible text up to 16 KiB per side. Confirm a match or keep both copies. Back up unresolved versions first. |
| Obsidian closed or recovery is pending | Keep the vault and plugin directory intact. Check **Previous interruption** and the current error. A checkpoint records where work stopped. See [recovery and limits](docs/operations.md#recovery-and-limits) before removing anything. |

Use **Support and diagnostics → View summary** for a shareable summary. Review private local details and [server logs](docs/operations.md#logging) before sharing.

## Build

From the same checkout, `docker compose build server` builds the server image and `docker compose run --build --rm plugin` extracts the plugin. See [artifact layout and Nix builds](docs/operations.md#build).

### Development

Run `docker compose run --rm test` for the Rust workspace. See [plugin and integration checks](docs/operations.md#development) and the [browser fixtures](scripts/plugin-ui/README.md).

### Using `just`

Run `just --list` for available workflows. `just build` builds the server image and extracts both artifacts. The optional [`just ship` workflow](docs/operations.md#deployment-with-just-ship) changes a remote server and a local vault.

## License

[PolyForm Noncommercial License 1.0.0](LICENSE). For commercial licensing contact Anton Strukov (Savemech) at savemech@gmail.com. Bundled dependencies have [their own licenses](THIRD-PARTY-LICENSES.md).
