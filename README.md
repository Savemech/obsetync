# ObsetyNC

[![CI](https://github.com/Savemech/obsetync/actions/workflows/ci.yml/badge.svg)](https://github.com/Savemech/obsetync/actions/workflows/ci.yml)

Sync [Obsidian](https://obsidian.md) vaults between Windows, macOS, Linux, iPhone and iPad through a server you run. Notes stay ordinary local files. The server stores their history and can read their contents to merge changes.

[Quick start](#quick-start) · [Upgrade](#updating-and-rolling-back) · [iPhone and iPad](#first-sync-on-a-phone-or-tablet) · [Recovery](#maintenance) · [Architecture](#architecture) · [Build](#build)

**This branch uses an unreleased transport.** The server and plugin built from this source require [wire `0x03`](docs/transport.md) for sync. The published [2.0.1](docs/releases/2.0.1.md) uses `0x02`. Install both sides from the same build. BRAT follows [published releases](https://github.com/Savemech/obsetync/releases/latest).

### Changes since 2.0.1

- **[Know when you can close Obsidian](#check-progress-and-resume).** First sync, Settings and Activity show files left, time for the current step and when saved changes match the server. Enable **Show sync details** for live stages, speeds and worker activity.
- **Pair from a QR image or text.** Create one setup in the admin dashboard and paste it into ObsetyNC on the new device. Review the destination, connect and approve first sync separately. The settings panel shows each step and how to retry if a check fails.
- **Watch [live device activity](#live-device-activity).** See what each device has verified, how much work is left and whether downloads, local writes or verification are taking time.
- **Encrypted registration.** The plugin establishes a hybrid X25519 and ML-KEM-768 channel before sending the one-time code. The returned device token travels inside the same encrypted channel. On first contact over HTTP, a peer able to replace the advertised server key could impersonate the server. Use trusted HTTPS for remote enrollment.
- **One exchange per session.** The plugin reuses its HTTP session across requests. Realtime notifications and bulk data each have their own hybrid WebSocket session. The transport requires ML-KEM on all three channels. Sync URLs, server keys, existing device registrations, journal entries and vault formats carry over.
- **Optional direct admin access.** The [LAN settings](#admin-credentials) support an explicit browser origin and an optional trusted subnet. Loopback and password authentication remain the defaults.

## What’s new in ObsetyNC 2.0.1

**Open the note you need while the rest of your vault downloads.** On a phone or tablet, approve the first sync, then choose **Show sync activity → Browse incoming files**. Search by name or folder and tap a note. ObsetyNC downloads it at the next safe opportunity, verifies it and opens the local copy for editing. There are no empty placeholders. Obsidian’s regular file browser, links and full-text search still use local files.

**Spend less time waiting on writes.** In a six-minute iPad sync, downloading took under three seconds while local writes took almost five minutes. The iOS client now measures time per verified file and adjusts batch size and concurrent writes within the existing memory limits. Desktop keeps its own performance settings.

**Do less work when nothing has changed.** Returning to Obsidian schedules one catch-up. Unchanged mobile checks avoid rewriting sync state, and failed requests share a retry schedule while offline. Local edits stay in the journal until the server confirms them.

**See what’s safe to change.** A connected device can still have unsent edits. Sync status now distinguishes connection from confirmed sync. You can review first sync, bulk changes and rollbacks before they affect files. If the server version changes after review, the rollback stops.

**Before upgrading**, [back up the server and each local vault](#back-up-and-rehearse-a-restore), including plugin state. Existing registrations carry over. [Plan one coordinated switch](#updating-and-rolling-back) if building from this branch.

See the [mobile changes and measurements](docs/after-audit/mobile-2.0.0.md), [implementation report](docs/after-audit/README.md) and [recovery guide](docs/after-audit/recovery.md) in Russian.

## Quick start

**Already have a vault on this server?** Start with [Updating and rolling back](#updating-and-rolling-back). Keep the existing registration and journal. Run `init` only for a new server.

1. **Start a new server.** Follow [Run the server](#run-the-server) on the host. For a remote device, put the sync port behind HTTPS and keep administration private.
2. **Install the plugin.** Choose [a release or a local build](#installing-the-plugin-in-obsidian) that matches the server. For a first test, use a small vault with copies of a few notes.
3. **Connect one device.** [Create a code](#enroll-a-device), verify the server key and review the first sync. Wait for **In sync** before adding the next device.
4. **Verify a round trip.** Enroll the second device with its own code and the same vault ID. Edit a test note there and check the new text on the first device. If a change stalls, open **Show sync activity** on both devices.

## Features

- **Offline edits.** A local journal tracks changes across restarts. Publication receipts let the client check what the server accepted when a reply goes missing.
- **Incremental transfer.** A Merkle index tracks file versions. BLAKE3 hashes identify reusable content. For large files, FastCDC lets the client upload only missing chunks.
- **Concurrent edits.** The server compares both versions with their shared base. Eligible text changes can merge automatically. [Conflict copies](docs/conflict-resolution.md) let you review edits that need a decision.
- **Recovery.** [Restore a separate copy or review a vault rollback](#review-a-previous-vault-version). Keep independent backups, including local edits that have yet to reach the server.

## Architecture

One Obsidian plugin talks to one self-hosted Rust server. Devices can connect at different times. The server has separate listeners for device traffic and administration. The plugin and server share Rust code for file hashes and tree formats.

| C4 level | What the diagrams explain |
|---|---|
| 1 · [System context](docs/c4-1-context.md) | Who can see notes, who enrolls devices and where GitHub fits |
| 2 · [Containers](docs/c4-2-containers.md) | How an edit crosses the network and which state must survive a restart |
| 3 · [Plugin](docs/c4-3-plugin.md) | Startup, incoming files, local edits, iOS pacing and desktop workers |
| 3 · [Server](docs/c4-3-server.md) | Authentication, object storage, root publication and recovery |
| 3 · [Shared Rust core](docs/c4-3-wasm.md) | Embedded WebAssembly, native diff and merge, and memory limits |

For protocol details see [Transport](docs/transport.md), [WebSocket data v2](docs/ws-data-v2-adr.md) and [Root outcomes](docs/root-outcome-adr.md).

## Prerequisites

- For the Compose instructions, use Docker with the Compose plugin and a checkout of the desired version. Run commands from the repository root. Docker builds the server and plugin toolchains inside containers.
- For a server someone else operates, ask for the HTTPS sync URL, vault ID, server public key and a code issued for your device name. Skip ahead to [installing the plugin](#installing-the-plugin-in-obsidian).
- For alternative builds and development, see [Docker and Nix builds](#build) and [`just` shortcuts](#using-just). The `justfile` reads the project version and commit using host Node.js and Git.

## Run the server

### New server with Docker Compose

These steps assume a **new checkout with an empty data directory** and a reverse proxy on the same host. The server uses `./data/` for its identity, registrations and vaults. To upgrade an existing installation, [preserve both sides first](#updating-and-rolling-back).

1. Set `OBSETYNC_SYNC_HOST_IP=127.0.0.1` in the project's `.env` **on the server host**. Keep this setting for subsequent updates. Check `docker compose config` privately. Both published ports should have `host_ip: 127.0.0.1`.
2. Build the image, initialize the directory once and start the service.

   ```sh
   docker compose build server
   docker compose run --rm server init --data-dir /data
   docker compose up -d server
   docker compose ps server
   ```

3. Once the service is healthy, check the published addresses and record the server’s **public** key to verify it on each device.

   ```sh
   docker compose port server 27182
   docker compose port server 27183
   docker compose exec -T server sync-server healthcheck
   docker compose exec -T server sync-server show-box-pub --data-dir /data
   ```

4. Open `http://127.0.0.1:27183/admin` on the server host or through a tunnel using that same local address. Sign in as `admin`. The first server start normally creates `data/server/admin-password` with owner-only permissions. Keep it private.
5. For remote devices, configure the [sync endpoint](#network-access) and [install the plugin](#installing-the-plugin-in-obsidian). The phone needs the server’s reachable HTTPS address. On the phone, `127.0.0.1` points to the phone itself.

### Network access

| Destination | Native default | How to connect |
|---|---|---|
| Device sync and enrollment | `0.0.0.0:27182` | For remote use, forward HTTPS and WebSocket upgrades to the sync listener. This is the endpoint for the plugin. |
| Admin dashboard | `127.0.0.1:27183` | Use the admin browser locally or through an SSH tunnel. The supplied Compose configuration publishes this port on host loopback. |

**Restrict direct access to the backend.** Native listeners use HTTP. Use a trusted certificate for remote enrollment to authenticate the server on first contact. The published 2.0.1 also relies on HTTPS to protect the initial code and token. A reverse proxy alone leaves a publicly bound backend reachable.

- For the native binary behind a local proxy, run `sync-server run --data-dir /absolute/path/to/data --bind-address 127.0.0.1`. The optional `--sync-port` and `--admin-port` flags select ports.
- For Compose, omitting `OBSETYNC_SYNC_HOST_IP` preserves Docker’s default host binding, usually all interfaces. After changing it, apply `docker compose up -d server` and recheck both published ports. Restarting the existing container leaves port mappings unchanged. Restrict peer containers and host firewall access. See [Docker port publishing caveats](https://docs.docker.com/engine/network/port-publishing/).
- The new wire works at the existing LAN sync URL. Enrolled settings are locked. If you choose to change the URL, [reconnect to the same vault](#reconnect-the-same-vault) with a fresh code and the original server key.

### Admin credentials

By default the admin listener requires authentication even on loopback. To use a trusted HTTPS admin proxy, set the exact admin origin. Binding the native admin listener beyond loopback requires both `--allow-remote-admin` and `--admin-origin`. Browser writes must come from the configured origin.

For direct access on a **trusted private LAN**, set both values in the server's Compose `.env` and recreate the server. Use the host's private IPv4 address and the exact URL you enter in the browser, without a trailing slash. This opt-in requires a server build that supports `OBSETYNC_ADMIN_LAN_IP`. **HTTP exposes the admin password and page contents to network observers.** Keep the port off public networks and do not forward it through a proxy.

```dotenv
OBSETYNC_ADMIN_LAN_IP=192.168.10.8
OBSETYNC_ADMIN_ORIGIN=http://sync-home:27183
```

Use `0.0.0.0` for all IPv4 interfaces on a LAN-only host. The server checks the socket peer for a private or loopback IPv4 address and requires the exact browser origin for writes. Basic authentication is on by default.

For a fully trusted home subnet, you can also set `OBSETYNC_ADMIN_PASSWORDLESS_CIDR=192.168.10.0/24` with your actual private IPv4 subnet. **Every client in this subnet can enroll devices, export data and roll back vaults without signing in.** Other peers are denied. Use direct access only. A proxy or address translation can make several clients appear to share one address. Remove the setting and recreate the container to restore the previous password.

`OBSETYNC_ADMIN_PASSWORD` in the server process environment overrides the generated password file. It must be 16–256 UTF-8 bytes without control characters or a colon. The supplied Compose file does not forward it. Prefer the generated file unless you can protect a separate deployment override.

On Unix, `init` and startup restrict `server/`, `server/ws-tickets/`, `devices/`, `devices/tokens/` and `enrollments/` to their owner (0700). Run the server as the owner of these directories and preserve ownership when restoring. Startup rejects symlinked credential directories. Windows uses host ACLs.

### Logging

Compose defaults to `RUST_LOG=sync_server=debug,warn`. A native server defaults to `sync_server=info,warn`. To reduce logging, start the Compose service at info level and follow its output.

```sh
RUST_LOG=sync_server=info,warn docker compose up -d server
docker compose logs -f server
```

Debug logs can include device and vault identifiers, request paths, sizes and timings. Review them privately before sharing.

### Host directory layout

[Compose](docker-compose.yml) mounts host `./data/` at `/data`. Preserve the [complete server directory](#server-data-layout). Never use `init` to fix missing data or credentials.

| Host path | Purpose |
|---|---|
| `./data/` | Server identity, devices, history, file contents and recovery state |
| `./data/cache/` | Optional Cargo registry, Git and target caches for development |
| `./dist/plugin/` | Seven files from a [local plugin build](#build) |
| `./dist/bin/sync-server` | Extracted Docker build of the server binary |

Build outputs and development caches can be regenerated. A backup of the server cannot replace a backup of pending edits on each device.

## Installing the plugin in Obsidian

Use one of these paths. For an existing installation, [update the files in place](#updating-and-rolling-back).

### Install a published version with BRAT

1. Check that the [latest GitHub release](https://github.com/Savemech/obsetync/releases/latest) matches the server you intend to use. Check [upgrade requirements](#updating-and-rolling-back) before enabling automatic plugin updates.
2. In Obsidian, open **Settings → Community plugins**, enable community plugins, then browse for [BRAT](https://github.com/TfTHacker/obsidian42-brat), install it and enable it.
3. In BRAT settings, choose **Add Beta plugin** and enter `Savemech/obsetync`. Enable ObsetyNC under **Community plugins** and check its version.

### Install a ZIP or local build

1. Download `obsetync-<tag>.zip` from the matching [release](https://github.com/Savemech/obsetync/releases) and extract its `obsetync/` directory. For an unreleased checkout, [build the plugin](#build) and use the contents of `dist/plugin/`.
2. For a **new install**, put the seven files directly in `<vault>/.obsidian/plugins/obsetync/`. Check that `main.js` sits next to `manifest.json`. If a custom configuration folder is in use, substitute it for `.obsidian`.
3. Open **Settings → Community plugins**, enable community plugins, refresh the list and enable ObsetyNC.

On iPhone and iPad, check which vault you opened under **On My iPhone** or **On My iPad**. If your file manager hides the configuration directory, use BRAT when the matching release is available. Leave the existing vault in place.

### Enroll a device

1. In the [admin dashboard](#new-server-with-docker-compose), select **+ Add Device**. Enter the new device name and the same **Vault ID** as your other devices. Check that the **sync** URL is reachable from this device. A server's loopback address points to the phone itself when used on a phone.
2. Choose **Create QR code → Copy setup** and paste the text into ObsetyNC settings. You can also paste the QR image or select **Choose QR image**. The server generates it locally and the plugin reads it on the device. Both forms contain the same one-use code, valid for 10 minutes. Keep them private.
3. Check the URL, vault, device name and server key against a trusted source. Choose **Connect**. Use HTTPS on untrusted networks. Direct LAN HTTP asks for confirmation on each enrollment attempt.
4. Under **Review first sync**, verify the server key and choose **Check vault**. Review counts and ignore rules. Back up existing local documents before **Start first sync**. If the server looks empty when you expected files, check the vault ID and server history before approving anything.

For manual entry, select **Create enrollment code only** and enter the sync URL, vault ID, exact device name and code in ObsetyNC. Published 2.0.1 uses this manual flow. Closing Obsidian preserves the review pause. A changed server version or local count requires another check. Each additional device needs its own enrollment code.

### Live device activity

Open **Admin → Dashboard** to see the running server version, build, wire version and uptime. Each device reports its plugin version during negotiation. A missing version means the server has not received it since startup. Online means an open socket or contact in the last five minutes.

1. Find the device by name or use **Devices → live sync** to jump to its row. **Device report** shows how recently the plugin reported its state, local queue, incoming work and progress for the current step. **In sync** reflects the last confirmation on that device. Check the phone itself before closing Obsidian.
2. Expand **Sync details** to compare transfer speed, local write and verification time, UI lag and busy hash workers. Timings can overlap. Once idle, the plugin can show the last nonempty pull or push for up to five minutes in the current session. A later empty check leaves those measurements intact.
3. If you see **Waiting for device report**, keep Obsidian in the foreground. With realtime notifications on, the server can request a report immediately. Otherwise the next normal request gives the plugin a chance to report. Both ends need support for device reports. An older client can still show traffic.

The dashboard combines updates at most once per second and disconnects when hidden. The server counts successful object payload bytes over HTTP and WebSocket since startup. Rates use consecutive samples. A transferred object alone does not confirm a saved file or a published vault version.

**Everyone with admin access can see vault and file names**, including the entire allowed subnet in passwordless mode. While someone is watching, updated plugins can supply progress and up to five recent paths per device. Path updates arrive at most once per second on desktop or every two seconds on mobile. A large download can appear before it counts as a verified file. Samples disappear after ten seconds or when the last viewer leaves. This view stays in memory.

To observe one device for 60 seconds from the checkout, use the exact enrolled name. This command subscribes to the same admin feed and prints only counters and fixed status labels. It does not print file names, device identifiers or raw errors. The feed itself contains names from the whole server.

```sh
just watch-device 'http://localhost:27183/admin' 'Test phone' 60
```

The command accepts 1–600 seconds. A missing, ambiguous or stale report cannot confirm sync. For an admin protected by Basic authentication, set `OBSETYNC_ADMIN_PASSWORD` in the environment and run `node scripts/watch-device.mjs --basic 'https://admin.example.org/admin' 'Test phone' 60` over HTTPS or loopback. The default command ignores the password.

### First sync on a phone or tablet

Keep Obsidian open during the initial download. After **Start first sync** you can open a note while the rest of the vault downloads.

1. Choose **Browse incoming files** in **Show sync activity** or the command palette.
2. Enter part of a name or folder and press **Search**, or browse 40 files at a time.
3. Tap a file. **Pending** requests priority at the next safe write boundary.
   **Available** opens the local copy. Once a note opens, you can edit it.

**Incoming files** is a separate sidebar tab for the first paged download.
It creates no placeholders. Files, links and full-text search in Obsidian
use local content. For a note still pending, use this tab to avoid creating
an empty note via an unresolved link. The plugin hides excluded and hidden
paths. Formats outside the [supported list](https://obsidian.md/help/file-formats)
are saved without opening. Closing the tab leaves the ordinary download running.

For a quick read, open **Show sync activity** or stay in the plugin settings. If **Preview** appears, expand it to read the newest eligible Markdown note from the reviewed snapshot.
This is temporary, read-only text. Wait for the local file before editing.
The plugin skips the preview if it cannot check the full list, the local path
or the server version. The limit is 64 KiB.

**Download priority → Newest in each batch** takes effect on the next pull. It sorts independent small files by modification time within each batch. Server pages, large files and linked changes keep their order. A recent note can still be on a later page. Use **Browse incoming files** to request it directly. **Upload priority → Newest first** controls outgoing changes.

During the first sync on iPhone and iPad, the plugin measures time per verified
file. It can try smaller batches or fewer simultaneous writes. It keeps a
change only if it helps, then checks again after 384 more verified files.
**iOS first pull** in Debug info shows the last measured batch, the slowest
stage and the decision. There is no setting to tune.

### Check progress and resume

**On mobile, keep Obsidian on screen until you see “In sync” and “You can close Obsidian.”** You can leave Settings and use your notes while files arrive. Switching apps pauses mobile sync. **Connected** confirms enrollment only.

1. Open **Settings → ObsetyNC** or run **Show sync activity**. The first sync screen shows the same progress once you start.
2. Read the file count and remaining time for the current step. Uploads run in batches. A full counter can still be followed by server confirmation, another batch or a check of saved files. Time appears once the plugin knows the total and observes a steady pace.
3. Turn on **Show sync details** for live stages, speed, busy and ready hash workers, queued jobs and parallel limits. This preference stays on this device for this vault. A worker can be idle while Obsidian saves or verifies files. **Admin dashboard · reported** shows when the server last acknowledged a report while someone was watching.

**In sync** means the device has checked its local state, has no outstanding work and agrees with the known server version. If you see a pause or warning, follow the action shown. **Show sync activity** lists pending edits and files that still need verification.

Returning to Obsidian schedules one catch-up cycle. A busy client keeps that
request until it can run. In **Vault and server details**, **Checked for changes this session**
shows the last quick check of a matching server version. **Confirmed on**
uses the saved sync record, which can be older.

By default, automatic startup waits 30 seconds. **Sync now** skips this delay. If the plugin pauses after an interruption, check **Show sync activity** before resuming.

While offline the plugin still records local edits.
With the default 30-second interval, a device that misses the network return
signal may wait until the next check before sending them. **Sync now** can
retry sooner.

If a restart interrupts the first download, keep the journal and use **Sync
now**. An edit to a file already delivered stays queued until the server
accepts it. If **Show sync activity** offers **Compare first sync conflict**,
review the two texts. Choose **Confirm match and sync** for identical copies
or **Keep both and sync** to save the local revision separately. This
comparison supports eligible Markdown and plain text files up to 16 KiB
on both sides. Back up unresolved versions before taking any other action.

### Updating and rolling back

Keep your existing registration. If moving from 2.0.1 to a build of this branch, pause clients and switch the server and all plugins together. The old and new transports cannot sync with each other. The upgraded plugin uses the saved server pin, token and durable sequence counter. It performs a fresh hybrid handshake and stores only public rotation metadata alongside existing settings. No new code is needed for an enrolled device.

Stop the server and other writers,
and back up the complete server data and every local vault, including hidden
`.obsidian` files and unsynced work. Check version compatibility on isolated
copies, then update and verify the server before updating clients. Verify a
test edit in both directions. If rolling back the transport, restore matching
server and plugin builds together. Keep the journals until pending changes
have been confirmed.

**Manual plugin update**

1. Disable ObsetyNC and close Obsidian. Preserve the existing `obsetync/` directory with its settings, journal, sync base and recovery state.
2. From a single verified release or matching local build, replace only `styles.css`, `sync_core.js`, `sync_core_bg.wasm`, `sync_core_simd.js`, `sync_core_simd_bg.wasm`, `manifest.json` and finally `main.js`. Leave all other files and directories in place.
3. Reopen Obsidian, enable the plugin and check Sync activity. If an install was interrupted, preserve the directory and journal and verify all seven artifacts on a copy before retrying.

Restoring the old server image leaves the data directory as it is. See [Maintenance](#maintenance).
The plugin has a separate, explicit compatibility handoff for **1.11.3** only.
Before replacing plugin files, use the command **Prepare compatibility handoff
to 1.11.3** and follow its confirmation. An interrupted handoff needs the
separate **Resume compatibility handoff to 1.11.3** command. Re-upgrading uses
**Import work from 1.11.3**. The [legacy downgrade guide](docs/legacy-downgrade-adr.md)
describes the prerequisites and retained archives. Do not assume a simple
plugin-file replacement safely downgrades local state or works for other versions.

### Reconnect the same vault

An ordinary update keeps the existing registration. If the sync URL has to change, preserve local work, then open **Device and connection → Disconnect device → Review disconnection**. Resolve any pending recovery before **Disconnect this device**.

Disconnecting removes the local credentials and preserves notes, history and the journal. Ask the operator to revoke the old registration on the server. Reconnect with a fresh code for the **same vault ID and server key**. For a different server or vault ID, use a separate local vault.

## Authentication & transport

Devices pin the server’s long-term X25519 public key at enrollment. On this branch, a credential-free bootstrap exchanges public ML-KEM material before the claim. The [wire protocol](docs/transport.md) combines X25519 and ML-KEM-768 with HKDF-SHA256 and AES-256-GCM. The server identity still relies on the classical pin. The browser dashboard uses its own HTTP or HTTPS connection.

The server reads note contents to merge changes. Protect the server's data directory, local plugin settings and backups as credentials. Revoking a registration stops server access. Existing local files remain on the device.

The WebSocket data frames OBW1 and OBW2 operate inside the encrypted channel. The optional [hybrid TLS pilot](docs/tls-pilot.md) exercises a separate HTTPS and WSS gateway on an isolated test setup. The plugin's hybrid transport works with or without this gateway.

## Reconcile with server

Use **Settings → ObsetyNC → History and repair → Reconcile with server** when a server with an existing snapshot has lost objects. The local sync base under `sync-base.store-v1/` records previously verified paths. Those records alone cannot prove that the server still holds every file. Older `sync-base.json` files are migration inputs.

The client checks index nodes, whole files and manifests in bounded batches. When possible, it recreates missing or corrupt objects from verified local bytes. A check of matching objects sends only metadata. The **Sync now** command also reconciles content when it can start a sync cycle.

A reset or incomplete restore can remove history or publication receipts. Reconciliation cannot reconstruct that state. [Check the backup and publication state](#preview-a-vault-reset) before reconnecting clients.

## Optional: sync your `.obsidian/` folder

Under **What to sync**, the optional **Sync Obsidian config (.obsidian/)** toggle
includes themes, hotkeys and other plugin data. It is off by default because that data
can include credentials and large caches. ObsetyNC's own state and local trash
remain private and are excluded, so enabling it does not make devices identical.
Review **Ignore patterns** and use the same rules on each device. Excluded files
stay on disk. Reload the plugin after changing the toggle or rules.

## Server data layout

The native binary uses `--data-dir`. Compose mounts the directory at `/data`. The layout below highlights the main files. Back up the **entire directory** together.

```text
<data dir>/
├── server/
│   ├── box.key           Private server identity
│   ├── box.pub           Public key for independent verification
│   ├── admin-password    Generated admin credential when using file-based access
│   └── ws-tickets/       Short-lived connection tickets
├── devices/              Registrations, bearer-token index and replay state
├── enrollments/          Pending device codes
├── vaults/               Current heads, publication receipts and root history
├── objects-v1/segments/  Content and index packs with sealed indexes
├── storage-writer/       Legacy writer journal and migration state
├── index/                Legacy loose Merkle chunks
├── content/              Legacy loose blobs, manifests and chunks
├── crdt/                 Live-edit logs, if present
└── config.json           Initialization metadata
```

New writes use packs. Small files are stored as whole blobs. Larger files use a manifest and content-defined chunks. Identical content can share storage across paths. Preserve loose objects and legacy recovery files during migration. The [server components](docs/c4-3-server.md#storage-recovery-and-limits) describe how the server verifies and publishes data.

## Build

Use the same checkout for both the server and plugin. The [release workflow](.github/workflows/release.yml) packages tagged builds. A [CI run](.github/workflows/ci.yml) tests the source branch without publishing a release.

### Option 1 — clean artifacts (bare-metal / manual install)

Choose an artifact below, or use `just build-artifacts` to extract both. For the plugin alone you can also use `just build-plugin`.

```sh
docker compose run --build --rm binary    # → ./dist/bin/sync-server
docker compose run --build --rm plugin    # → ./dist/plugin/ (seven flat files)

```

The complete build produces the following files.

```text
dist/
├── bin/
│   └── sync-server           # stripped, LTO'd release binary
└── plugin/
    ├── main.js
    ├── manifest.json
    ├── styles.css
    ├── sync_core.js
    ├── sync_core_bg.wasm
    ├── sync_core_simd.js
    └── sync_core_simd_bg.wasm
```

Use this when you want to drop the binary onto a VPS with systemd, or copy the plugin files into an Obsidian vault manually.

### Option 2 — ready-to-run container image

```sh
docker compose build server       # → image obsetync/server:local
```

Use this when you want to run the server via `docker compose up`. See [Run the server](#run-the-server).

Published images are available from GitHub Container Registry. For upgrades select a matching version or digest from the release. The following commands track the latest published builds.

```sh
docker pull ghcr.io/savemech/obsetync:latest         # Docker-built (standard)
docker pull ghcr.io/savemech/obsetync-nix:latest     # Nix-built (hermetic)
```

### Everything at once

```sh
docker compose --profile tools build    # all images + toolchain
just build                              # image AND artifacts
```

### Option 3 — hermetic build with Nix

The Nix flake pins the toolchain and dependencies. Reproducing an artifact also requires the same source revision, build parameters and target platform. Use it if you have [Nix installed](https://nixos.org/download) with flakes enabled.

```sh
# Everything pinned via flake.lock — Rust toolchain, nixpkgs, build inputs.
nix build .#server           # -> ./result/bin/sync-server
nix build .#wasm             # -> ./result/  (scalar + SIMD wasm-bindgen output)
nix build .#plugin           # -> ./result/  (the same seven flat plugin files)

nix flake check              # workspace tests and builds for the current system
nix develop                  # shell with the exact toolchain
nix run .#server -- init --data-dir ./data   # once, on a new data directory
nix run .#server -- run --data-dir ./data --bind-address 127.0.0.1
```

Nix pins `npmDepsHash` in `flake.nix`. After an intentional change to `plugin/package-lock.json`, verify the dependency changes, update the hash if needed and rebuild.

### Option 4 — Nix-built Docker image (hermetic + ready-to-run)

Nix compiles the binary and builds the OCI image itself without a Dockerfile. The image carries the source commit and version, and can be loaded into Docker or Podman on the matching target architecture.

```sh
just build-nix-image         # runs both steps below:
# nix build .#dockerImage    # -> ./result (OCI tarball)
# docker load < result       # -> image obsetync-server:nix

# Choose an unused volume name; Docker reuses a volume if its name already exists.
# Never initialize an existing server's data.
docker volume create obsetync-nix-data
docker run --rm -v obsetync-nix-data:/data obsetync-server:nix init --data-dir /data
docker run --rm -v obsetync-nix-data:/data -p 127.0.0.1:27182:27182 -p 127.0.0.1:27183:27183 \
    obsetync-server:nix run --data-dir /data --admin-bind-address 0.0.0.0 \
    --allow-remote-admin --admin-origin http://127.0.0.1:27183

# For Compose, select the image with OBSETYNC_SERVER_IMAGE=obsetync-server:nix.
```

The Nix image runs as UID/GID `65534:65534`. A fresh named volume inherits its `/data` ownership. For a bind mount, prepare a directory writable by that mapped UID before `init`. Rootless Docker and user namespaces change the host-side mapping. The Dockerfile image runs as root by default; Compose drops all capabilities. Credential directories are `0700` and key files `0600`, so an existing bind mount owned by one image's UID may be inaccessible to the other. Preserve ownership and permissions. Never make secrets world-readable or reinitialize existing data to fix access.

The image uses a fixed creation timestamp. Its digest depends on source, lockfile, build identity and target platform.

## Development

```sh
# Interactive dev shell — source mounted at /build, full toolchain available.
docker compose run --rm dev

# Run the Rust test suite across the workspace.
docker compose run --rm test
```

Run `just dev` or `just test` for the equivalent Compose commands. Run `just e2e` separately for the [isolated conflict suite](docs/conflict-resolution.md#9-running-the-verification-suite). This needs a local Docker socket, host Cargo and curl.

The dev container has Rust, Node, wasm-pack, Binaryen, cargo-watch, and `just` pre-installed. Docker and CI share the checksum-pinned WASM tool installer. Cargo registry, Git and target caches are bind-mounted from `./data/cache/`.

## Maintenance

### Back up and rehearse a restore

1. Stop the server and every other writer. Copy the **complete** data directory to separate protected storage, preserving ownership and permissions. Include keys, registrations, roots, objects and recovery state. Encrypt and restrict the backup because it contains credentials. `init` is not a restore.
2. Keep the original backup unchanged. Run the updated CLI's [offline inspection](#inspect-an-isolated-backup) on a separate read-only copy.
3. Rehearse the restore on a separate writable duplicate with the server version that made the backup. Keep the instance isolated and other devices offline. Verify the public key, current vaults, history and representative file contents. Review device revocations and outstanding registrations because an older backup can restore old authorization state.
4. Before an actual restore, stop writers and preserve the current server data and unsynced client vaults separately. Restore the complete verified copy as a unit with the appropriate owner. Do not mix individual directories. Recheck the isolated result and reconnect one backed-up client first.

Before a version change, keep a tested server-version/data backup pair and check compatibility on a copy. Rolling back an image or binary alone does not roll back data migrations. If an older version cannot read the new data, keep the newer data aside and restore the matching pair instead. The personal `just ship` helper can automatically restore an older image and Compose file after a failed health check; it does **not** restore the data directory. Avoid that automatic path when compatibility has not been established. See the [operations audit](docs/audit-1.13.1/operations.md) for boundaries and recovery checks.

### Review a previous vault version

In the admin UI, open the vault, choose **Review rollback** beside a saved
version, and inspect the target and changes before **Confirm rollback**. The
comparison omits metadata-only changes. Renames appear as removal and addition.
If the current version changes, review again. This changes the server snapshot
and can affect every connected device. Pending local edits can reappear. Back up
first. The adjacent **export** downloads files from one version. A full backup also needs server identity, registrations and history.

In the plugin, **History and repair → Load history → Review changes** also
precedes a separate **Restore entire vault** action. To recover one note, open
its history or find deleted files in Activity and restore a separate copy. The preview supports Markdown and text up to 64 KiB.

### Inspect an isolated backup

Stop writes and make a separate, consistent copy of the complete data directory.
Mount that copy read-only (or with `noatime` if timestamp preservation matters).
Use the updated CLI below without starting the service. The published 1.13.1
binary lacks `inspect-backup`. For a 1.13.1 backup, inspect with the updated
CLI and rehearse startup separately with 1.13.1 on a writable duplicate.

```sh
sync-server inspect-backup --data-dir /path/to/isolated-backup > /path/outside-backup/inspection.jsonl
```

This never deletes, repairs, starts the writer or changes the source files.
The input must be an absolute path without symlink or dot components. Put the report outside the inspected copy. It lists storage-file paths, owner UID where
available, size and modification age. Treat the report as sensitive.

Inspection requires a readable, valid `config.json` (up to 1 MiB) and a readable
32-byte `server/box.key`. It checks current and historical roots in the vaults
present, known parent and receipt references, tree structure and referenced file
bytes. A failed check returns a nonzero exit. Discard partial reports. Inspection
refuses symlinks, unsettled legacy writer journals and receipt conflict references
it cannot yet inspect.

The check has limits (one million inventory items and packed records, 4,096 roots
and 32 MiB root metadata per vault, 100,000 files and 32 MiB index reads per
root, 8 MiB per manifest). Larger backups require another verification method.
Verify the expected server identity, vault list and device registrations separately.
Inspection cannot establish freshness, consistent capture, writer isolation,
CRDT log integrity, full semantics of unreferenced objects or successful startup.
File reads can update atime unless the copy is read-only or noatime.
Do not use the report as a deletion plan or as proof that a backup can be restored.

If the binary is only available in the Nix OCI image, its mapped UID must be
able to read the isolated copy. Direct the report outside the copy:

```sh
docker run --rm --mount "type=bind,src=/absolute/path/to/isolated-backup,dst=/backup,readonly" \
    obsetync-server:nix inspect-backup --data-dir /backup > /path/outside-backup/inspection.jsonl
```

### Preview a vault reset

Run `just clean-server` to print the local target. It makes no changes by default.
Reset erases all vaults on that server, including roots, publication receipts,
packed and loose objects, writer recovery state and CRDT logs. It preserves keys,
configuration, device registrations and transport replay windows. Keep every
client offline. Use the updated CLI only. The published 1.13.1
`clear-vault-data` command requires neither a backup nor confirmation.

1. Stop the server with `docker compose stop server` and stop all other writers.
   Keep the container for inspection. `just down` removes it. Copy the complete
   data directory outside the checkout, then rehearse the restore on a separate
   writable duplicate. Verify the files there and keep the original backup unchanged.
2. Check the absolute path in the preview. Verify the actual Compose project
   separately. The preview shows a `<project>` placeholder and makes no Docker
   calls. The helper requires the stock `obsetync-server` container, a single
   writable `./data:/data` bind from this checkout and at most a `/tmp` tmpfs.
   It checks the container through the local Docker socket before stopping it.
   Use Node.js and an image containing the updated server CLI.
3. For a deliberate reset, set `OBSETYNC_PROJECT` and `OBSETYNC_BACKUP`.
   Replace `<project>` in the preview with the verified name and pass the
   resulting target as one quoted argument to `just clean-server`.
   Confirmation is never loaded from environment files.

The helper inspects the backup read-only, stops the server and checks the
backup again under an exclusive writer lock. The CLI requires `--backup-dir`
and `--confirm-clear` matching the exact absolute `--data-dir`. It checks server
identity and compares every file in the directories to be erased. On Unix,
a shared inode also prevents the reset. Older binaries and external tools
cannot be assumed to respect this lock. Stop them manually. Failure after stop
leaves the service stopped. If removal itself fails, restore a complete copy
before restarting. Never combine partial directories.

After a reset or restore from an older backup, a client whose publication
sequence is ahead of the server's will stop before publishing. Preserve both
sides and the pending work. Do not reset counters. Before resuming the old
vault, restore a matching server and data backup and verify the publication
state with one backed-up client in isolation.

**Reconcile with server** can upload missing objects still present locally for
an existing snapshot. It cannot publish a root or restore receipts or history.

`just e2e` builds a project-specific image and uses a fresh Compose project and volume. It removes only its own project, volume and image tag. `OBSETYNC_E2E_KEEP=1` retains them for debugging. `just e2e-down` previews removal
of the separate shared `obsetync-e2e` stack and requires explicit confirmation.
The broad `clean-cache` and `nuke` recipes are disabled to protect unrelated builds.

## Troubleshooting

**Interrupted move.** Close Obsidian and copy the entire vault, including hidden files, to
separate protected storage. Compare the original with `.trash` and
`.obsidian/plugins/obsetync/pending-removal-v1/` on the copy. A `.pending` file may
be the only remaining copy of a note. Treat paths in JSON as untrusted hints.
Keep every distinct version. If anything is missing or unreadable, stop and get
help. Once every item is accounted for, archive the staging directory outside
the vault with Obsidian closed, retain the original backup, then reopen and check
sync. [Recovery steps and account changes (Russian)](docs/after-audit/recovery.md).

**Server content is missing after sync.** Matching roots alone cannot detect later storage loss. For an existing snapshot, use [Reconcile with server](#reconcile-with-server) to check and repair content from local files.

**`ERR_SSL_PROTOCOL_ERROR` from the plugin** — check the certificate and the HTTPS reverse proxy address. The direct sync port serves HTTP. The plugin's encrypted envelope starts inside that connection.

**WASM initialization fails.** Startup stops if neither bundled module can load. Open **Support and diagnostics → View summary → Show local details** to check the build. Review the private details before sharing them.

**Obsidian closes during an iPad sync.** Keep the journal. Open **Settings → ObsetyNC → Support and diagnostics → View summary → Show local details**. **Previous interruption** records the last checkpoint. It cannot determine why the process stopped. Local details may include private information. Resume with **Sync now** after checking Activity. Large downloads can reuse verified staged data.

**An attachment cannot be read on mobile.** The client can use bounded range reads on supported hosts. The whole-file fallback refuses files over 128 MiB and the active memory budget can defer smaller files. If the file cannot be verified on the device, keep a separate copy and upload it from a desktop.

**The file count or rebuild limit stops sync.** Keep the local files, plugin directory and pending journal. Check the counts and reported limit in Activity. The client can rebuild at most 65,536 entries with at most 32 MiB of serialized input. Long paths can reach the byte limit sooner. See [tree limits](docs/c4-3-wasm.md#exported-operations-and-bounded-tree-work) and the [recovery guide](docs/after-audit/recovery.md) before changing any data.

**Admin Vaults says `Empty` for a vault that should have data** — no current root was found. Preserve the server data and client vaults, then check the selected server, vault ID and history before retrying. `Read error` means the server could not read the current state. Treat that separately from an empty vault. The dashboard measures object storage only on request under **Storage and maintenance**.

**`[pull] getDiff failed: 404`.** The vault may have no current root yet. This can occur before its first successful publication. For an existing vault, verify the sync URL and vault ID, then inspect server logs and permissions for `vaults/<id>/current`, the authoritative root and publication-receipt file.

**Inspect server logs.** On the Compose host, follow root publications, diff requests and authentication errors. Restarting at [debug level](#logging) may be necessary to see individual requests. Keep device identifiers and paths private.

```sh
docker compose logs -f server 2>&1 | grep -Ei 'put_root|post_diff|unauthorized'
```

To find a device, substitute the first 12 hexadecimal characters of its ID.

```sh
docker compose logs server 2>&1 | grep -F 'device=0123456789ab'
```

## Using `just`

[`just`](https://github.com/casey/just) reads the `justfile` at the repo root and exposes each workflow as a short command. Basic recipes wrap Compose. The optional `ship` recipe coordinates release builds, verification and rollback across Docker, Nix and SSH.

**Install**

```sh
brew install just                  # macOS
cargo install just --locked        # Linux / Windows / anywhere with Rust
```

**Core flags**

```sh
just                       # same as `just --list` — show every recipe
just --list                # list recipes with their doc comments
just --show build-plugin   # show a recipe without running it
just --dry-run build       # preview the commands for a build
just --summary             # one-line list of recipe names
just --choose              # interactive picker (requires fzf)
```

**Common recipes**

| `just` recipe        | Command or workflow                                       |
|----------------------|------------------------------------------------------------|
| `just build`         | `docker compose build server` + `run --build --rm binary` + `run --build --rm plugin` |
| `just build-image`   | `docker compose build server`                              |
| `just build-artifacts`| `docker compose run --build --rm binary` + `docker compose run --build --rm plugin` |
| `just build-binary`  | `docker compose run --build --rm binary`                   |
| `just build-plugin`  | `docker compose run --build --rm plugin`                   |
| `just build-dev`     | `docker compose --profile tools build dev`                 |
| `just init`          | `docker compose run --rm server init --data-dir /data`     |
| `just up`            | `docker compose up -d server`                              |
| `just down`          | `docker compose down`                                      |
| `just logs`          | `docker compose logs -f server`                            |
| `just restart`       | `docker compose restart server`                            |
| `just shell`         | `docker compose exec server sh`                            |
| `just dev`           | `docker compose run --rm dev`                              |
| `just test`          | `docker compose run --rm test`                             |
| `just ship`          | *(personal: strict release build + server deploy with image-only rollback + local plugin install)* |
| `just clean-server`  | Preview a reset and show target-specific confirmation instructions |
| `just e2e`           | Run the isolated Compose suite and clean up its temporary project |
| `just clean-cache` and `just nuke` | Disabled |

**Environment overrides.** The justfile loads `.env` when present. Use [the example](.env.example) to configure new installations. Preserve existing settings, especially the sync port binding.

### `just ship` — personal deploy helper

Requires a clean Git commit and builds both the plugin and hermetic Nix server image with its exact version and commit identity. It validates both destinations before changing either one, deploys and health-checks the server first, and installs the plugin last. The remote deploy keeps the previous Compose file and image in `/backup/obsetync-deploy/` and automatically rolls back if the new container does not become healthy or does not use the expected image.

That automatic rollback does not restore server data. Rehearse compatibility and a complete data restore before using it across a possible storage-format change.

Set the three vars in `.env` (gitignored):

```
OBSETYNC_SERVER=user@host        # ssh target
OBSETYNC_DEST=/opt/obsetync      # where docker-compose.yml + data/ live on the remote
OBSETYNC_VAULT=/path/to/vault/.obsidian/plugins/obsetync
```

Then `just ship` does:

1. Prove a clean release commit and consistent version declarations.
2. Build and verify the plugin and Nix OCI image before changing either destination.
3. Upload the image, staged Compose file, and remote deploy helper.
4. Save the previous server image and Compose file under `/backup/obsetync-deploy/`.
5. Start the commit-qualified image, wait for container health, and verify its image ID. Roll back on failure.
6. Replace individual plugin artifacts, with `main.js` installed last. Disable the plugin and close Obsidian before shipping. Reopen it and verify the installed version afterwards.

For a new local server, use [the Compose setup](#new-server-with-docker-compose). The `ship` recipe is optional.

## License

ObsetyNC's own source code is licensed under the **[PolyForm Noncommercial License 1.0.0](LICENSE)**.

- **Free for any noncommercial use** — personal vaults, hobby projects, study, and use by charitable, educational, or government organizations. You may run it, modify it, and redistribute it for noncommercial purposes.
- **Commercial use is reserved to the author.** Using ObsetyNC for a commercial purpose requires a separate commercial license. Contact **Anton Strukov (Savemech)** — savemech@gmail.com.

The plugin and server bundle third-party open-source components under their own permissive licenses (MIT / Apache-2.0 / ISC / BSD / 0BSD); see **[THIRD-PARTY-LICENSES.md](THIRD-PARTY-LICENSES.md)**. There are no ads and no in-app payments — the plugin is free to use noncommercially and requires only a server you host yourself.
