# ObsetyNC

[![CI](https://github.com/Savemech/obsetync/actions/workflows/ci.yml/badge.svg)](https://github.com/Savemech/obsetync/actions/workflows/ci.yml)

Self-hosted sync for [Obsidian](https://obsidian.md) vaults with an authenticated, encrypted client/server transport.

Your notes stay on your infrastructure. Desktop and iOS sync through your own server — no third-party cloud, no vendor lock-in.

## What’s new in ObsetyNC 2.0.0

**Open the note you need while the rest of your vault downloads.** On a phone or tablet, approve the first sync, then choose **Show sync activity → Browse incoming files**. Search by name or folder and tap a note. ObsetyNC downloads it at the next safe opportunity, verifies it and opens the local copy for editing. There are no empty placeholders. Obsidian’s regular file browser, links and full-text search still use local files.

**Spend less time waiting on writes.** In a six-minute iPad sync, downloading took under three seconds while local writes took almost five minutes. The iOS client now measures time per verified file and adjusts batch size and concurrent writes within the existing memory limits. Desktop keeps its own performance settings.

**Do less work when nothing has changed.** Returning to Obsidian schedules one catch-up. Unchanged mobile checks avoid rewriting sync state, and failed requests share a retry schedule while offline. Local edits stay in the journal until the server confirms them.

**See what’s safe to change.** A connected device can still have unsent edits. Sync status now distinguishes connection from confirmed sync. You can review first sync, bulk changes and rollbacks before they affect files. If the server version changes after review, the rollback stops.

**Before upgrading**, [back up the server and each local vault](#back-up-and-rehearse-a-restore), including plugin state. Update the server first. Existing registrations carry over. New registrations require the 2.0.0 server.

See the [mobile changes and measurements](docs/after-audit/mobile-2.0.0.md), [implementation report](docs/after-audit/README.md) and [recovery guide](docs/after-audit/recovery.md) in Russian.

## Features

- **Self-hosted** — the only server involved is yours
- **Cross-platform** — desktop (Windows, macOS, Linux) and iOS
- **Content-addressed storage** — blake3-hashed blobs, automatic deduplication
- **Incremental sync** — FastCDC chunking means a small edit to a 200 MB binary usually uploads about one content-defined chunk, not the whole file
- **Merkle tree index** — compare subtree hashes and reuse cached roots on reconnect
- **Application-layer encrypted transport** — X25519 ECDH + HKDF-SHA256 + AES-256-GCM protect enrolled sync requests. Use HTTPS for enrollment and on untrusted networks. The server's long-term key is pinned at enrollment; each plugin channel combines it with a rotating memory-only server key, and the bearer stays inside the AEAD envelope. Full protocol at [`docs/transport.md`](docs/transport.md)
- **Three-way merge** — server reconciles concurrent edits; conflicts preserved as copies instead of clobbered

## Architecture

| Piece              | Language      | Role                                                            |
|--------------------|---------------|-----------------------------------------------------------------|
| `sync-server`      | Rust (axum)   | HTTP endpoint, content store, Merkle tree merge/diff            |
| `sync-core`        | Rust + WASM   | Hashing, FastCDC chunker, tree operations, wire (flatbuffers)   |
| `plugin/`          | TypeScript    | Obsidian plugin — orchestrates scan/hash/push/pull through WASM |
| `sync-schema`      | flatbuffers   | On-wire format for tree nodes                                   |

The plugin runs WASM in the Obsidian renderer. Blake3 hashing, FastCDC chunking, and tree operations happen in WASM; the TypeScript side handles I/O, HTTP, the Obsidian API, and X25519 ECDH via [`@noble/curves`](https://github.com/paulmillr/noble-curves). Desktop hashing uses a bounded pool of up to four workers, each opening its file directly and running an independent SIMD-WASM instance; only hash/manifest metadata crosses back to the renderer. Feeds adapt between 64 KiB and 1 MiB. Authenticated bulk HTTP collapses checks, uploads, and downloads into strict ordered binary packs capped at 256 objects and 8 MiB on desktop or 2 MiB on mobile; old peers and objects above the per-record cap keep using the stable single-object API. New peers can carry those same packs over a separately sealed, credit-bounded WebSocket data lane with multiplexed request IDs; realtime notifications stay on their own socket, and every interrupted RPC falls back to bulk HTTP/content-address checks without re-enrollment. A bounded dedicated server writer commits each accepted object group to an append-only segment with one `fdatasync`. Sealed segments use sorted checksummed sidecar indexes, while startup verifies only the bounded active tail. Reads recheck CRC32C and BLAKE3, corruption is hidden for repair, and a resumable background importer removes a loose copy only after a verified durable pack read. Obsidian's mobile adapter has no ranged reads, so large local uploads require one whole-file JS buffer (capped at 128 MiB to fail visibly instead of inviting an iOS Jetsam restart); large downloads/restores are staged and verified one chunk at a time.

## Prerequisites

Just **Docker** with the Compose plugin. No Rust, no Node.js, no `wasm-pack` on your host — every build runs inside a container.

Optionally install [`just`](https://github.com/casey/just) for shorter commands (see [Using `just`](#using-just) below). The justfile also reads release identity using host Node.js and Git. `just e2e` runs host Cargo and needs Rust and curl; release deployment also uses Nix and identity checks.

## Build

Choose artifacts or a runnable image, built with Docker or Nix:

### Option 1 — clean artifacts (bare-metal / manual install)

Extract the server binary + plugin files to `./dist/`:

```sh
docker compose run --build --rm binary    # → ./dist/bin/sync-server
docker compose run --build --rm plugin    # → ./dist/plugin/ (seven flat files)

# or in one step:
just build-artifacts
```

Result:

```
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
# or:
just build-image
```

Use this when you want to run the server via `docker compose up`. See [Run the server](#run-the-server).

Pre-built images are published on GitHub Container Registry on every tagged release:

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

nix flake check              # runs the full cargo test suite
nix develop                  # shell with the exact toolchain
nix run .#server -- init --data-dir ./data   # once, on a new data directory
nix run .#server -- run --data-dir ./data    # run as the same data owner
```

The `npmDepsHash` in `flake.nix` is pinned. If you ever bump `plugin/package-lock.json`, Nix will fail with the new correct hash — paste that into the `npmDepsHash = ...` line and rerun.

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

The Nix image runs as UID/GID `65534:65534`; a fresh named volume inherits its `/data` ownership. For a bind mount, prepare a directory writable by that mapped UID before `init`. Rootless Docker and user namespaces change the host-side mapping. The Dockerfile image runs as root by default; Compose drops all capabilities. Credential directories are `0700` and key files `0600`, so an existing bind mount owned by one image's UID may be inaccessible to the other. Preserve ownership and permissions deliberately; do not make secrets world-readable or reinitialize existing data to fix access.

The image fixes its creation timestamp; source, lockfile, build identity and target platform are all inputs to its digest.

Docker, Nix, and Nix-built Docker images are independent routes to the same functional artifacts. Pick the one that fits your environment.

## Run the server

Use a trusted HTTPS reverse proxy for remote enrollment. The native listeners
use HTTP. The one-time code and credentials travel before the sealed sync
channel exists. Keep them off untrusted networks. Enrolled clients keep using
their existing credentials and sealed sync protocol.

**Restrict the HTTP listener as well.** By default the native server listens
on `0.0.0.0:27182` and Compose retains Docker's default host binding, usually
all interfaces. A proxy alone leaves this port reachable. To serve only through
a proxy on the same host, before starting the server:

1. For a native binary, use `sync-server run --data-dir /absolute/path/to/data --bind-address 127.0.0.1`.
   For Compose, set `OBSETYNC_SYNC_HOST_IP=127.0.0.1` in the project's `.env`
   **on the server host**. Keep this setting for subsequent updates.
2. On the Compose host, check `docker compose config` privately. Both published
   ports must have `host_ip: 127.0.0.1`. Apply the configuration with
   `docker compose up -d server` after initialization. A restart alone does
   not apply port changes. Verify `docker compose port server 27182` and
   `docker compose port server 27183`.
3. Restrict peer containers and host firewall access. See Docker's
   [port publishing caveats](https://docs.docker.com/engine/network/port-publishing/),
   especially for Engine versions before 28.0.0. Before changing an existing
   LAN setup, preserve unsent work and plan each client's move to the HTTPS
   URL. Enrolled settings are locked. Reconnecting under **Device and connection**
   requires a fresh code for the same server key and vault.

The admin listener requires authentication even on loopback. Compose binds its
host port to `127.0.0.1`. By default, the first server start creates
`data/server/admin-password` with owner-only permissions. Use username `admin`
and that password. Never share the file or put its contents in logs.

`OBSETYNC_ADMIN_PASSWORD` in the server process environment overrides the
file. It must be 16–256 UTF-8 bytes without control characters or a colon.
The supplied Compose file does not forward it. Prefer the generated file
unless you can protect a separate deployment override.

For remote administration use an SSH tunnel or a trusted HTTPS reverse proxy
and set an exact admin origin. Binding the admin listener beyond loopback
requires `--allow-remote-admin` and `--admin-origin`. Keep the native HTTP
listener restricted to the local host or trusted proxy. A plain HTTP admin
origin must use loopback. Browser writes must come from the configured origin.

State lives on the host at `./data/`; `./data/server/` contains the server identity and short-lived connection tickets. Stop the server before taking a filesystem backup of the complete data directory. The production Compose service uses a bind mount.

On Unix, `init` and server startup set `server/`, `server/ws-tickets/`, `devices/`, `devices/tokens/` and `enrollments/` to owner-only access (0700), including existing installations. Run the server as the owner of these directories and preserve that ownership when restoring a backup. Symlinked credential directories are rejected before startup; keys and registrations are preserved. Windows directory access remains controlled by host ACLs.

```sh
# First-time: create the X25519 box keypair + directory layout in ./data/.
docker compose run --rm server init --data-dir /data

# Start / stop / logs / restart.
docker compose up -d
docker compose down
docker compose logs -f
docker compose restart

# Shell in the Dockerfile image (the Nix image has no shell).
docker compose exec server sh
```

`just` shortcuts: `just init`, `just up`, `just down`, `just logs`, `just restart`, `just shell`.

After `init`, the base64 of the server's public box key is printed to stdout and stored at `data/server/box.pub`. Clients learn it automatically during enrollment — no manual copy needed.

### Logging

Structured tracing via the standard `RUST_LOG` env var. The container default is `sync_server=debug,warn` so you get per-request detail out of the box. Quieter:

```sh
RUST_LOG=sync_server=info docker compose up -d
```

Keys in logs: `device`, `vault`, `method`, `path`, `in_body`, `out_body`, `elapsed_ms` for each request; `put_root: first push accepted / fast-forward accepted / merged divergent roots` for tree updates; enrollment / revocation events at info.

### Host directory layout

Everything is under `./data/` (gitignored):

```
./data/server/box.key     X25519 private key (mode 0600)
./data/server/box.pub     X25519 public key (base64, operator-inspectable)
./data/devices/           enrolled devices + bearer-token index
./data/enrollments/       pending enrollment codes (10-minute TTL)
./data/vaults/            per-vault root pointers and root history
./data/objects-v1/        primary packed objects and checksummed segment indexes
./data/index/             legacy loose Merkle tree chunks (imported into packs)
./data/content/           legacy loose blobs, manifests and chunks (imported into packs)
./data/storage-writer/    legacy acknowledged groups and migration state
./data/crdt/              legacy live-edit logs, if present
./data/config.json        initialization metadata (legacy fields remain readable)
./data/cache/cargo-*/     dev shell: cargo dep cache (optional, speeds up rebuilds)
./data/cache/target/      dev shell: incremental compile cache (optional)
./dist/bin/sync-server    extracted binary (from `docker compose run --build --rm binary`)
./dist/plugin/            extracted plugin files (from `docker compose run --build --rm plugin`)
```

Build caches and extracted artifacts can be regenerated. Server keys, device registrations, roots and stored content require a backup; `init` cannot recover them. For an intentional vault reset that preserves identity and enrollment, see [Maintenance](#maintenance).

`--data-dir` selects the storage directory, and `--sync-port` / `--admin-port`
override the default ports. `--admin-bind-address` defaults to loopback;
non-loopback requires the explicit authenticated mode above. Old port and
password fields in `config.json` remain ignored.

The server exposes two ports on the host:

- **27182** — sync API. Use HTTPS for enrollment, even when later sync uses an AEAD envelope.
- **27183** — admin UI. Access defaults to loopback with Basic authentication.

## Installing the plugin in Obsidian

Pick whichever suits your platform:

### A. Community plugins (once approved)

Once ObsetyNC is accepted into the Obsidian Community Plugins directory:

1. In Obsidian, open **Settings → Community plugins** and disable Restricted Mode if it's on.
2. **Browse**, search for *ObsetyNC*, click **Install**, then **Enable**.

Obsidian keeps it up to date automatically. Until the directory listing lands, use BRAT or a manual install below.

### B. BRAT (works today on desktop and iOS)

[BRAT](https://github.com/TfTHacker/obsidian42-brat) ("Beta Reviewers Auto-update Tester") is a community plugin that installs and auto-updates plugins directly from GitHub releases.

1. In Obsidian, open **Settings → Community plugins** and disable Restricted Mode if it's on.
2. **Browse**, search for *BRAT*, install it, and enable it.
3. Open **BRAT** settings → **Add Beta plugin** → paste `Savemech/obsetync` and confirm.
4. BRAT installs the plugin from our latest GitHub release into your vault; the production bundle embeds its WASM modules.
5. Back in **Community plugins**, enable *ObsetyNC*.

BRAT can auto-update subsequent releases. Keep backups and check compatibility
before updating. See [Updating and rolling back](#updating-and-rolling-back).

### C. Manual install (no BRAT, fully offline after first download)

1. Go to the [Releases page](https://github.com/Savemech/obsetync/releases/latest) and download `obsetync-<version>.zip`.
2. Unzip it — you'll see an `obsetync/` folder containing `main.js`, `manifest.json`, `styles.css`, and scalar (`sync_core*`) plus SIMD (`sync_core_simd*`) WASM artifacts. ObsetyNC validates SIMD at runtime and automatically falls back to scalar on older WebViews.
3. For a new installation, drop that `obsetync/` folder into `<your-vault>/.obsidian/plugins/`. If it already exists, follow [Updating and rolling back](#updating-and-rolling-back) instead.
4. In Obsidian, **Settings → Community plugins** → disable Restricted Mode → refresh the list → enable *ObsetyNC*.

On **iPhone and iPad**, use the matching Obsidian vault under **On My iPhone**
or **On My iPad** for a local vault. If your file manager hides `.obsidian`,
use the supported in-app installer above when the matching release is available.
Check the vault location before copying anything. Moving or replacing the vault
is unnecessary for a plugin update.

### After install (any path): enroll the device

1. On the server host or through the configured tunnel, open `http://127.0.0.1:27183/admin`, sign in as `admin` and select **+ Add Device**. Enter the device name and select **Create enrollment code**. The code expires in 10 minutes.
2. In Obsidian, enter the HTTPS **Server URL**, **Vault ID**, exact **Device Name**, and **Enrollment Code**. Select **Connect**. Use the same vault ID on each device.
3. Under **Review first sync**, open **Verify the server key** and compare it with the operator's public key, obtained independently with `sync-server show-box-pub --data-dir <DATA_DIR>`. Then choose **Check vault**, review counts and ignore rules, and back up existing local documents. Only **Start first sync** enables file synchronization. Closing or restarting preserves the pause; a changed server version or local count requires another check.

Repeat on each desktop + phone + tablet you want in the sync.

### First sync on a phone or tablet

Keep Obsidian open during the initial download. To use one file before
the rest arrive, follow these steps after approving **Start first sync**.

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

For a quick read, open **Show sync activity** or stay in the plugin settings.
If **Preview** appears,
expand it to read the newest eligible Markdown note from the reviewed snapshot.
This is temporary, read-only text. Wait for the local file before editing.
The plugin skips the preview if it cannot check the full list, the local path
or the server version. The limit is 64 KiB. Download priority still orders
files within a batch.

During the first sync on iPhone and iPad, the plugin measures time per verified
file. It can try smaller batches or fewer simultaneous writes. It keeps a
change only if it helps, then checks again after 384 more verified files.
**iOS first pull** in Debug info shows the last measured batch, the slowest
stage and the decision. There is no setting to tune.

Returning to Obsidian schedules one catch-up cycle. A busy client keeps that
request until it can run. In settings, **Checked for changes this session**
shows the last quick check of a matching server version. **Confirmed on**
uses the saved sync record, which can be older.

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

Keep the existing registration when upgrading. New enrollment with
2.0.0 requires the updated server. The server from tag 1.13.1 lacks the
enrollment endpoint used by this plugin.

Stop the server and other writers,
and back up the complete server data and every local vault, including hidden
`.obsidian` files and unsynced work. Check version compatibility on isolated
copies, then update and verify the server before updating clients. Existing
registrations continue to work. Older clients cannot claim new codes or
request a rollback without a reviewed current version. A healthy server
process alone does not establish data-format compatibility.

**Manual plugin update**

1. Disable ObsetyNC and close Obsidian. Preserve the existing `obsetync/` directory with its settings, journal, sync base and recovery state.
2. From one verified release, replace only `styles.css`, `sync_core.js`, `sync_core_bg.wasm`, `sync_core_simd.js`, `sync_core_simd_bg.wasm`, `manifest.json` and finally `main.js`. Leave all other files and directories in place.
3. Reopen Obsidian, enable the plugin and check Sync activity. If an install was interrupted, preserve the directory and journal and verify all seven artifacts on a copy before retrying.

Restoring the old server image leaves the data directory as it is. See [Maintenance](#maintenance).
The plugin has a separate, explicit compatibility handoff for **1.11.3** only.
Before replacing plugin files, use the command **Prepare compatibility handoff
to 1.11.3** and follow its confirmation. An interrupted handoff needs the
separate **Resume compatibility handoff to 1.11.3** command. Re-upgrading uses
**Import work from 1.11.3**. The [legacy downgrade guide](docs/legacy-downgrade-adr.md)
describes the prerequisites and retained archives. Do not assume a simple
plugin-file replacement safely downgrades local state or works for other versions.

## Authentication & transport

Sync traffic is sealed inside an **AEAD envelope** carried in plain HTTP bodies: X25519 ECDH + HKDF-SHA256 + AES-256-GCM. Enrollment requires a trusted HTTPS connection on untrusted networks. Clients pin the server's long-term X25519 public key at enrollment (`data/server/box.pub`, base64). Each plugin session generates a fresh ephemeral X25519 keypair; each request carries its own 12-byte nonce + AAD-bound HTTP method and path.

Enrolled sync requests carry the **bearer token** inside the encrypted envelope.
Revocation takes effect at the server. Protect the vault's local plugin settings and
backups as credentials. The server reads note contents to merge changes.
Use the isolated [hybrid TLS pilot](docs/tls-pilot.md) to test a certificate-verified
HTTPS and WSS gateway before evaluating it on your devices.

**Full protocol specification**: [`docs/transport.md`](docs/transport.md) — byte-level wire format, key schedule, threat model, code map, and a worked example of a request/response round-trip.

## Reconcile with server

Use this to repair objects for an existing snapshot. If the vault was reset or
publication receipts are missing, [check the backup and publication state](#preview-a-vault-reset)
before reconnecting any clients.

The client keeps its last synchronized file states in `sync-base.store-v1/` under the plugin directory; older `sync-base.json` files are migration inputs. If server storage is wiped, partially restored, or corrupted, those local records no longer prove that the content still exists remotely. **Settings → ObsetyNC → History and repair → Reconcile with server** checks Merkle index nodes, small blobs, and large-file manifests in bounded batches; malformed manifests or missing referenced chunks are treated as absent, then local bytes are re-chunked and only missing/corrupt content is uploaded. The parity path transfers metadata only. **Sync Now** also reconciles content when it can start a sync cycle.

## Optional: sync your `.obsidian/` folder

Under **What to sync**, the optional **Sync Obsidian config (.obsidian/)** toggle
includes themes, hotkeys and other plugin data. It is off by default: that data
can include credentials and large caches. ObsetyNC's own state and local trash
remain private and are excluded, so enabling it does not make devices identical.
Review **Ignore patterns** and use the same rules on each device; excluded files
stay on disk. Reload the plugin after changing the toggle or rules.

## Server data layout

```
<data dir>/
├── server/
│   ├── box.key     X25519 private key (mode 0600) — the server's long-term identity
│   └── box.pub     X25519 public key (base64) — safe to display; clients pin it
├── devices/        enrolled devices + bearer-token index
├── enrollments/    pending enrollment codes (10-minute TTL)
├── vaults/         per-vault root pointers and root history
├── objects-v1/
│   └── segments/   primary .pack objects and sealed .idx indexes
├── storage-writer/ legacy group journal and migration state
├── index/          legacy loose Merkle tree chunks
├── content/        legacy loose content-addressed storage
│   ├── manifests/  per-file chunk manifests
│   └── chunks/     FastCDC chunks
├── crdt/           legacy live-edit logs, if present
└── config.json     initialization metadata
```

The writer stores new blobs, manifests, content chunks and Merkle index chunks in packs. Small files are whole blobs; larger files use FastCDC chunks and a manifest of hashes and offsets. Loose objects and the old writer journal remain recovery sources until migrated. All storage is content-addressed — identical files across multiple paths share content. Ordinary wire-v2 traffic has window-bounded forward secrecy from the rotating in-memory server key: after the applicable current/previous slot is gone, theft of `box.key` alone cannot open that captured traffic. Bootstrap traffic and the other limits are spelled out in [`docs/transport.md`](docs/transport.md).

## Development

```sh
# Interactive dev shell — source mounted at /build, full toolchain available.
docker compose run --rm dev

# Run the Rust test suite across the workspace.
docker compose run --rm test
```

`just` shortcuts: `just dev`, `just test`.

The dev container has Rust, Node, wasm-pack, Binaryen, cargo-watch, and `just` pre-installed. Docker and CI share the checksum-pinned WASM tool installer. Cargo registry, Git and target caches are bind-mounted from `./data/cache/`.

## Maintenance

### Back up and rehearse a restore

1. Stop the server and every other writer. Copy the **complete** data directory to separate protected storage, preserving ownership and permissions; include keys, registrations, roots, objects and recovery state. Encrypt and restrict the backup because it contains credentials. `init` is not a restore.
2. Keep the original backup unchanged. Run the updated CLI's [offline inspection](#inspect-an-isolated-backup) on a separate read-only copy.
3. Rehearse the restore on a separate writable duplicate with the server version that made the backup. Keep the instance isolated and other devices offline. Verify the public key, current vaults, history and representative file contents. Review device revocations and outstanding registrations because an older backup can restore old authorization state.
4. Before an actual restore, stop writers and preserve the current server data and unsynced client vaults separately. Restore the complete verified copy as a unit with the appropriate owner; do not mix individual directories. Recheck the isolated result and reconnect one backed-up client first.

Before a version change, keep a tested server-version/data backup pair and check compatibility on a copy. Rolling back an image or binary alone does not roll back data migrations. If an older version cannot read the new data, keep the newer data aside and restore the matching pair instead. The personal `just ship` helper can automatically restore an older image and Compose file after a failed health check; it does **not** restore the data directory. Avoid that automatic path when compatibility has not been established. See the [operations audit](docs/audit-1.13.1/operations.md) for boundaries and recovery checks.

### Review a previous vault version

In the admin UI, open the vault, choose **Review rollback** beside a saved
version, and inspect the target and changes before **Confirm rollback**. The
comparison omits metadata-only changes; renames appear as removal and addition.
If the current version changes, review again. This changes the server snapshot
and can affect every connected device; pending local edits can reappear. Back up
first. The adjacent **export** downloads files from one version, not a complete
server backup with identity, registrations and history.

In the plugin, **History and repair → Load history → Review changes** also
precedes a separate **Restore entire vault** action. To recover one note, open
its history or find deleted files in Activity and restore a separate copy; the
preview supports Markdown and text up to 64 KiB.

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
The input must be an absolute path without symlink or dot components; put the
report outside the inspected copy. It lists storage-file paths, owner UID where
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

`just e2e` builds a project-specific image and uses a fresh Compose project and volume;
it removes only its own project, volume and image tag. `OBSETYNC_E2E_KEEP=1` retains them for debugging. `just e2e-down` previews removal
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

**"In sync" but server content is missing** — matching root hashes do not prove every stored object survived. For an existing snapshot, use [Reconcile with server](#reconcile-with-server) to check and repair content from local files.

**`ERR_SSL_PROTOCOL_ERROR` from the plugin** — check the certificate and the HTTPS reverse proxy address. The direct sync port serves plain HTTP. Remote HTTP enrollment exposes credentials and requires confirmation for each attempt.

**WASM initialization fails** — startup stops before syncing. The plugin tries bundled SIMD and scalar modules; it never uses incompatible hashing stubs on a real vault. Check the startup error. If support information is available, open **Support and diagnostics → View summary → Show local details** for build verification; review the private details before sharing them.

**Obsidian disappears or restarts during a long iPad sync** — reopen it, then use **Settings → ObsetyNC → Support and diagnostics → View summary → Show local details**. “Previous interruption” reports the last durable phase/file-count/byte checkpoint even when iOS Jetsam killed the renderer before JavaScript could log an exception. Local details may contain private information. Large downloads resume from their verified staging checkpoint; repeated interruption at a local upload above 128 MiB means that file must be uploaded from desktop or excluded.

**`getContent ...: 400` on first sync** — was a real bug in ≤1.1.10 (delta hashes serialized as JSON number arrays instead of hex strings). Upgrade to 1.1.11+ on BOTH the server and every plugin.

**Admin Vaults says `Empty` for a vault that should have data** — no current root was found. Preserve the server data and client vaults, then check the selected server, vault ID and history before retrying. `Read error` means the current state could not be read; do not treat it as empty. The dashboard measures object storage only on request under **Storage and maintenance**.

**`Last error: [pull] getDiff failed: 404`** — the server has no root for this vault yet. This can occur before its first successful publication. If it persists for an existing vault, inspect server logs and permissions for `vaults/<id>/current`, the authoritative root and publication-receipt file.

**Tailing live traffic with structured fields:**

```sh
ssh <server> 'docker logs -f obsetync-server' | grep -E 'put_root|post_diff|unauthorized'
```

**Finding a specific device's activity:**

```sh
ssh <server> 'docker logs obsetync-server' | grep 'device=<first 12 hex chars>'
```

## Using `just`

[`just`](https://github.com/casey/just) reads the `justfile` at the repo root and exposes each workflow as a short command. Basic recipes wrap Compose; `ship` coordinates clean release builds, verification and rollback across Docker, Nix and SSH.

**Install:**

```sh
brew install just                  # macOS
cargo install just --locked        # Linux / Windows / anywhere with Rust
# Ubuntu 24.04+:  apt install just
# Arch:           pacman -S just
```

**Core flags:**

```sh
just                       # same as `just --list` — show every recipe
just --list                # list recipes with their doc comments
just --show <recipe>       # print the body of a recipe without running it
just --dry-run <recipe>    # print the commands a recipe would run, don't run them
just --summary             # one-line list of recipe names
just --evaluate            # print all justfile variables and their values
just --choose              # interactive picker (requires fzf)
```

**Common recipes** and the commands or workflows they run:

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

**Environment overrides.** The justfile loads `.env` if present (`set dotenv-load := true`). Copy `.env.example` to `.env`; `just ship` uses it for the SSH target, remote Compose directory, and local plugin directory.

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
5. Start the commit-qualified image, wait for container health, and verify its image ID; roll back on failure.
6. Replace individual plugin artifacts, with `main.js` installed last. This does not reload an already running plugin; disable it and close Obsidian before shipping, then reopen and verify it afterwards.

Public users: ignore `just ship` — `just build` + `just up` is the full flow.

## License

ObsetyNC's own source code is licensed under the **[PolyForm Noncommercial License 1.0.0](LICENSE)**.

- **Free for any noncommercial use** — personal vaults, hobby projects, study, and use by charitable, educational, or government organizations. You may run it, modify it, and redistribute it for noncommercial purposes.
- **Commercial use is reserved to the author.** Using ObsetyNC for a commercial purpose requires a separate commercial license. Contact **Anton Strukov (Savemech)** — savemech@gmail.com.

The plugin and server bundle third-party open-source components under their own permissive licenses (MIT / Apache-2.0 / ISC / BSD / 0BSD); see **[THIRD-PARTY-LICENSES.md](THIRD-PARTY-LICENSES.md)**. There are no ads and no in-app payments — the plugin is free to use noncommercially and requires only a server you host yourself.
