# Running and maintaining ObsetyNC

[New installation](../README.md#run-the-server) · [Upgrade](../README.md#updating-and-rolling-back) · [Observe sync](#watch-one-device) · [Backup inspection](#inspect-an-isolated-backup) · [Build](#build)

Run these commands from the repository root unless a step changes directories. Review [the Compose file](../docker-compose.yml), [example environment](../.env.example) and any existing host overrides before applying configuration.

## Network access

Native defaults are `0.0.0.0:27182` for device sync and `127.0.0.1:27183` for administration. To restrict native sync to a local proxy, use `sync-server run --data-dir /absolute/path/to/data --bind-address 127.0.0.1`. The optional `--sync-port` and `--admin-port` flags select ports.

Compose publishes the sync port on Docker's default host binding unless `OBSETYNC_SYNC_HOST_IP` is set. For HTTPS termination on the same host, set it to `127.0.0.1` and forward the API plus upgrades for `/api/v1/ws` and `/api/v1/ws-data`. Restrict direct access to the backend. After changing bindings, recreate the service with `docker compose up -d server` and check [both port mappings](../README.md#new-server-with-docker-compose). A container restart retains the old bindings.

## Admin access

By default, open `http://127.0.0.1:27183/admin` on the Compose host and use Basic authentication. A mismatched Host header can cause a 403 even for a read. Browser writes must come from the configured origin. An HTTPS proxy must preserve the configured host and support streaming `/admin/api/live`. Binding the native admin listener beyond loopback requires both `--allow-remote-admin` and `--admin-origin`.

For direct access on a **trusted private LAN**, use the host's private IPv4 address and the exact browser origin, without a trailing slash. Set these values together in the server's Compose `.env`, then recreate the server. This example assumes `sync-home` resolves to `192.168.10.8`.

```dotenv
OBSETYNC_ADMIN_LAN_IP=192.168.10.8
OBSETYNC_ADMIN_ORIGIN=http://sync-home:27183
```

**HTTP exposes the admin password and page contents to network observers.** Keep this listener off public networks. A binding of `0.0.0.0` includes every host IPv4 interface. The server checks the socket peer for a private or loopback IPv4 address and requires the exact browser origin for writes. Basic authentication is on by default.

For a fully trusted home subnet, you can also set `OBSETYNC_ADMIN_PASSWORDLESS_CIDR=192.168.10.0/24` with your actual private IPv4 subnet. **Every client in this subnet can enroll devices, export data and roll back vaults without signing in.** Other peers are denied. Use direct access only. A proxy or address translation can make several clients appear to share one address. Remove the setting and recreate the container to restore the previous password.

`OBSETYNC_ADMIN_PASSWORD` in the server process environment overrides the generated password file. It must be 16–256 UTF-8 bytes without control characters or a colon. The supplied Compose file does not forward it. Prefer the generated file unless you can protect a separate deployment override.

On Unix, `init` and startup restrict `server/`, `server/ws-tickets/`, `devices/`, `devices/tokens/` and `enrollments/` to their owner (0700). Run the server as the owner of these directories and preserve ownership when restoring. Startup rejects symlinked credential directories. Windows uses host ACLs.

## Watch one device

The [device monitor](../scripts/watch-device.mjs) subscribes to the same event stream as the dashboard. Use an exact enrolled name and a duration from 1 to 600 seconds. The feed contains names from the whole server. The monitor prints counters and fixed status labels without file names, device IDs or raw errors. A stale, missing or ambiguous report cannot confirm sync. In 2.0.3 the monitor stops at its deadline even when the stream stays open.

For Basic authentication, provide `OBSETYNC_ADMIN_PASSWORD` to the monitor process through its environment. Use HTTPS or loopback. With the default Compose origin and generated password file on a Unix host, run the following as a user who can read the file.

```sh
OBSETYNC_ADMIN_PASSWORD="$(cat data/server/admin-password)" \
  node scripts/watch-device.mjs --basic 'http://127.0.0.1:27183/admin' 'Test phone' 60
```

The monitor accepts printable ASCII passwords without a colon. For a dashboard already configured for passwordless access, run `just watch-device 'http://sync-home:27183/admin' 'Test phone' 60` from the permitted subnet using your configured origin. Without `--basic` the monitor ignores the password variable.

## Logging

Compose defaults to `RUST_LOG=sync_server=debug,warn`. A native server defaults to `sync_server=info,warn`. To reduce logging, start the Compose service at info level and follow its output.

```sh
RUST_LOG=sync_server=info,warn docker compose up -d server
docker compose logs -f server
```

Debug logs can include device and vault identifiers, request paths, sizes and timings. Review them privately before sharing.

Count successful session log messages over a fixed window on the Compose host. Each row aggregates the running container's retained logs across devices.

```sh
docker compose logs --since 10m --no-color server 2>&1 | grep -cF 'ws: v3 subscribed'
docker compose logs --since 10m --no-color server 2>&1 | grep -cF 'ws-data: sealed session ready'
```

A ticket request can fail before the upgrade. These counts measure subscriptions and ready sessions in the selected window. An established idle socket can produce zero new sessions. Compare counts with device restarts, actual reconnects and the number of open vaults. To diagnose one device, check its loaded plugin version and HTTP wire first. [How the client uses each connection](../README.md#websocket-connections).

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

New writes use packs. Small files are stored as whole blobs. Larger files use a manifest and content-defined chunks. Identical content can share storage across paths. Preserve loose objects and legacy recovery files during migration. The [server components](c4-3-server.md#storage-recovery-and-limits) describe how the server verifies and publishes data.

## Recovery and limits

**Interrupted move.** Close Obsidian and copy the entire vault, including hidden files, to
separate protected storage. Compare the original with `.trash` and
`.obsidian/plugins/obsetync/pending-removal-v1/` on the copy. A `.pending` file may
be the only remaining copy of a note. Treat paths in JSON as untrusted hints.
Keep every distinct version. If anything is missing or unreadable, stop and get
help. Once every item is accounted for, archive the staging directory outside
the vault with Obsidian closed, retain the original backup, then reopen and check
sync. [Recovery steps and account changes (Russian)](after-audit/recovery.md).

**Server content is missing after sync.** Matching roots alone cannot detect later storage loss. For an existing snapshot, use [Reconcile with server](../README.md#reconcile-with-server) to check and repair content from local files.

**`ERR_SSL_PROTOCOL_ERROR`.** Check the certificate and the HTTPS reverse proxy address. The direct sync port serves HTTP. The plugin's encrypted envelope starts inside that connection.

**WASM initialization fails.** Startup stops if neither bundled module can load. Open **Support and diagnostics → View summary → Show local details** to check the build. Review the private details before sharing them.

**Obsidian closes during an iPad sync.** Keep the journal. Open **Settings → ObsetyNC → Support and diagnostics → View summary → Show local details**. **Previous interruption** records the last checkpoint. It cannot determine why the process stopped. Local details may include private information. Resume with **Sync now** after checking Activity. Large downloads can reuse verified staged data.

**An attachment cannot be read on mobile.** The client can use bounded range reads on supported hosts. The whole-file fallback refuses files over 128 MiB and the active memory budget can defer smaller files. If the file cannot be verified on the device, keep a separate copy and upload it from a desktop.

**The file count or rebuild limit stops sync.** Keep the local files, plugin directory and pending journal. Check the counts and reported limit in Activity. The client can rebuild at most 65,536 entries with at most 32 MiB of serialized input. Long paths can reach the byte limit sooner. See [tree limits](c4-3-wasm.md#exported-operations-and-bounded-tree-work) and the [recovery guide](after-audit/recovery.md) before changing any data.

**Unexpected `Empty` in Admin Vaults.** No current root was found. Preserve the server data and client vaults, then check the selected server, vault ID and history before retrying. `Read error` means the server could not read the current state. Treat that separately from an empty vault. The dashboard measures object storage only on request under **Storage and maintenance**.

## Inspect an isolated backup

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
able to read the isolated copy. Direct the report outside the copy.

```sh
docker run --rm --mount "type=bind,src=/absolute/path/to/isolated-backup,dst=/backup,readonly" \
    obsetync-server:nix inspect-backup --data-dir /backup > /path/outside-backup/inspection.jsonl
```

## Preview a vault reset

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

## Build

Use the same revision for the server and plugin. The [release workflow](../.github/workflows/release.yml) packages tagged builds. [CI](../.github/workflows/ci.yml) tests the source branch.

### Docker artifacts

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

Build the runtime image with `docker compose build server`. The default local image name is `obsetync/server:local`. Set `OBSETYNC_SERVER_IMAGE` only when deliberately selecting a different image. Registry access to `ghcr.io/savemech/obsetync` or `ghcr.io/savemech/obsetync-nix` depends on package availability and permissions. Pin a matching version or digest for upgrades.

### Nix

The Nix flake pins the toolchain and dependencies. Reproducing an artifact also requires the same source revision, build parameters and target platform. Use it if you have [Nix installed](https://nixos.org/download) with flakes enabled.

```sh
# Everything pinned via flake.lock — Rust toolchain, nixpkgs, build inputs.
nix build .#server           # -> ./result/bin/sync-server
nix build .#wasm             # -> ./result/  (scalar + SIMD wasm-bindgen output)
nix build .#plugin           # -> ./result/  (the same seven flat plugin files)

nix flake check              # workspace tests and builds for the current system
nix develop                  # shell with the exact toolchain
```

Nix pins `npmDepsHash` in `flake.nix`. After an intentional change to `plugin/package-lock.json`, verify the dependency changes, update the hash if needed and rebuild.

### Nix container image

Run `just build-nix-image` to build and load the image. Equivalently, run `nix build .#dockerImage` followed by `docker load < result`. For Compose set `OBSETYNC_SERVER_IMAGE=obsetync-server:nix` and check data ownership before starting the service.

The Nix image runs as UID/GID `65534:65534`. A fresh named volume inherits its `/data` ownership. For a bind mount, prepare a directory writable by that mapped UID before `init`. Rootless Docker and user namespaces change the host-side mapping. The Dockerfile image runs as root by default. Compose drops all capabilities. Credential directories are `0700` and key files `0600`, so an existing bind mount owned by one image's UID may be inaccessible to the other. Preserve ownership and permissions. Never make secrets world-readable or reinitialize existing data to fix access.

The image uses a fixed creation timestamp. Its digest depends on source, lockfile, build identity and target platform.

## Development

The commands below use Node.js 22 and npm. The native test needs a global WebSocket and a matching native server binary. CI also runs it on Node.js 20 with `NODE_OPTIONS=--experimental-websocket`. It launches a disposable loopback server and exercises both data frame formats.

```sh
cd plugin
npm ci --no-audit --no-fund
npx tsc --noEmit
npm test
npm run test:native-ws-data -- --binary /absolute/path/to/sync-server
```

The [native test](../plugin/scripts/test-native-ws-data.mjs) checks that uploads, downloads, cancellation and 128 object checks share the first socket. Check `websocket.stable` for 128 checks, one connection and one ticket. The test then forces a disconnect and an OBW2 refusal. The total of four connections includes one recovery and two attempts to negotiate the frame format. See the [browser tests](../scripts/plugin-ui/README.md#idle-traffic-and-ui-work) for idle and mobile resume checks.

From the repository root, `just dev` opens the development container. `just test` runs Rust workspace tests. `just e2e` runs the [isolated conflict suite](conflict-resolution.md#9-running-the-verification-suite) and requires a local Docker socket, host Cargo and curl.

`just e2e` creates an isolated project, volume and image tag. Set `OBSETYNC_E2E_KEEP=1` to retain that project for debugging. `just e2e-down` previews removal of the separate shared `obsetync-e2e` stack and requires explicit confirmation. The broad `clean-cache` and `nuke` recipes are disabled.

## Using `just`

Install [just](https://github.com/casey/just) with `brew install just` or `cargo install just --locked`. The [justfile](../justfile) reads the project version and commit with host Node.js and Git and loads `.env` when present. Run `just --list` for all recipes and `just --show build-plugin` to inspect one.

| Task | Recipe |
| --- | --- |
| Build everything or one artifact | `just build`, `just build-image`, `just build-binary`, `just build-plugin` |
| Build with Nix | `just build-nix-binary`, `just build-nix-image` |
| Initialize an empty server once | `just init` |
| Operate the Compose service | `just up`, `just down`, `just restart`, `just logs` |
| Inspect the Dockerfile runtime | `just shell`. The Nix image has no shell. |

## Deployment with `just ship`

This optional workflow updates an existing SSH destination and a local Obsidian vault. Disable the plugin and close Obsidian first. Back up the server and vault. Check the existing remote Compose bindings and access settings. Set the following values in the local, ignored `.env` file.

```
OBSETYNC_SERVER=user@host        # ssh target
OBSETYNC_DEST=/opt/obsetync      # where docker-compose.yml + data/ live on the remote
OBSETYNC_VAULT=/path/to/vault/.obsidian/plugins/obsetync
```


The recipe verifies a clean commit, both destinations, the plugin and the Nix image. It deploys the server first, checks the container health and image ID, then replaces individual plugin files with `main.js` last. Reopen Obsidian and verify the loaded version.

The remote helper stores the previous server image and Compose file under `/backup/obsetync-deploy/`. A failed health or image check can restore those two items. **The data directory stays on its current version.** Rehearse a complete restore before a storage change. See [backup and recovery](../README.md#back-up-and-rehearse-a-restore).
