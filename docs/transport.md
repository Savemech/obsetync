# Transport security (HTTP wire 0x03)

This specifies the wire-v3 implementation in the working tree. Published 2.0.1 uses wire 0x02. Wire 0x03 requires an updated server and plugin together and has no fallback to 0x02. It has not been released or deployed. Bulk HTTP, paged diffs, root outcomes and the inner OBW1/OBW2 data formats retain their own versions.

The native sync port serves HTTP. A certificate-verified HTTPS reverse proxy can carry the same sealed HTTP and WebSocket traffic. The public `GET /health` and `GET /api/v1/server-key` routes are outside the envelope. Enrollment and ordinary sync traffic use sealed requests.

## Enrollment and server identity

1. For manual setup, `GET /api/v1/server-key` returns `wire_version: "0x03"` and `server_box_pub`, the base64-encoded 32-byte long-term X25519 public key. Setup text and QR images carry the expected key directly. The plugin reads them locally and waits for confirmation. A device reconnecting to its existing server checks its saved pin. Trust in a new key depends on how it was obtained. Use certificate-verified HTTPS for remote enrollment and check the key independently with the operator.
2. The client establishes a hybrid channel with the discovered or pinned key. It sends `POST /api/v1/enrollment/claim` inside that channel with JSON `{"code":"ABCD-1234","device_name":"..."}`. The one-time code and the semantic response containing the bearer token are sealed. The server checks the approved name and code and returns the device identity, bearer token, server public key, wire version and rotating-key metadata. Enrollment and key-discovery responses use `Cache-Control: no-store`.
3. The plugin retains the server pin and verifies the first-sync scope before file synchronization. Changing the wire version alone does not authorize resetting a device, its durable sequence, journal or pending root publication.

The admin listener is separate from sync. Basic authentication is the default even on loopback. Off-loopback admin access requires explicit permission and an exact configured origin. `OBSETYNC_ADMIN_PASSWORDLESS_CIDR` optionally selects an explicitly configured private IPv4 subnet for direct LAN HTTP, with `OBSETYNC_ADMIN_LAN_IP`, remote-admin permission and a non-loopback HTTP admin origin. Every matching socket peer has full admin access without a password; peers outside the selected subnet are denied. Host, Origin and cross-site checks remain in force. Forwarded addresses do not authorize a peer. Keep this unencrypted listener within the intended trusted LAN. Other configurations retain Basic authentication.

Implementation entry points are [server crypto](../crates/sync-server/src/secure.rs), [ML-KEM](../crates/sync-server/src/kem.rs), [rotation](../crates/sync-server/src/eph_rotation.rs), [replay tracker](../crates/sync-server/src/seq_tracker.rs), [middleware and discovery](../crates/sync-server/src/api.rs), [client hybrid keys](../plugin/src/hybrid.ts), [client crypto](../plugin/src/secure.ts), [API](../plugin/src/api.ts), [sequence allocator](../plugin/src/transport-sequence.ts) and [admin policy](../crates/sync-server/src/admin_access.rs).

## Key establishment and schedule

The server retains a long-term X25519 identity key `S_priv/S_pub`. Its memory-only rotating slot contains an X25519 key pair `Es_priv/Es_pub` and a separate randomly generated HTTP ticket-encryption key. Rotation occurs every 24 hours; one previous slot remains available until the next rotation. Restart generates a new slot.

For each new HTTP channel the client generates an ephemeral X25519 key pair `Ec_priv/Ec_pub` and an ML-KEM-768 key pair. The initial request uses the pinned static DH secret. The subsequent ticket-bearing requests use the same ephemeral X25519 key pair and the resulting hybrid key material.

### Rotating-key bootstrap

The bootstrap is exclusively `POST /api/v1/server-eph`, with an all-zero fingerprint and no ticket, bearer or sequence. Its encrypted plaintext is exactly the raw 1,184-byte ML-KEM-768 public key. It uses these labels:

```text
ikm           = X25519(Ec_priv, S_pub)
request info  = "obsetync/v3/c2s-boot"
response info = "obsetync/v3/s2c-boot"
```

The server encapsulates to the ML-KEM public key and returns a sealed JSON bundle. The client validates these fields before completing the exchange:

| Field | Encoding |
|---|---|
| `wire_version` | `"0x03"` |
| `Es_pub` | Canonical base64, 32 bytes |
| `valid_until` | Unix seconds, future expiry of the current slot |
| `mlkem_ct` | Canonical base64, 1,088-byte ML-KEM-768 ciphertext |
| `mlkem_ticket` | Canonical base64, 92-byte opaque HTTP ticket |

The bundle also carries the server incarnation, rotation metadata, capabilities and protocol limits. The client validates capabilities separately. The [server handler](../crates/sync-server/src/api.rs) defines their full set. Ordinary HTTP and enrollment use this combined material:

```text
kem_shared  = ML-KEM-768 shared secret (32 bytes)
kem_binding = SHA-256("obsetync/v3/ml-kem-768" || kem_public || kem_ciphertext)
dh_static   = X25519(Ec_priv, S_pub)
dh_rotate   = X25519(Ec_priv, Es_pub)
ikm         = dh_static || dh_rotate || kem_shared || kem_binding  (128 bytes)

request_key  = HKDF-SHA256(ikm, salt=request_nonce,
                           info="obsetync/v3/c2s", len=32)
response_key = HKDF-SHA256(ikm, salt=response_nonce,
                           info="obsetync/v3/s2c", len=32)
```

The reusable, opaque HTTP ticket has a 12-byte nonce, 64-byte encrypted KEM material (`kem_shared || kem_binding`) and 16-byte AES-GCM tag. The rotating slot's ticket key opens it using AAD `"obsetync/v3/http-ticket" || Ec_pub || fingerprint`. The client sends this ticket with each non-bootstrap request; it does not persist the live channel or private exchange keys across application restarts. The server accepts the ticket only for its issuing slot and client public key.

The client clears owned key seeds, private keys, raw DH/KEM results and combined key material. The server zeroizes retired slot keys and per-request combined material. This is best-effort process-memory hygiene.

## Request wire format

All envelope integers are unsigned big-endian.

```text
offset       size   field
0            1      version = 0x03
1            12     request nonce
13           32     Ec_pub
45           8      SHA-256(Es_pub)[0..8], zero for bootstrap
53           92     opaque HTTP ticket (omitted for bootstrap)
145 or 53    N      AES-GCM ciphertext and 16-byte tag
```

AAD is the exact byte string `obsetync/v3 <SEMANTIC_METHOD> <URI_PATH>`. The wire HTTP method is always `POST`; the required `X-Obsetync-Method` header carries the semantic method used in AAD and routing.

Default authenticated plaintext is:

```text
offset       size   field
0            64     bearer token as ASCII hex
64           8      per-device sequence number
72           N      semantic request body
```

A minimum authenticated request occupies 233 bytes. The bootstrap has exactly 1,253 bytes (53-byte header, 1,184-byte plaintext and tag). A sealed enrollment claim uses the 145-byte ticket-bearing header and the claim JSON directly, without a bearer prefix or a sequence. Only `POST /api/v1/enrollment/claim` accepts this unauthenticated hybrid mode.

## Response wire format

```text
offset       size   field
0            1      version = 0x03
1            12     response nonce
13           N      AES-GCM ciphertext and 16-byte tag
```

Response AAD is request AAD followed by the raw 12-byte request nonce. Response plaintext begins with a 2-byte semantic HTTP status, followed by the semantic body. Once a request opens successfully the outer HTTP status is normally 200; semantic 204 and 304 carry empty bodies within the sealed response.

The plugin refreshes the pinned hybrid bootstrap before channel expiry and after a stale-session failure. It only repeats requests explicitly safe to resend. An ambiguous publication or rollback requires checking its outcome first. Only authenticated semantic responses can request sequence recovery, revoke a device, indicate a required upgrade or provide application capabilities. Plain HTTP errors and unverifiable bootstrap leave enrollment intact. An outer 413 can reduce a batch and a marked 503 can delay one retry of an idempotent operation.

Capabilities for bulk transfer, paged diffs, root outcomes and tree format are independent of the outer transport. Missing bulk support can select the single-object HTTP endpoints within wire 0x03. The operator separately controls [tree format activation](c4-3-server.md#push-and-ambiguous-outcomes).

### Root publication and recovery

When the server advertises both `root-outcome-v1` and `root-cancel-v1`,
the plugin persists the proposed mutation before sending a sealed
`POST /api/v1/root-commit/{vault_id}`. The server writes the head and the
latest receipt for that device together. The server incarnation changes
on restart, preventing a previously unaccepted request from being applied
silently to a new instance.

A lost reply leaves the result unknown. The plugin can query
`/api/v1/root-outcome/{vault_id}` or request cancellation through
`/api/v1/root-cancel/{vault_id}`. Retries use new transport sequences while
preserving the operation identity. A receipt covers only the corresponding
journal entries. See the [root outcome contract](root-outcome-adr.md) and
[client recovery](c4-3-plugin.md#durable-synchronization-and-recovery).

## Paged binary diff v1

`paged-diff-v1` replaces the legacy whole-delta JSON response without changing
wire 0x03. Desktop requests at most the authenticated 2 MiB server limit; mobile
locally clamps it to 512 KiB. Both additionally cap a page at 8,192 records and
each UTF-8 vault-relative path at 4,096 bytes.

`POST /api/v1/diff-page/{vault}` accepts an `OBQ1` body:

```text
magic             4 bytes  "OBQ1"
from_root         32 bytes
to_root           32 bytes (zero only on the first request)
max_records       u32 little-endian
max_plain_bytes   u32 little-endian
cursor_len        u16 little-endian
cursor            cursor_len bytes
```

The first response snapshots the vault's current root. Every continuation
repeats that exact `to_root`; a later publication only affects the next pull.
Roots are immutable history objects and this server does not expire them, so a
cursor needs no lease while that retention policy remains in force. The client
fetches the matching cached-root bytes through sealed semantic GET
`/api/v1/root/{vault}/{to_root}` rather than reading the moving current pointer.

The response is:

```text
magic          4 bytes  "OBD1"
from_root      32 bytes
to_root        32 bytes
record_count   u32 little-endian
next_len       u16 little-endian
next_cursor    next_len bytes

record:
  action       u8 (1 add, 2 modify, 3 delete, 4 rename)
  path_len     canonical u32 varint
  path         UTF-8 bytes
  old_len/path canonical varint + UTF-8 (rename only)
  hash         32 bytes (all actions except delete)
  size         u64 little-endian (all actions except delete)
  mtime_ms     u64 little-endian (all actions except delete)
```

`OBD1` is also the bulk-get response magic; the authenticated endpoint/AAD
selects the codec, so the formats cannot be confused across routes. Diff
records are strictly ordered by UTF-8 path bytes, action, then rename-source
bytes. The opaque continuation contains version, both roots, and the exact
last key. The server validates that key still exists in the recomputed fixed
snapshot; root substitution, invented skip cursors, unsafe paths, truncation,
non-canonical varints, unsafe JavaScript u64 values, and trailing bytes fail
closed.

After applying one page, the plugin appends its idempotent sync-base mutations
and then the next cursor to the same WAL write. A torn tail can lose the cursor
and replay a page, but cannot preserve a cursor ahead of local state. The
volatile WASM tree is rebased per page. `treeBaseRoot` advances and the cursor
is cleared together only after the final page, exact historical-root fetch,
and semantic tree parity. A renderer kill before or after the final cursor
therefore resumes without retaining or redownloading the complete delta.

## Bulk HTTP v1

`bulk-http-v1` runs inside the wire-0x03 envelope and replaces many inner
object transactions with three sealed binary endpoints:

- `POST /api/v1/bulk/check`: `OBC1`, one object kind, a u32 count, then ordered
  raw 32-byte hashes. `OBA1` returns the same count and an LSB-first needed
  bitmap.
- `POST /api/v1/bulk/put`: `OBP1`, zero v1 flags, a u32 record count, then
  `(kind, flags, hash, plain_len, stored_len, bytes)` records. Compression is
  disabled, so both lengths must agree. `OBK1` returns one ordered status byte
  per record: stored, already present, bad hash, rejected limit, or retryable
  storage error.
- `POST /api/v1/bulk/get`: `OBG1`, kind/count/cursor/response budget and ordered
  hashes. `OBD1` returns the next cursor, an LSB-first bitmap for the uninspected
  tail, and a nested `OBP1`. A completed cursor with no matching record is a
  missing-object error, never an implicit success.

All integer fields are little-endian. Requests and responses reject unknown
magic/kinds or pack flags, count or arithmetic overflow, truncation, trailing
bytes, and non-zero bitmap padding. An unsupported per-record flag or length is
reported at that record's `rejected_limit` ACK position so the rest of a valid
pack can still complete. Desktop plaintext is capped at 8 MiB; mobile chooses
2 MiB; both cap a request at 256 objects and a bulk record below 1 MiB. Larger
FastCDC chunks use the unchanged single-object route. The receiver revalidates
every content address (and full manifest semantics) before storage or
application. Packs are idempotent, mixed ACKs are legal, and progress moves only
after stored/already-present ACKs.

The server feeds both bulk uploads and stable single-object uploads into one
bounded dedicated storage writer. A whole accepted group is framed into the
active append-only segment and crosses exactly one `fdatasync` before any
success ACK can be returned. Each record carries its kind, raw content address,
lengths, CRC32C trailer, and zero padding; BLAKE3 remains the semantic address.
Sealed segments publish a sorted checksummed sidecar atomically, so startup
loads their metadata without rereading payloads. Only the bounded active tail
is scanned; an incomplete last record is truncated, while a fully framed bad
record is omitted from visibility. A durable record lost between `fdatasync`
and index publication is reconstructed on restart.

Checks use the verified index. GET performs an exact record read and rechecks
header/index agreement, CRC32C, and BLAKE3 before returning bytes; failure hides
that location so a normal check/re-upload repairs it. A periodic scrub applies
the same rule. During rolling migration reads are pack-first with verified
loose fallback. The background importer is byte/count bounded and deletes a
loose object only after a successful pack ACK, a verified pack-only reread, and
a directory sync. The previous `OWG1` group journal is migrated synchronously
before the API opens because it may contain acknowledged bytes without a loose
mirror. Queue exhaustion maps to the retryable storage status (or HTTP 503 on a
legacy endpoint), preserving backpressure without weakening idempotent retry
semantics.

## Sealed WebSocket data lane v1

The following frame layout covers `OBW1`. When both data capabilities
are present the plugin first tries [`OBW2`](#fragmented-websocket-data-v2).

`ws-data-v1` is an optional accelerator for the exact `OBC1`/`OBA1`,
`OBP1`/`OBK1`, and `OBG1`/`OBD1` bulk payloads described above. It uses a
dedicated `/api/v1/ws-data` socket, separate from realtime root, presence, and
CRDT traffic. A saturated object transfer therefore cannot head-of-line block
control notifications. Capability absence, lack of a runtime WebSocket,
connection backoff, a remote busy/error result, timeout, or any socket loss
selects authenticated bulk HTTP for the current RPC.

Both realtime (`/api/v1/ws`) and data (`/api/v1/ws-data`) require fresh, independent hybrid exchanges. The client sends a sealed `POST /api/v1/ws-ticket`:

```json
{"client_eph_pub":"base64 X25519 public key (32 bytes)","mlkem_pub":"base64 ML-KEM-768 public key (1184 bytes)","purpose":"realtime"}
```

For the data socket, `purpose` is `"data"`. The reply contains `ticket` (64 lowercase hex characters), `expires_at`, `server_eph_pub` (base64 32 bytes) and `mlkem_ct` (base64 1,088 bytes). The client derives the 96-byte IKM `X25519_DH || kem_shared || kem_binding` with the same KEM binding as HTTP, and clears the ephemeral key material. The first socket message is the plaintext auth frame, with no ticket in the URL:

```json
{"v":3,"t":"auth","ticket":"64 lowercase hex characters"}
```

Tickets are purpose-bound, short-lived, published as complete files and consumed by atomic rename. Unix servers sync the directory before accepting a claim. A reconnect always requests a fresh ticket and keys. No wire-v2 auth or unsealed realtime fallback is supported.

The two directions use HKDF-SHA256, with the ASCII lowercase ticket hex as salt and 32-byte output. The realtime info labels are `obsetync/ws/v3/c2s` and `obsetync/ws/v3/s2c`; the data labels are `obsetync/ws-data/v3/c2s` and `obsetync/ws-data/v3/s2c`. AAD is the corresponding domain, direction, space and the raw per-direction big-endian u64 sequence:

```text
"obsetync/ws/v3 <c2s|s2c> "      || sequence_be_u64
"obsetync/ws-data/v3 <c2s|s2c> " || sequence_be_u64
```

Realtime acknowledges a successfully opened socket with a sealed `{"v":3,"t":"ready"}`. Realtime notifications, subscriptions and presence messages retain their application payloads. Pongs and pre-authentication refusal (`bye`) identify wire generation 3. An unsealed message is never treated as a valid session result. Realtime loss is recovered by sealed HTTP polling.

Every post-auth socket message is binary and has the existing sealed outer
shape (`12-byte random nonce || AES-256-GCM ciphertext || 16-byte tag`). The
authenticated plaintext is strictly decoded before dispatch; integer fields
below are little-endian:

```text
offset  size  field
0       4     magic = "OBW1"
4       1     frame type
5       1     flags = 0 by default (see negotiated activity below)
6       8     request_id
14      4     payload_len
18      N     payload
```

The first sealed frame is `HELLO` with request id zero. Its 24-byte `OWH1`
payload carries version 1, requested in-flight request count, maximum payload
bytes, four zero reserved bytes, and the in-flight plaintext-byte budget.
`HELLO_ACK` returns `OWA1` and may only lower those three limits. The compiled
server ceilings are four requests, 4 MiB per payload, and 32 MiB in flight;
the mobile client requests two requests, 2 MiB payloads, and 8 MiB in flight.
Invalid, zero, raised, overflowing, or internally inconsistent limits close
the session.

Frame types are `HELLO/HELLO_ACK`, `CHECK_OBJECTS/CHECK_RESULT`,
`PUT_PACK/PUT_ACK`, `GET_PACK/GET_RESULT`, `CANCEL`, and `ERROR`. Every RPC has
a positive request id that is unique and strictly increasing within one
session. Responses may complete in a different order and are matched by id;
the AEAD sequence remains serialized independently. A valid per-RPC `ERROR`
(`OWE1`, bounded code/retry hint/UTF-8 message) rejects only that RPC. Unknown
types, flags, ids, lengths, trailing bytes, malformed error payloads, or an
AEAD failure close the whole session.

Client admission reserves request and plaintext-byte credits atomically before
constructing a pending RPC. It also pauses transmission above the negotiated
`WebSocket.bufferedAmount` high watermark and resumes below half. At most 16
callers may wait for credit. The server applies the same request/byte ceilings,
returns bounded `busy/retry_after` errors instead of queueing without limit,
and cancels outstanding tasks when the socket disappears. Root commits never
move onto this lane. Every realtime and data session also holds the enrolled
device's registry cancellation token: after the admin revocation marker is
durable, one in-memory cancel closes all of that device's active sockets.

An ACK can be lost after a durable content-addressed PUT. The client therefore
never treats an unconsumed response as progress: it opens a new ticket/session,
checks the affected hashes, retransmits only missing records, and may perform
that recovery over bulk HTTP. Repeating CHECK/GET has no side effect; repeating
PUT is idempotent by content hash. No RPC session state is required after
disconnect, and enrollment/device identity is unchanged.

## Live admin activity

Only after the sealed bootstrap advertises `live_activity` does the plugin include its optional `client_version` in the vault capability report. A sealed `activity_requested` response can authorize a ten-second reporting window. An outer HTTP `X-Obsetync-Activity: 1` header can only prompt an empty sealed probe. The client never grants access to paths based on a plaintext header.

On OBW1 and OBW2, the same capability lets the client opt in by setting bit `0x04` in HELLO. A normal HELLO_ACK accepts that session. The server sets this bit while viewers are present only on the first or sole frame of CHECK_RESULT, GET_RESULT or PUT_ACK. The client applies the signal after validating the complete response. A later observation takes precedence over an earlier fragmented response that completes late. Other frames and unnegotiated sessions keep the original flag rules.

The authenticated `POST /api/v1/activity` takes an empty probe or a JSON progress sample of at most 16 KiB, with up to five recent vault-relative paths. Sealed 202 indicates demand and 204 ends it. The plugin keeps one request in flight at most, with at least one second between starts on desktop and two seconds on mobile. Samples give context to object traffic and have no role in applying files or publishing a root.

When bootstrap also advertises `sync_status: true`, an enrolled client can include `sync_status: true` in the sealed realtime `sub` (application version 2). The wire-v3 session sends a sealed `activity_demand` frame with a boolean `requested` on subscription and when the first viewer arrives or the last viewer leaves. Realtime listeners do not count as dashboard viewers. The ordinary HTTP and data-lane hints continue to work independently.

The optional `sync` object on an activity sample carries a fixed state, phase and reason, queue and file counts, per-step ETA, throughput, timings, concurrency limits and worker counts. Unknown values stay null. While idle, `recent` can label timings from a pull or push in the last five minutes of this plugin session. A status-only sample uses `operation: "status"`, an empty path list, zero completed files and bytes, and a null total. It never advances transfer counters or refreshes paths. The plugin also slows confirmed idle reports to once per six seconds and suspends reporting on mobile while hidden.

The admin listener streams the latest state at `GET /admin/api/live` under the same access policy as the dashboard. This feed includes sensitive file names. The server stamps `devices[].sync.at_ms` independently of `devices[].sample.at_ms`. Both expire after ten seconds or when the last viewer leaves. A newer server-observed object transfer clears an earlier ready status. The separate aggregate performance endpoint remains path-free.

## Fragmented WebSocket data v2

The [client](../plugin/src/ws-data-codec.ts) selects `OBW2` only when the
authenticated capabilities include both `ws-data-v1` and `ws-data-v2`.
The data socket shares the ticket flow described above. The new
`OWH2` and `OWA2` exchange negotiates a maximum of 64 fragments per
logical payload and 64 KiB of payload per fragment. A logical message
is limited to 4 MiB and peers can lower the limits. Each fragment is
independently sealed. A complete logical response is required before
the client can count the operation as finished.

If OBW2 setup fails, the [client](../plugin/src/ws-data.ts) requests a fresh
ticket and tries OBW1 in a new wire-0x03 session. It delays subsequent OBW2 probes and
can fall back to bulk HTTP. [Frame layouts and cancellation](ws-data-v2-adr.md)
describe the [server implementation](../crates/sync-server/src/ws_data.rs).
Neither data version carries root publication.

## Replay protection and concurrency

Ordinary requests carry a positive per-device sequence. A sequence is
consumed before the application handler runs, including when that handler
later fails. Every retry uses a new value.

The plugin reserves sequences in blocks of 4096. It durably saves the block's
high-water mark before returning its first value. A client crash can therefore
leave a gap but cannot reuse a number.

The server keeps a 1024-bit sliding replay window in memory:

- a value above the greatest observed value advances the window;
- an unseen value within the window is accepted, allowing network reordering
  of parallel uploads;
- a duplicate or a value older than the window is rejected.

Server crash durability is also reserved in 4096-value blocks. Before the
server accepts the first value in a new block, it persists and fsyncs the
block ceiling. Most requests then update only the in-memory bitmap. After a
restart, every value through the persisted ceiling is conservatively treated
as consumed. This amortizes durable I/O to roughly one fsync per 4096 requests
without creating a post-crash replay window.

A replay response is an encrypted semantic 401:

```json
{"error":"replay","last_seen_seq":4096}
```

Despite the historical field name, `last_seen_seq` is safe to treat as the
server's recovery ceiling. The client jumps past the maximum of this value,
its durable high-water mark, and its current in-memory reservation, persists
a new block, and retries once.

## Decrypt-failure decoy

Failures that prevent the server from opening and authenticating an envelope
all have one wire shape:

```text
HTTP 200
Content-Type: application/octet-stream
body: exactly 256 zero bytes
```

This includes malformed lengths, wrong wire versions, unknown rotating-key
fingerprints, invalid bootstrap use, missing/invalid semantic method, AAD
mismatch, and GCM failure. The server logs the local reason but does not put it
on the wire.

Unknown bearer, revoked device, replay, handler errors, and successful results
occur after decryption and are encrypted semantic responses. Ciphertext length
and timing are not padded, so this is not traffic-analysis resistance.

## Security boundaries and regression coverage

The envelope binds payloads to the pinned X25519 server key, the request method and path, and the request nonce in each response. Ordinary authenticated requests add the bearer and replay sequence. Hybrid exchanges add ML-KEM-768 key material and transcript binding. The initial discovery and the static-DH bootstrap are distinct from the completed hybrid channel. They are not independent proof of a server's identity.

Wire 0x03 does not change content storage or confer end-to-end encryption against the server operator. Sizes, timing, paths and IP metadata remain visible to the carrier. Live process compromise, memory dumps, stolen credentials, availability attacks and untrusted admin access are outside the envelope's protection. Use certificate-verified HTTPS for remote connections and preserve the pin and full server/device state during upgrades.

Relevant tests cover independent Rust and TypeScript hybrid exchanges, byte layouts, strict key and ticket sizes, credential-free bootstrap, encrypted enrollment, method/path and response binding, stale and invalid wire decoys, durable replay reservation, socket purpose/key domains, new sessions after reconnect and the OBW1/OBW2 frame codecs. See [server crypto](../crates/sync-server/src/secure.rs), [client crypto tests](../plugin/src/secure.test.ts) and [independent E2E client](../crates/e2e-tests/src/hybrid.rs).

## Legacy note log compaction

Read the framed note log with sealed `POST /api/v1/crdt/{vault_id}` and the
UTF-8 note path as the request body. To compact a nonempty log, apply the
returned records and encode a snapshot. Send a sealed
`POST /api/v1/crdt/{vault_id}/compact-prefix` with these consecutive fields:

| Field | Encoding |
| --- | --- |
| Bytes covered by the snapshot | u32 little-endian, from 1 through 64 MiB |
| Digest of exactly those log bytes, including record lengths | 32 raw BLAKE3 bytes |
| Note path | u16 little-endian byte length followed by UTF-8 bytes |
| Snapshot | Nonempty opaque update, up to 4 MiB |

The server verifies the prefix under the note writer lock and publishes the
snapshot followed by all later records. On HTTP 409, fetch the log again and
recompute the snapshot and digest. The legacy `/compact` body contains only
the path and snapshot. The server accepts that snapshot as another update and
retains the existing log, so repeated legacy snapshots can grow its size.
