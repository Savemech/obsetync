# Transport security (HTTP wire 0x02)

This is the normative specification for the sync API. Wire v2 was introduced
in 1.10.1 and is intentionally incompatible with wire v1; devices enrolled by
a v1 server must re-enroll. The capability-negotiated bulk HTTP and WS data
extensions are additive in 1.11.1 and do not change enrollment identity or the
stable HTTP outer wire.

The native sync port uses plain HTTP as a carrier. Clients can also use HTTPS
through a reverse proxy with normal host certificate verification. Explicit
HTTPS URLs are retained for API, enrollment and WebSocket connections. Request and response bodies are
protected with X25519, HKDF-SHA256, and AES-256-GCM after enrollment. The public
`/health` and `POST /api/v1/enrollment/claim` routes and the admin listener are
outside the envelope. Send enrollment only over a certificate-verified HTTPS
connection or an isolated loopback tunnel. The request contains the one-time
code and the response contains the bearer token and server key. A non-loopback
HTTP claim requires explicit confirmation on each attempt. This compatibility
option exposes both credentials to anyone able to observe the connection.

Enrollment claim accepts JSON `{"code":"ABCD-1234","device_name":"..."}`.
The name must match the one approved in the admin UI, the code is single-use,
and responses are `Cache-Control: no-store`. The former GET claim route was
removed. Update the server before enrolling new 2.0.1 devices. Registrations
from 1.13.1 continue to work. See the [upgrade procedure](../README.md#updating-and-rolling-back).

The HTTP wire, realtime socket, [bulk WebSocket frames](ws-data-v2-adr.md)
and tree format each have their own version. The plugin release number does
not select any of them. The [server diagram](c4-3-server.md) shows where
authentication, object storage and root publication take place.

Implementation entry points:

- server crypto: `crates/sync-server/src/secure.rs`
- rotating server key: `crates/sync-server/src/eph_rotation.rs`
- anti-replay state: `crates/sync-server/src/seq_tracker.rs`
- server middleware: `crates/sync-server/src/api.rs`
- server WS data lane: `crates/sync-server/src/ws_data.rs`
- plugin crypto: `plugin/src/secure.ts`
- plugin request funnel: `plugin/src/api.ts`
- plugin WS data lane/codecs: `plugin/src/ws-data.ts`, `plugin/src/ws-data-codec.ts`
- client sequence allocator: `plugin/src/transport-sequence.ts`

## Keys and default key schedule

The server has two X25519 key pairs:

- `S_priv/S_pub`: long-term identity key. `S_pub` is pinned at enrollment.
- `Es_priv/Es_pub`: rotating transport key. It exists only in server memory.
  A key is current for 24 hours, then remains as the previous slot for up to
  one additional 24-hour period. A server restart immediately generates a
  fresh key.

The client generates `Ec_priv/Ec_pub` when it creates a secure channel. For
ordinary authenticated requests both sides derive:

```text
dh_static = X25519(Ec_priv, S_pub)
dh_rotate = X25519(Ec_priv, Es_pub)
ikm       = dh_static || dh_rotate

request_key  = HKDF-SHA256(ikm, salt=request_nonce,
                           info="obsetync/v2/c2s", len=32)
response_key = HKDF-SHA256(ikm, salt=response_nonce,
                           info="obsetync/v2/s2c", len=32)
```

The client zeroes `Ec_priv` and the raw DH results after importing the combined
material into WebCrypto. The server zeroizes retired rotating keys and
per-request combined material on drop. This is best-effort process-memory
hygiene, not a guarantee against a live process compromise or memory dump.

## Request wire format

All integers are unsigned big-endian.

```text
offset       size   field
0            1      version = 0x02
1            12     request nonce
13           32     Ec_pub
45           8      SHA-256(Es_pub)[0..8]
53           N      AES-GCM ciphertext and 16-byte tag
```

AAD is the exact byte string:

```text
obsetync/v2 <SEMANTIC_METHOD> <URI_PATH>
```

The wire HTTP method is always `POST`. The required
`X-Obsetync-Method` header carries the semantic method used in AAD and for
inner routing.

Default plaintext is:

```text
offset       size   field
0            64     bearer token as ASCII hex
64           8      per-device sequence number
72           N      semantic request body
```

Minimum authenticated request size is 141 bytes.

## Response wire format

```text
offset       size   field
0            1      version = 0x02
1            12     response nonce
13           N      AES-GCM ciphertext and 16-byte tag
```

Response AAD is request AAD followed by the raw 12-byte request nonce. This
binds a response to one exact request, including repeated calls to the same
endpoint.

Response plaintext is:

```text
offset       size   field
0            2      semantic HTTP status
2            N      semantic response body
```

After a request has opened successfully, the outer HTTP status is always 200.
Statuses such as 204, 304, 400, 401, 403, 409, and 500 remain intact inside
the ciphertext. Bodies for semantic 204 and 304 are empty so HTTP libraries
cannot strip the outer encrypted envelope.

## Rotating-key bootstrap

`POST /api/v1/server-eph` uses fingerprint `00 00 00 00 00 00 00 00` and a
single-DH schedule:

```text
ikm = X25519(Ec_priv, S_pub)
request info  = "obsetync/v2/c2s-boot"
response info = "obsetync/v2/s2c-boot"
```

Bootstrap request plaintext is exactly empty. It carries no bearer and no
sequence number. The endpoint only returns public rotating-key metadata, so
client authentication and replay state are unnecessary. Keeping credentials
out of this single-DH mode is important: otherwise a future theft of
`S_priv` could recover a bearer from captured bootstrap traffic.

The encrypted response authenticates the new `Es_pub` to the already pinned
`S_pub`. This excerpt shows selected fields from the 2.0.1 response.
The [server capability handler](../crates/sync-server/src/api.rs) defines the
full set of limits.

```json
{
  "Es_pub": "base64-encoded 32-byte public key",
  "rotation_timestamp": 0,
  "valid_until": 0,
  "rotation_period_seconds": 86400,
  "grace_seconds": 172800,
  "server_incarnation": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
  "capabilities": [
    "bulk-http-v1", "ws-data-v1", "ws-data-v2", "paged-diff-v1",
    "tree-v2", "root-outcome-v1", "root-cancel-v1"
  ],
  "limits": {
    "bulk_request_bytes": 8388608,
    "bulk_objects": 256,
    "ws_frame_bytes": 4194304,
    "ws_inflight_requests": 4,
    "ws_inflight_bytes": 33554432,
    "diff_page_bytes": 2097152,
    "diff_page_records": 8192,
    "diff_path_bytes": 4096,
    "root_commit_root_bytes": 524288,
    "root_outcome_receipt_bytes": 65536,
    "root_outcome_streams_per_vault": 128
  },
  "root_outcome": {
    "protocol_version": 1,
    "retained_per_device": 1,
    "max_sequence": 9007199254740991
  }
}
```

`rotation_timestamp` and `valid_until` are Unix seconds. The plugin refreshes
one hour before `valid_until`. If the server restarts or a cached key falls
outside the previous-key window, the ordinary request receives the constant
decoy described below. The plugin refreshes the pinned bootstrap once. It
only resends a request explicitly marked safe to repeat. An ambiguous legacy
publication or rollback requires checking its outcome first.

Only an authenticated semantic response can request sequence recovery, revoke
a device, require a plugin upgrade, or indicate a missing protocol capability.
Plain HTTP errors at a proxy and an unverifiable bootstrap leave enrollment
intact. An outer 413 can reduce a batch and a marked 503 can delay one retry
of an idempotent operation. Neither response supplies application data.

The capability/limit fields are authenticated by the same pinned bootstrap
response. A client that already has a valid cached ephemeral key discovers an
in-place server upgrade once per plugin session through sealed
`POST /api/v1/capabilities`. Device identity stays the same. If bulk transfer
is unavailable the client can use the single-object HTTP endpoints.
`tree-v2` signals support. The operator separately controls [tree format
activation](c4-3-server.md#push-and-ambiguous-outcomes).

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
wire v2. Desktop requests at most the authenticated 2 MiB server limit; mobile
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

`bulk-http-v1` keeps the wire-v2 envelope unchanged and replaces many inner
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

The client mints a fresh single-use ticket over sealed HTTP with a fresh
X25519 public key. Its first socket message is the same credential-free auth
shape used by realtime v2:

```json
{"v":2,"t":"auth","ticket":"64 lowercase hex characters"}
```

Tickets are published as complete files, then consumed by atomic rename so
concurrent handshakes cannot spend one ticket twice. Unix servers sync the
directory before accepting the claim, preventing a successfully spent ticket
from reappearing after an interrupted filesystem write. Cleanup skips active
publication files and removes abandoned ones after the ticket TTL. Tickets are
short-lived connection credentials; clients mint another if a crash loses one.

Both peers derive the existing directional WS keys with
`obsetync/ws/v2/c2s` and `obsetync/ws/v2/s2c`. Data frames use their own AAD
domain so a valid realtime frame cannot be replayed or misrouted into this
protocol:

```text
obsetync/ws-data/v1 <c2s|s2c> <sequence_be_u64>
```

Every post-auth socket message is binary and has the existing sealed outer
shape (`12-byte random nonce || AES-256-GCM ciphertext || 16-byte tag`). The
authenticated plaintext is strictly decoded before dispatch; integer fields
below are little-endian:

```text
offset  size  field
0       4     magic = "OBW1"
4       1     frame type
5       1     flags = 0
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

## Fragmented WebSocket data v2

The [client](../plugin/src/ws-data-codec.ts) selects `OBW2` only when the
authenticated capabilities include both `ws-data-v1` and `ws-data-v2`.
The data socket shares the ticket flow described above. The new
`OWH2` and `OWA2` exchange negotiates a maximum of 64 fragments per
logical payload and 64 KiB of payload per fragment. A logical message
is limited to 4 MiB and peers can lower the limits. Each fragment is
independently sealed. A complete logical response is required before
the client can count the operation as finished.

If v2 setup fails, the [client](../plugin/src/ws-data.ts) requests a fresh
ticket and tries v1 in a new session. It delays subsequent v2 probes and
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

## Security properties and limits

Against a network attacker, ordinary wire-v2 traffic provides body
confidentiality and integrity, server authentication through pinned `S_pub`,
device authentication through the encrypted bearer, method/path binding,
request/response binding, and same-endpoint replay rejection.

Forward secrecy against a later theft of `S_priv` is bounded by the lifetime
of the relevant in-memory `Es_priv`. Once that rotating key and its previous
slot have been dropped—or the server has restarted—captured ordinary traffic
cannot be opened with `S_priv` alone. This claim does not hold if an attacker
also captured the applicable rotating private key, compromised the live
server process, obtained a memory/core dump containing it, or compromised the
client while its channel material was live.

The protocol does not hide sizes, timing, IP addresses, or request frequency.
It does not protect content from the server operator, a compromised device,
or an attacker holding a valid bearer. Use separate trusted connections for enrollment and administration. Availability and volumetric DoS
are outside the envelope's guarantees.

## Required regression coverage

The repository tests both independent implementations and the full middleware:

- Rust double-DH and bootstrap round trips;
- TypeScript-to-Rust-compatible byte layout, KDF labels, sequence encoding,
  encrypted semantic status, and credential-free bootstrap;
- exact same-envelope replay and out-of-order unique requests;
- replay state across restart and reservation gaps;
- wrong key, bad fingerprint, AAD mismatch, tamper, and bad-version decoys;
- encrypted 204/304 and handler-error delivery;
- v2 E2E client compilation and full-stack security cases.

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
