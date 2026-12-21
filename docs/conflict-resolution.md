# Conflict Resolution — How Sync Works in ObsetyNC

This document is the canonical explanation of how ObsetyNC reconciles divergent
edits when two or more devices push to the same vault. The server compares
the three Merkle roots (base, side A, side B) and can fetch content for a
bounded text merge. Content hashes determine which versions changed.
Publication also depends on validation and the deletion review guard.

The named tests in [`crates/e2e-tests/tests/`](../crates/e2e-tests/tests)
cover the scenarios in the edge-case catalog. Additional recovery and tree
tests live in the server, sync-core and plugin test suites.

---

## 1. The mental model

A vault is a **Merkle tree of file metadata**, plus a **content-addressed
object store** for file bytes. A Tree v1 example follows.

```
RootNode                     <- single hash that names the vault state
├── notes/   → InternalNode  <- per-prefix subtree (or LeafChunk if small)
│   ├── jan.md  → FileEntry { hash, mtime, size }
│   └── feb.md  → FileEntry { hash, mtime, size }
└── photos/ → LeafChunk
    └── header.png → FileEntry { hash, mtime, size }
```

Leaf and internal nodes are addressed by Blake3 of their deterministic bytes.
The root hash is a semantic commitment to its ordered prefix/child-hash pairs,
so history metadata such as device, parent, and timestamp does not change the
identity of an otherwise identical vault state. Every file's `hash` is Blake3
of its bytes; identical content across paths or devices is stored once.

Sync is moving these hashes around. Bytes only move when a hash refers to
content the receiver doesn't already have.

### What "the current state" means

Each vault on the server has a pointer file `vaults/<vault>/current` whose
contents hold the **current root hash**. A receipt-free head uses legacy hex.
Once a root outcome receipt exists, the versioned head stores the root and a
bounded set of device receipts together. Accepted root history lives in
`vaults/<vault>/roots/<hash>.bin` and can be used for diff and merge.
Re-entering an identical state reuses its semantic hash and preserves its first
valid history metadata. See [root head format](../crates/sync-server/src/root_head.rs).

### What a client sends

Legacy root publication uses `PUT /api/v1/root/{vault_id}` with a body that
starts with a **64-byte field** for the device's **verified parent root**,
followed by the proposed root's serialized bytes. The field holds the hash
in ASCII hex or 64 spaces for an empty parent. AEAD protects the whole body.

When supported by the server, the client uses `POST /api/v1/root-commit/{vault_id}`
with a durable mutation intent. The server publishes the current head and the
device's outcome receipt atomically. `root-outcome` queries and `root-cancel`
recover an ambiguous submission after a lost response. An old unaccepted
intent is fenced by the server incarnation after restart. See
[root outcome protocol](../crates/sync-server/src/root_outcome.rs) and
[client recovery](../plugin/src/root-recovery.ts).

Before pushing the root, the client uploads any chunks and content blobs the
server doesn't already have. `POST /api/v1/chunks/check`,
`/api/v1/content/check` and the negotiated bulk routes discover missing objects.

---

## 2. The two paths a push can take

When a push arrives, the server serializes publication under a per-vault lock,
validates the submitted tree and content references, then compares `current`
against the device's claimed `parent`.

```
              push(parent, new_root)
                        │
                        ▼
              ┌─────────────────────┐
   current?   │ get_current_root(v) │
              └────┬────────────┬───┘
                   │            │
              None │            │ Some(current)
                   ▼            ▼
        ┌──────────────┐    parent == current ?
        │ first push   │       │           │
        │   accept     │   yes │           │ no
        └──────────────┘       ▼           ▼
                          fast-forward   server-side
                            accept       three-way merge
```

Successful publication returns the following legacy `PutRootResponse` values.
The root-commit protocol wraps the result in a terminal outcome receipt.

| outcome        | shape                                             | meaning                                   |
|----------------|---------------------------------------------------|-------------------------------------------|
| first push     | `{ accepted: true, root_hash: … }`                | vault didn't exist; nothing to merge     |
| fast-forward   | `{ accepted: true, root_hash: … }`                | parent matched current; client was up-to-date |
| merge          | `{ merged: true, root_hash: …, conflicts, auto_resolved }` | divergent; server merged the trees |

The first push creates a Tree v1 vault. A valid fast-forward advances the
current root directly. For established vaults, the stale-tree guard can hold
publication for a deletion review. Tree format changes require explicit admin
activation or downgrade.

---

## 3. The server-side three-way merge

When the parent doesn't match the current root, the server has three roots
in hand:

- **base** — what both devices last agreed on (the parent the client sent)
- **side A** — the current server root (something else, by another device)
- **side B** — what this client just pushed

It runs `sync_core::merge::merge_versioned_trees`. Tree v1 operates at two
levels, directory prefix and file entry. Tree v2 loads ordered entries and
uses the same file-level and text-merge rules before building the current tree
format. See [merge implementation](../crates/sync-core/src/merge.rs).

### 3.1 Tree-level (per top-level prefix)

For every prefix that appears in any of the three roots:

| (base, A, B) state                | action                            | rationale                       |
|----------------------------------|-----------------------------------|---------------------------------|
| all three equal                   | keep base                         | nothing changed                 |
| A changed, B unchanged            | take A (auto-resolved)            | only one side changed           |
| B changed, A unchanged            | take B (auto-resolved)            | only one side changed           |
| both changed differently          | recurse into entries (see 3.2)    | needs file-by-file resolution   |
| prefix new in A only              | take A                            | added directory                 |
| prefix new in B only              | take B                            | added directory                 |
| prefix new in both                | recurse into entries with empty base | both added; per-file diff required |
| A deleted, B unchanged            | honour deletion                   | one-sided delete                |
| B deleted, A unchanged            | honour deletion                   | one-sided delete                |
| A deleted, B changed              | resolve each file against base   | **change beats delete**         |
| B deleted, A changed              | resolve each file against base    | **change beats delete**         |
| both deleted                      | stay deleted                      | no-op                           |

This decision is made on **directory prefixes** (`notes/`, `photos/`, root-
level `""`). Two devices touching different top-level directories never
reach the file-entry path — that's a fast win for the common case
("desktop edited notes/, phone added photos/").

### 3.2 File-entry level (when a prefix changed on both sides)

Both sides' chunks for the prefix are loaded into entry lists, sorted by
path, then walked path-by-path:

| (base, A, B) state                                        | action                                           |
|-----------------------------------------------------------|--------------------------------------------------|
| all three present, A.hash == base.hash == B.hash          | keep base                                        |
| A == base, B different                                    | take B (auto)                                    |
| B == base, A different                                    | take A (auto)                                    |
| both differ from base, A.hash == B.hash                   | keep A (identical edit)                           |
| both differ from base, A.hash != B.hash                   | attempt eligible text merge, otherwise **conflict recorded** and keep A |
| only A has it                                             | take A                                           |
| only B has it                                             | take B                                           |
| A and B both have it (no base entry), same hash           | take it (no conflict)                            |
| A and B both have it (no base entry), different hashes    | **conflict recorded** with `base_hash = 0…0`, keep A |
| A missing, B == base                                      | drop (A deleted, B didn't change → honour delete) |
| A missing, B != base                                      | take B (B's change beats A's delete)             |
| B missing, A == base                                      | drop (mirror)                                    |
| B missing, A != base                                      | take A                                           |
| only base has it (both deleted)                           | drop                                             |

The merged entries are written into a fresh tree, the new root is stored,
and `vaults/<vault>/current` advances atomically. The pushing client gets
back the merged hash and a list of conflicts to resolve client-side.

### 3.3 Why "change beats delete"

If a single device deletes a file you also edited, the edit must survive.
Otherwise an offline phone deleting a stale draft would silently delete the
desktop's hour of work the next time they sync. The rule is: a delete only
sticks if **the other side did not change the file**.

A concurrent modification and deletion is auto-resolved to the modified
version. The user may see the file reappear. This case produces no unresolved
file conflict in the merge response.

### 3.4 Why "same content add ≠ conflict"

Two devices independently typing identical content (templates, tag lines,
CI configs that get regenerated) hash to the same bytes. The merge layer
checks `A.hash == B.hash` before flagging a conflict, so these collide
into a single entry and produce no false positives.

### 3.5 The "winner" in a real conflict

When the merge has to flag a conflict, **side A's version wins the tree
slot** — A is the server's existing current root, so the visible vault
keeps moving. **Side B's content blob is still on the server** (the client
uploaded it before pushing the root). The `conflicts[]` array hands back
the path plus all three hashes (`base_hash`, `side_a_hash`, `side_b_hash`),
which gives the client everything it needs to materialize a resolution.

---

## 4. Content merge and visible conflict copies

When the base and both edited versions of a known text file are each below 1 MiB, the server fetches
strict UTF-8 base/A/B bytes and runs
`sync_core::conflict::three_way_text_merge`. Non-overlapping line edits produce
one merged content-addressed blob. Insertions preserve the adjacent base line,
and the output keeps each selected line’s original terminator, including a
missing final newline. Overlap, invalid UTF-8,
missing blobs, binary files, and chunked large files stay unresolved; side A
remains at the original tree path and the response carries all three hashes.
A reported storage read error aborts the merge before the server publishes a new root.

The pushing client preserves the exact losing side B from verified server objects
under a normal visible conflict-copy name. Names may use a device and timestamp
or a stable digest. If verified preservation cannot finish, the original push
remains journaled for recovery; a newer local file is not substituted for the
reviewed version. A completed copy is an ordinary vault file; check sync
activity to confirm its later publication.

`sync_rules.rs` contains policy types for future configurable binary handling;
merge outcomes do not use those unused strategies. The client preserves an
unresolved losing version as a conflict copy when it can verify it safely.

Use **Show sync conflicts** to open the available files and merge manually.
The bounded comparison is a snapshot and changes neither file. Save and check
the result before renaming or removing the conflict copy; it remains listed
while its conflict name is unchanged. **Keep both and close** leaves both files.

### Why this split (server tree merge + client file resolve)?

The server performs the deterministic small-text merge. Naming and
materializing the losing copy stays client-side because it is a vault-visible
operation that must pass through the same journal and local-edit safeguards as
any other file creation.

---

## 5. Transport guarantees

The server accepts conflict-resolution requests over the
[wire 0x03 envelope](transport.md) established with X25519 and ML-KEM-768.
Each request carries the bearer, a durable per-device sequence and the
semantic body inside the envelope.

- **Authentication and authorization** — after AEAD opening, the server
  validates the enclosed bearer token against the enrolled-device registry.
  Unknown tokens and revoked devices are rejected.
- **Replay protection** — AAD binds method+path, response AAD binds the exact
  request nonce, and the durable sliding sequence window rejects an exact
  same-endpoint replay. An envelope captured on
  `PUT /api/v1/chunk/aa…` cannot be replayed against `PUT /api/v1/chunk/bb…`
  or `GET /api/v1/chunk/aa…`. Verified by
  [`transport_security::cross_path_replay_is_rejected`](../crates/e2e-tests/tests/transport_security.rs).
- **Window-bounded forward secrecy** — the second DH uses a rotating,
  memory-only server key. Once its current/previous slots are dropped,
  stealing `box.key` alone does not open the captured ordinary traffic. See
  the precise limitations in the transport threat model.
- **Integrity** — bit-flips in the ciphertext (including the GCM tag) fail
  to decrypt; the server returns the constant 256-byte decoy and never
  reaches the handler.
- **Credential confidentiality** — ordinary sealed requests carry bearer
  tokens in the encrypted body. The network still exposes HTTP routes,
  traffic sizes and timing when TLS is absent.

The parent root prefix on `PUT /api/v1/root` and the device root prefix on
`POST /api/v1/diff` both ride **inside** the encrypted body for the same
reason — a header would be tamper-prone.

Public `GET /health` and `GET /api/v1/server-key` are outside the envelope.
Use certificate-verified HTTPS for remote first contact. The credential-free
`server-eph` exchange establishes the channel before the plugin sends a
registration code or receives its bearer. Returning devices use the saved
server key. See [WebSocket authentication and framing](transport.md).

---

## 6. Edge-case catalog

The matrix below is what the e2e suite verifies. Each row is one
deterministic answer the server gives, locked in by the named test.

### Sync correctness

| scenario                                                                 | server behaviour                          | test                                                                     |
|--------------------------------------------------------------------------|-------------------------------------------|---------------------------------------------------------------------------|
| First push (vault didn't exist)                                          | accept directly                           | `single_device::first_push_creates_vault_and_round_trips`                |
| Repeat push, parent matches current                                      | fast-forward                              | `single_device::fast_forward_push_with_correct_parent_is_accepted`        |
| `device_root = 0…0` on diff                                              | every file returned as `Added`            | `single_device::diff_against_zero_root_returns_full_inventory`            |
| `device_root == current` on diff                                         | in-sync (empty deltas)                    | `single_device::diff_at_current_root_returns_in_sync`                     |
| Hash mismatch on `PUT /chunk`                                            | 4xx, body not stored                      | `single_device::put_chunk_rejects_hash_mismatch`                          |
| `chunks/check` with mix of present/missing                               | only missing ones returned                | `single_device::chunks_check_filters_to_only_missing`                     |
| Two vaults same device                                                   | independent histories, no bleed           | `two_device_sync::vaults_are_isolated_between_ids`                        |

### Multi-device cooperative

| scenario                                                                 | server behaviour                          | test                                                                     |
|--------------------------------------------------------------------------|-------------------------------------------|---------------------------------------------------------------------------|
| A pushes, B pulls                                                        | B sees A's snapshot exactly               | `two_device_sync::b_pulls_state_a_pushed`                                 |
| A pushes, B pulls, B edits, B pushes (parent=A's root)                   | fast-forward                              | `two_device_sync::b_fast_forward_push_after_pulling_a`                    |
| A pushes twice, B (still on v1) pushes a different file                  | server merges; no conflicts               | `two_device_sync::b_stale_parent_triggers_server_merge`                   |

### Real divergence

| scenario                                                                 | server behaviour                          | test                                                                     |
|--------------------------------------------------------------------------|-------------------------------------------|---------------------------------------------------------------------------|
| A and B edit different files                                             | merged, no conflicts, auto_resolved ≥ 2   | `conflicts::modify_different_files_auto_resolves_no_conflict`             |
| A and B make incompatible edits to the same file                         | merged, conflict reported with all 3 hashes, A wins the tree slot and B's blob is preserved | `conflicts::modify_same_file_different_bytes_flags_conflict` |
| A and B add same path with same bytes                                    | merged, no conflict (hashes match)        | `conflicts::add_same_path_same_content_is_not_a_conflict`                 |
| A and B add same path with different bytes                               | merged, conflict reported with `base_hash = 0…0` | `conflicts::add_same_path_different_content_is_a_conflict`        |
| A modifies x.md, B deletes x.md                                          | merged, no conflict, A's modification kept | `conflicts::modify_beats_delete`                                          |
| A leaves x.md alone, B deletes x.md (with A having edited an unrelated file) | merged, deletion honoured              | `conflicts::delete_beats_unchanged`                                       |
| A adds notes/x, B adds photos/y                                          | merged, no conflict (different prefixes)  | `conflicts::changes_in_different_directories_no_conflict`                 |
| `GET /root` after a merge                                                | returns the merged root, hash matches put response | `conflicts::merged_root_is_retrievable_via_get_root`             |

### Auth + transport

| scenario                                                                 | server behaviour                          | test                                                                     |
|--------------------------------------------------------------------------|-------------------------------------------|---------------------------------------------------------------------------|
| Plaintext POST to a protected route                                      | wire 200 + constant 256-byte decoy         | `transport_security::plaintext_request_to_protected_endpoint_gets_constant_decoy` |
| Envelope encrypted to a forged server pubkey                             | constant decoy; client surfaces unauthorized | `transport_security::envelope_encrypted_against_wrong_pubkey_is_unauthorized` |
| Envelope decrypts but bearer is unknown                                  | encrypted semantic 401                    | `transport_security::unknown_bearer_status_is_encrypted`                  |
| Envelope signed for `/path1` replayed against `/path2`                   | constant decoy (AAD mismatch)             | `transport_security::cross_path_replay_is_rejected`                       |
| Envelope signed for `PUT` replayed via `X-Obsetync-Method: GET`          | constant decoy (AAD mismatch)             | `transport_security::cross_method_replay_is_rejected`                     |
| Exact envelope replayed to the same endpoint                             | encrypted semantic 401 replay             | `transport_security::exact_same_request_replay_is_rejected_once_opened`   |
| Single-byte tamper in ciphertext or tag                                  | constant decoy; blob not stored           | `transport_security::tampered_ciphertext_gets_decoy`                      |
| Wire byte 0 ≠ 0x03                                                        | constant decoy (BadVersion)               | `transport_security::bad_wire_version_gets_constant_decoy`                |
| HTTP ticket changed in transit                                            | sequence remains available                | `transport_security::tampered_hybrid_ticket_does_not_consume_request_sequence` |

### Enrollment lifecycle

| scenario                                                                 | server behaviour                          | test                                                                     |
|--------------------------------------------------------------------------|-------------------------------------------|---------------------------------------------------------------------------|
| Two enrollments, two devices                                             | distinct device_id + bearer; same server pubkey | `enrollment::enroll_two_devices_yields_distinct_credentials`        |
| Plaintext enrollment claim                                               | code remains available for a sealed claim | `enrollment::plaintext_enrollment_is_rejected_without_consuming_code`       |
| Bearer registered → first authenticated request                          | accepted                                  | `enrollment::enrolled_device_can_authenticate_against_sync_api`           |
| Claim a code that was never issued                                       | 400 with `Cache-Control: no-store`        | `enrollment::unknown_enrollment_code_is_rejected`                         |
| Claim the same code twice                                                | second claim 400 (file deleted on first claim) | `enrollment::claimed_code_cannot_be_reclaimed`                       |
| Claim one code concurrently                                             | exactly one 200 and one 400 | `enrollment::simultaneous_claims_have_one_winner` |
| Revoke device, then make a request with that bearer                      | encrypted semantic 403                    | `enrollment::revoked_device_is_forbidden`                                 |
| Enrollment older than 10 minutes                                         | claim rejected with 400, expired code purged | unit-tested in `crates/sync-server/src/enrollment.rs::tests`          |

---

## 7. Behaviour we deliberately do *not* support

These are the conscious limitations. They're not bugs:

- **No three-way base lookup beyond the parent.** When B pushes parent=X
  but `current = Y`, the server merges with `base = X`. It does not walk
  parent chains to find the lowest common ancestor of X and Y. If a client
  pushes a parent that isn't in the server's history at all, the server
  responds 400 "parent root not found in history — full rescan needed".
- **No clock-based last-writer-wins.** Different edits do not win based on
  mtime. The server can merge non-overlapping small text edits as described
  above; unresolved edits require a conflict copy.
- **Rename inference is intentionally conservative.** Diff emits `Renamed`
  only when a content hash has exactly one deleted path and one added path.
  Duplicate-content ambiguity remains delete+add; guessing there could move
  the wrong copy.
- **No partial-file merging beyond small strict-UTF-8 text three-way.** If two
  devices both change a binary or chunked large file, the pushing side is
  preserved as a visible conflict copy. The system does not attempt image or
  binary diffing.
- **Revocation happens after authenticated opening.** The bearer is inside
  the AEAD plaintext, so the server must open a structurally valid envelope
  before it can look up the device. It then refuses a revoked device with an
  encrypted semantic 403; pre-open failures remain the constant decoy.

---

## 8. Failure modes and recovery

| symptom                                                                  | likely cause                                                                  | what to do                                                  |
|--------------------------------------------------------------------------|-------------------------------------------------------------------------------|-------------------------------------------------------------|
| Client gets `400 parent root not found in history`                       | The required history is absent or unreadable                                  | Preserve the server data and the complete local vault and journal. Check the server and a verified backup before choosing recovery; do not assume an automatic full pull. |
| Client gets `merged: true, conflicts: [...]` with same path repeatedly   | A different device keeps editing that file faster than this one syncs         | Resolve the conflict locally, sync and verify the resulting snapshot. |
| `GET /root/<vault>` returns 404                                          | There is no current root at that vault endpoint                               | Check the server and vault ID; preserve local state and investigate missing server history before retrying. |
| `POST /diff` returns deltas referencing hashes the client doesn't have   | Normal — client now uploads/downloads via `/content/<hash>`                   | (Expected behaviour, not an error)                          |
| `PUT /chunk/<hash>` returns 4xx                                          | Hash in URL doesn't match Blake3 of body                                      | Recompute hash, retry                                       |
| `401 unauthorized` on every request                                      | Wrong server identity or credentials                                         | Preserve the local vault and journal. Verify the server identity with the operator. Reconnecting this vault requires the same server key. Use a separate local vault for a different server. |
| `403 forbidden` after authentication                                     | Enrolled device revoked or access refused                                    | Preserve local changes and verify device status with the operator. |

---

## 9. Running the verification suite

```sh
just build-image     # one-time: build obsetync/server:local
just e2e             # bring up isolated stack, run all e2e tests, tear down
```

Or hold the stack open while iterating:

```sh
just e2e-up                                  # stack stays up
cargo test -p e2e-tests --features e2e \
    -- --test-threads=1 --nocapture          # iterate freely
just e2e-logs                                # tail server logs
just e2e-down                                # preview the shared stack removal
# After checking the target, `just e2e-down e2e-down:obsetync-e2e` removes its volumes.
```

The unit-test suite (`cargo test --workspace`) covers the sync-core merge
algorithm, transport primitives, storage layout, devices, enrollment, error
mapping, and admin helpers in isolation. The e2e suite proves the whole
stack — Docker container + HTTP + real binary on a real volume — composes
the way the unit tests imply.

---

## 10. Where to look in the code

| concern                          | file                                                            |
|----------------------------------|-----------------------------------------------------------------|
| Merkle tree shape + hashing      | `crates/sync-core/src/chunk.rs`, `crates/sync-core/src/tree.rs` |
| Tree-level + entry-level merge   | `crates/sync-core/src/merge.rs`                                 |
| Text merge + conflict materialization | `crates/sync-core/src/merge.rs`, `…/conflict.rs`, `plugin/src/sync.ts` |
| Diff (root → root)               | `crates/sync-core/src/diff.rs`                                  |
| AEAD wire format                 | `crates/sync-server/src/secure.rs`, `docs/transport.md`         |
| Server-side merge orchestration  | [api.rs (`publish_root`)](../crates/sync-server/src/api.rs)      |
| Durable publication and outcomes | [root_head.rs](../crates/sync-server/src/root_head.rs), [root_outcome.rs](../crates/sync-server/src/root_outcome.rs) |
| Enrollment + bearer lookup       | `crates/sync-server/src/enrollment.rs`, `…/devices.rs`          |
| Storage layout on disk           | `crates/sync-server/src/storage.rs`                             |
| E2E truth-table tests            | `crates/e2e-tests/tests/`                                       |
