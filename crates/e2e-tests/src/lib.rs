//! End-to-end test harness against a running obsetync server.
//!
//! Connects over plain HTTP to the e2e docker stack on 127.0.0.1:27282 (sync)
//! and 127.0.0.1:27283 (admin). Reimplements the hybrid AEAD wire protocol
//! (X25519 + ML-KEM-768 + HKDF-SHA256 + AES-256-GCM) separately from
//! `sync-server::secure` — if both implementations share a bug the test would
//! pass wrongly. Specification: `docs/transport.md`.
//!
//! Layered API:
//!   - [`E2eEnv::from_env`]            connect to the running stack
//!   - [`E2eEnv::wait_for_health`]     block until /health responds
//!   - [`E2eEnv::enroll_device`]       admin: create code + claim → DeviceCreds
//!   - [`E2eEnv::revoke_device`]       admin: mark a device revoked
//!   - [`WireClient`]                  per-device sealed-envelope client
//!   - [`push_vault_snapshot`]         high-level: upload a `(path, bytes)` set
//!   - [`pull_vault_snapshot`]         high-level: download whatever's current
//!   - [`build_root_for_files`]        construct a Merkle root locally without
//!     touching the network — used for low-level
//!     conflict orchestration tests.

use aes_gcm::{
    aead::{Aead, Payload},
    Aes256Gcm, Key, KeyInit, Nonce,
};
use anyhow::{anyhow, bail, Context, Result};
use base64::prelude::*;
use hkdf::Hkdf;
use rand::TryRngCore;
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use sync_core::chunk::{FileEntry, InternalNode, LeafChunk, RootNode};
use sync_core::hash::{hash_bytes, hash_to_hex, hex_to_hash, FileHash};
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::Zeroizing;
mod hybrid;
pub use hybrid::mint_ws_ticket;
use hybrid::{send_envelope, HybridChannel};

// --- wire constants (mirror sync_server::secure) -----------------------------

pub const WIRE_VERSION: u8 = 0x03;
pub const NONCE_LEN: usize = 12;
pub const PUBKEY_LEN: usize = 32;
pub const KEY_LEN: usize = 32;
pub const TAG_LEN: usize = 16;
pub const BEARER_LEN: usize = 64;
pub const FINGERPRINT_LEN: usize = 8;
pub const SEQUENCE_LEN: usize = 8;
pub const REQUEST_HEADER_LEN: usize = 1 + NONCE_LEN + PUBKEY_LEN + FINGERPRINT_LEN + 92;
pub const RESPONSE_HEADER_LEN: usize = 1 + NONCE_LEN;

const INFO_C2S: &[u8] = b"obsetync/v3/c2s";
const INFO_S2C: &[u8] = b"obsetync/v3/s2c";
const AAD_PREFIX: &[u8] = b"obsetync/v3";
const ROOT_RECEIVE_MEMORY_RETRIES: usize = 2;
const ROOT_RECEIVE_MEMORY_MAX_RETRY_AFTER_SECS: u64 = 1;

/// Hex string for a 32-byte hash of all zeros — the "fresh client / no parent"
/// sentinel the server recognises when prepended to PUT /root and POST /diff.
pub const ZERO_HASH_HEX: &str = "0000000000000000000000000000000000000000000000000000000000000000";

// --- env / harness -----------------------------------------------------------

/// Connection details for a running e2e stack.
pub struct E2eEnv {
    pub base_url: String,  // sync API
    pub admin_url: String, // admin API
    pub http: reqwest::Client,
    pub admin_http: reqwest::Client,
}

impl E2eEnv {
    pub fn from_env() -> Self {
        let base_url =
            std::env::var("OBSETYNC_E2E_BASE").unwrap_or_else(|_| "http://127.0.0.1:27282".into());
        let admin_url =
            std::env::var("OBSETYNC_E2E_ADMIN").unwrap_or_else(|_| "http://127.0.0.1:27283".into());
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::ORIGIN,
            admin_url.parse().expect("test admin origin"),
        );
        let password = std::env::var("OBSETYNC_E2E_ADMIN_PASSWORD")
            .unwrap_or_else(|_| "synthetic-test-password-only".into());
        let basic = BASE64_STANDARD.encode(format!("admin:{password}"));
        let mut auth = reqwest::header::HeaderValue::from_str(&format!("Basic {basic}")).unwrap();
        auth.set_sensitive(true);
        headers.insert(reqwest::header::AUTHORIZATION, auth);
        Self {
            base_url,
            admin_url,
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("reqwest client"),
            admin_http: reqwest::Client::builder()
                .default_headers(headers)
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(10))
                .build()
                .expect("admin client"),
        }
    }

    /// Block until /health responds 200 or timeout elapses.
    pub async fn wait_for_health(&self, timeout: Duration) -> Result<()> {
        let health = format!("{}/health", self.base_url);
        tokio::time::timeout(timeout, async {
            loop {
                if let Ok(response) = self.http.get(&health).send().await {
                    if response.status() == StatusCode::OK {
                        return;
                    }
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await
        .with_context(|| format!("server did not become healthy within {timeout:?}"))
    }

    /// Create an unclaimed code through the same form used by the operator.
    pub async fn create_enrollment_code(&self, device_name: &str) -> Result<String> {
        // 1. POST /admin/devices/new (form-urlencoded) — issues a code, returns HTML
        //    embedding the code. Parse the code out.
        let form = [("device_name", device_name)];
        let resp = self
            .admin_http
            .post(format!("{}/admin/devices/new", self.admin_url))
            .form(&form)
            .send()
            .await
            .context("POST /admin/devices/new")?;
        let status = resp.status();
        let html = resp.text().await?;
        if !status.is_success() {
            bail!("admin returned {}: {}", status, html);
        }
        parse_enrollment_code(&html)
            .context("could not find enrollment code in admin HTML response")
    }

    /// Create an enrollment via the admin form, then claim the code.
    /// Returns full credentials including the server's pinned X25519 pubkey.
    pub async fn enroll_device(&self, device_name: &str) -> Result<DeviceCreds> {
        let code = self.create_enrollment_code(device_name).await?;
        let pin = hybrid::server_pin(self).await?;
        let resp = self.claim_with_pin(&pin, &code, device_name).await?;
        let status = resp.status;
        let body = String::from_utf8(resp.body)?;
        if !status.is_success() {
            bail!("claim returned {}: {}", status, body);
        }

        let bundle: EnrollmentBundle =
            serde_json::from_str(&body).context("parsing enrollment bundle JSON")?;
        let pub_bytes = BASE64_STANDARD
            .decode(&bundle.server_box_pub)
            .context("decoding server_box_pub base64")?;
        if pub_bytes.len() != PUBKEY_LEN {
            bail!("server_box_pub is {} bytes, expected 32", pub_bytes.len());
        }
        let mut arr = [0u8; PUBKEY_LEN];
        arr.copy_from_slice(&pub_bytes);
        if bundle.wire_version != "0x03" {
            bail!(
                "server enrollment returned unsupported wire version {}",
                bundle.wire_version
            );
        }
        if arr != *pin.as_bytes() {
            bail!("enrollment server pin changed");
        }
        Ok(DeviceCreds {
            code,
            device_id: bundle.device_id,
            device_name: bundle.device_name,
            bearer: bundle.bearer_token,
            server_box_pub: PublicKey::from(arr),
        })
    }

    pub async fn claim_code(&self, code: &str, device_name: &str) -> Result<RawResponse> {
        let pin = hybrid::server_pin(self).await?;
        self.claim_with_pin(&pin, code, device_name).await
    }

    async fn claim_with_pin(
        &self,
        pin: &PublicKey,
        code: &str,
        device_name: &str,
    ) -> Result<RawResponse> {
        let channel = HybridChannel::open(&self.http, &self.base_url, pin).await?;
        let path = "/api/v1/enrollment/claim";
        let body = serde_json::to_vec(&serde_json::json!({"code":code,"device_name":device_name}))?;
        let sealed = channel.seal("POST", path, &body)?;
        Ok(
            send_envelope(&self.http, &self.base_url, &sealed, "POST", path)
                .await?
                .response,
        )
    }

    /// Mark a device revoked via the admin endpoint.
    pub async fn revoke_device(&self, device_id: &str) -> Result<()> {
        let resp = self
            .admin_http
            .post(format!(
                "{}/admin/devices/{}/revoke",
                self.admin_url, device_id
            ))
            .send()
            .await?;
        // Admin redirects on success; treat any 2xx/3xx as ok.
        let s = resp.status();
        if s.is_success() || s.is_redirection() {
            Ok(())
        } else {
            let body = resp.text().await.unwrap_or_default();
            bail!("revoke failed: {} — {}", s, body);
        }
    }
}

#[derive(Debug, Clone)]
pub struct DeviceCreds {
    pub code: String,
    pub device_id: String,
    pub device_name: String,
    pub bearer: String,
    pub server_box_pub: PublicKey,
}

#[derive(Deserialize)]
struct EnrollmentBundle {
    device_name: String,
    device_id: String,
    bearer_token: String,
    server_box_pub: String,
    wire_version: String,
}

fn parse_enrollment_code(html: &str) -> Option<String> {
    let code = html
        .split_once("<code class=\"code\">")?
        .1
        .split_once("</code>")?
        .0;
    let bytes = code.as_bytes();
    if bytes.len() == 9
        && bytes[..4].iter().all(u8::is_ascii_uppercase)
        && bytes[4] == b'-'
        && bytes[5..].iter().all(u8::is_ascii_digit)
    {
        Some(code.to_string())
    } else {
        None
    }
}

// --- WireClient — per-device encrypted-envelope HTTP client ------------------

/// A client bound to one set of device credentials and a fresh hybrid channel.
pub struct WireClient {
    base_url: String,
    creds: DeviceCreds,
    http: reqwest::Client,
    sequence: AtomicU64,
    channel: tokio::sync::OnceCell<HybridChannel>,
}

/// Captured transport-v3 request used by replay/tamper end-to-end tests.
pub struct SealedRequest {
    wire_body: Vec<u8>,
    ikm: Zeroizing<Vec<u8>>,
    bootstrap: bool,
    nonce_req: [u8; NONCE_LEN],
}

impl SealedRequest {
    pub fn corrupt_last_byte(&mut self) {
        if let Some(last) = self.wire_body.last_mut() {
            *last ^= 1;
        }
    }

    pub fn corrupt_ticket(&mut self) {
        self.wire_body[1 + NONCE_LEN + PUBKEY_LEN + FINGERPRINT_LEN] ^= 1;
    }
}

impl WireClient {
    pub fn new(env: &E2eEnv, creds: DeviceCreds) -> Self {
        Self {
            base_url: env.base_url.clone(),
            creds,
            http: env.http.clone(),
            sequence: AtomicU64::new(1),
            channel: tokio::sync::OnceCell::new(),
        }
    }

    pub fn creds(&self) -> &DeviceCreds {
        &self.creds
    }

    /// Send a sealed envelope. `semantic_method` is what the server sees after
    /// envelope decryption (PUT/GET/POST/etc); the wire method is always POST.
    pub async fn raw(&self, semantic_method: &str, path: &str, body: &[u8]) -> Result<RawResponse> {
        let sealed = self.seal_for_test(semantic_method, path, body).await?;
        self.send_sealed_for_test(&sealed, semantic_method, path)
            .await
    }

    pub async fn seal_for_test(
        &self,
        semantic_method: &str,
        path: &str,
        body: &[u8],
    ) -> Result<SealedRequest> {
        if self.creds.bearer.len() != BEARER_LEN {
            bail!("invalid bearer length");
        }
        let sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
        let channel = self
            .channel
            .get_or_try_init(|| {
                HybridChannel::open(&self.http, &self.base_url, &self.creds.server_box_pub)
            })
            .await?;
        let mut plaintext =
            Zeroizing::new(Vec::with_capacity(BEARER_LEN + SEQUENCE_LEN + body.len()));
        plaintext.extend_from_slice(self.creds.bearer.as_bytes());
        plaintext.extend_from_slice(&sequence.to_be_bytes());
        plaintext.extend_from_slice(body);
        channel.seal(semantic_method, path, &plaintext)
    }

    pub async fn send_sealed_for_test(
        &self,
        sealed: &SealedRequest,
        semantic_method: &str,
        path: &str,
    ) -> Result<RawResponse> {
        Ok(self
            .send_sealed(sealed, semantic_method, path)
            .await?
            .response)
    }

    async fn send_sealed(
        &self,
        sealed: &SealedRequest,
        semantic_method: &str,
        path: &str,
    ) -> Result<SealedResponse> {
        send_envelope(&self.http, &self.base_url, sealed, semantic_method, path).await
    }

    pub async fn get_root(&self, vault_id: &str) -> Result<RootNode> {
        let r = self
            .raw("GET", &format!("/api/v1/root/{}", vault_id), &[])
            .await?;
        if !r.status.is_success() {
            bail!(
                "get_root: {} — {}",
                r.status,
                String::from_utf8_lossy(&r.body)
            );
        }
        Ok(RootNode::deserialize(&r.body)?)
    }

    /// PUT /api/v1/root/{vault}. Body layout: 64-byte ASCII parent_hex prefix,
    /// then the FlatBuffers RootNode bytes. Server compares parent against
    /// current; mismatch triggers a three-way merge.
    pub async fn put_root(
        &self,
        vault_id: &str,
        root: &RootNode,
        parent_hex: &str,
    ) -> Result<PutRootResponse> {
        let (response, _) = self
            .put_root_with_receive_memory_retry(vault_id, root, parent_hex, 0)
            .await?;
        Ok(response)
    }

    /// PUT a root with a bounded retry for the transport-v3 middleware's
    /// plaintext receive-memory backpressure response. The exact sealed
    /// request is reused because this 503 is emitted before decryption and
    /// replay admission. Transport errors, encrypted semantic 503s, and any
    /// response without the receive-memory marker are never retried.
    pub async fn put_root_with_receive_memory_retry(
        &self,
        vault_id: &str,
        root: &RootNode,
        parent_hex: &str,
        max_retries: usize,
    ) -> Result<(PutRootResponse, usize)> {
        if parent_hex.len() != 64 {
            bail!("parent_hex must be 64 chars, got {}", parent_hex.len());
        }
        let mut body = Vec::with_capacity(64 + 256);
        body.extend_from_slice(parent_hex.as_bytes());
        body.extend_from_slice(&root.serialize());
        let path = format!("/api/v1/root/{}", vault_id);
        let sealed = self.seal_for_test("PUT", &path, &body).await?;
        let retry_limit = max_retries.min(ROOT_RECEIVE_MEMORY_RETRIES);
        let mut retries = 0;

        let r = loop {
            let response = self.send_sealed(&sealed, "PUT", &path).await?;
            match response.receive_memory_retry_after {
                Some(delay) if retries < retry_limit => {
                    retries += 1;
                    tokio::time::sleep(delay).await;
                }
                _ => break response.response,
            }
        };
        if !r.status.is_success() {
            bail!(
                "put_root: {} after {} receive-memory retries — {}",
                r.status,
                retries,
                String::from_utf8_lossy(&r.body)
            );
        }
        let resp: PutRootResponse =
            serde_json::from_slice(&r.body).context("parsing put_root JSON")?;
        Ok((resp, retries))
    }

    pub async fn post_diff(&self, vault_id: &str, device_root_hex: &str) -> Result<DiffResponse> {
        if device_root_hex.len() != 64 {
            bail!("device_root_hex must be 64 chars");
        }
        let r = self
            .raw(
                "POST",
                &format!("/api/v1/diff/{}", vault_id),
                device_root_hex.as_bytes(),
            )
            .await?;
        // Wire v2 carries the semantic status inside the encrypted payload,
        // so an in-sync response remains 304 after the outer HTTP 200 is
        // opened. Accept an empty JSON array as the wire-v1 compatibility
        // representation too.
        if r.status == StatusCode::NOT_MODIFIED {
            return Ok(DiffResponse::InSync);
        }
        if !r.status.is_success() {
            bail!(
                "post_diff: {} — {}",
                r.status,
                String::from_utf8_lossy(&r.body)
            );
        }
        let text = std::str::from_utf8(&r.body)?;
        if text.trim() == "[]" {
            return Ok(DiffResponse::InSync);
        }
        let deltas: Vec<WireDelta> =
            serde_json::from_slice(&r.body).context("parsing diff response JSON")?;
        Ok(DiffResponse::Deltas(deltas))
    }

    pub async fn put_chunk(&self, hash: &FileHash, bytes: &[u8]) -> Result<()> {
        let path = format!("/api/v1/chunk/{}", hash_to_hex(hash));
        let r = self.raw("PUT", &path, bytes).await?;
        if !r.status.is_success() {
            bail!(
                "put_chunk: {} — {}",
                r.status,
                String::from_utf8_lossy(&r.body)
            );
        }
        Ok(())
    }

    pub async fn get_chunk(&self, hash: &FileHash) -> Result<Vec<u8>> {
        let path = format!("/api/v1/chunk/{}", hash_to_hex(hash));
        let r = self.raw("GET", &path, &[]).await?;
        if !r.status.is_success() {
            bail!(
                "get_chunk: {} — {}",
                r.status,
                String::from_utf8_lossy(&r.body)
            );
        }
        Ok(r.body)
    }

    pub async fn put_content(&self, hash: &FileHash, bytes: &[u8]) -> Result<()> {
        let path = format!("/api/v1/content/{}", hash_to_hex(hash));
        let r = self.raw("PUT", &path, bytes).await?;
        if !r.status.is_success() {
            bail!(
                "put_content: {} — {}",
                r.status,
                String::from_utf8_lossy(&r.body)
            );
        }
        Ok(())
    }

    pub async fn get_content(&self, hash: &FileHash) -> Result<Vec<u8>> {
        let path = format!("/api/v1/content/{}", hash_to_hex(hash));
        let r = self.raw("GET", &path, &[]).await?;
        if !r.status.is_success() {
            bail!(
                "get_content: {} — {}",
                r.status,
                String::from_utf8_lossy(&r.body)
            );
        }
        Ok(r.body)
    }

    pub async fn chunks_check(&self, hashes: &[FileHash]) -> Result<Vec<String>> {
        let payload: Vec<String> = hashes.iter().map(hash_to_hex).collect();
        let body = serde_json::to_vec(&payload)?;
        let r = self.raw("POST", "/api/v1/chunks/check", &body).await?;
        if !r.status.is_success() {
            bail!("chunks_check: {}", r.status);
        }
        #[derive(Deserialize)]
        struct CheckResp {
            needed: Vec<String>,
        }
        let resp: CheckResp = serde_json::from_slice(&r.body)?;
        Ok(resp.needed)
    }
}

pub struct RawResponse {
    pub status: StatusCode,
    pub body: Vec<u8>,
    pub headers: reqwest::header::HeaderMap,
}

struct SealedResponse {
    response: RawResponse,
    receive_memory_retry_after: Option<Duration>,
}

fn receive_memory_retry_after(
    status: StatusCode,
    headers: &reqwest::header::HeaderMap,
) -> Option<Duration> {
    if status != StatusCode::SERVICE_UNAVAILABLE
        || headers.get("x-obsetync-backpressure")?.to_str().ok()? != "receive-memory"
    {
        return None;
    }
    let seconds = headers
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .parse::<u64>()
        .ok()?;
    if seconds > ROOT_RECEIVE_MEMORY_MAX_RETRY_AFTER_SECS {
        return None;
    }
    Some(Duration::from_secs(seconds))
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PutRootResponse {
    #[serde(default)]
    pub accepted: bool,
    #[serde(default)]
    pub merged: bool,
    pub root_hash: String,
    #[serde(default)]
    pub conflicts: Vec<FileConflictWire>,
    #[serde(default)]
    pub auto_resolved: usize,
    /// Same-file two-sided text edits merged at the content level (1.5.0+).
    #[serde(default)]
    pub text_merged: usize,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FileConflictWire {
    pub path: String,
    pub base_hash: String,
    pub side_a_hash: String,
    pub side_b_hash: String,
}

#[derive(Debug, Clone)]
pub enum DiffResponse {
    InSync,
    Deltas(Vec<WireDelta>),
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum WireDelta {
    Added {
        path: String,
        hash: String,
        size: u64,
    },
    Modified {
        path: String,
        hash: String,
        size: u64,
    },
    Deleted {
        path: String,
    },
    Renamed {
        path: String,
        old_path: String,
        hash: String,
    },
}

// --- AEAD wire format (independent reimplementation) ------------------------

fn build_aad(method: &str, path: &str) -> Vec<u8> {
    let mut aad = Vec::with_capacity(AAD_PREFIX.len() + 2 + method.len() + path.len());
    aad.extend_from_slice(AAD_PREFIX);
    aad.push(b' ');
    aad.extend_from_slice(method.as_bytes());
    aad.push(b' ');
    aad.extend_from_slice(path.as_bytes());
    aad
}

fn hkdf_key(shared: &[u8], nonce: &[u8], info: &[u8]) -> [u8; KEY_LEN] {
    let hk = Hkdf::<Sha256>::new(Some(nonce), shared);
    let mut out = [0u8; KEY_LEN];
    hk.expand(info, &mut out).expect("HKDF 32 bytes");
    out
}

// --- High-level vault helpers ------------------------------------------------

/// Build a production V1 tree and collect the index chunks needed for upload.
pub async fn build_root_for_files(
    vault_id: &str,
    device_id: &str,
    files: &[(String, Vec<u8>)],
) -> Result<(RootNode, Vec<(FileHash, Vec<u8>)>)> {
    let entries = files
        .iter()
        .map(|(path, content)| {
            FileEntry::new(path.clone(), hash_bytes(content), 0, content.len() as u64)
        })
        .collect();
    let store = sync_core::store::MemoryChunkStore::new();
    let mut root = sync_core::tree::build_tree(&store, entries, vault_id, device_id).await?;
    root.created_ms = 0; // Repeated fixture builds must serialize identically.
    let mut hashes = store.all_chunk_hashes();
    hashes.sort_unstable();
    let mut chunks = Vec::with_capacity(hashes.len());
    for hash in hashes {
        chunks.push((
            hash,
            store.get_chunk(&hash).context("missing fixture chunk")?,
        ));
    }
    Ok((root, chunks))
}

/// High-level: push a snapshot of `files` as the new root for `vault_id`.
///   - `parent_hex` should be ZERO_HASH_HEX for first-time push, else the
///     hex of the device's last-seen root.
///
/// Uploads content blobs, index chunks, then the root itself.
/// Returns the parsed PutRootResponse so callers can assert merge/conflict info.
pub async fn push_vault_snapshot(
    client: &WireClient,
    vault_id: &str,
    files: &[(String, Vec<u8>)],
    parent_hex: &str,
) -> Result<(RootNode, PutRootResponse)> {
    let (root, response, _) =
        push_vault_snapshot_with_root_retries(client, vault_id, files, parent_hex, 0).await?;
    Ok((root, response))
}

/// Concurrency-test variant of [`push_vault_snapshot`] that retries only the
/// server's explicit pre-receive memory-pressure response.
pub async fn push_vault_snapshot_with_receive_memory_retry(
    client: &WireClient,
    vault_id: &str,
    files: &[(String, Vec<u8>)],
    parent_hex: &str,
) -> Result<(RootNode, PutRootResponse, usize)> {
    push_vault_snapshot_with_root_retries(
        client,
        vault_id,
        files,
        parent_hex,
        ROOT_RECEIVE_MEMORY_RETRIES,
    )
    .await
}

async fn push_vault_snapshot_with_root_retries(
    client: &WireClient,
    vault_id: &str,
    files: &[(String, Vec<u8>)],
    parent_hex: &str,
    max_root_retries: usize,
) -> Result<(RootNode, PutRootResponse, usize)> {
    let (mut root, chunks) =
        build_root_for_files(vault_id, &client.creds.device_name, files).await?;
    if parent_hex != ZERO_HASH_HEX {
        root.parent_hash = Some(hex_to_hash(parent_hex)?);
    }

    for (path, content) in files {
        let hash = hash_bytes(content);
        client
            .put_content(&hash, content)
            .await
            .with_context(|| format!("upload content for {path}"))?;
    }

    // Upload index chunks (LeafChunk bytes etc).
    for (hash, bytes) in &chunks {
        client.put_chunk(hash, bytes).await?;
    }

    let (resp, retries) = client
        .put_root_with_receive_memory_retry(vault_id, &root, parent_hex, max_root_retries)
        .await?;
    Ok((root, resp, retries))
}

/// High-level: pull every file currently visible at `vault_id` as
/// (path, bytes). Walks the root → child chunks → entries → content blobs.
pub async fn pull_vault_snapshot(
    client: &WireClient,
    vault_id: &str,
) -> Result<Vec<(String, Vec<u8>)>> {
    let root = client.get_root(vault_id).await?;
    let mut out = Vec::new();
    for (_prefix, child_hash) in &root.children {
        let bytes = client.get_chunk(child_hash).await?;
        let entries = if let Ok(leaf) = LeafChunk::deserialize(&bytes) {
            leaf.entries
        } else if let Ok(node) = InternalNode::deserialize(&bytes) {
            // V1 groups with multiple leaves use one directory-level internal node.
            let mut all = Vec::new();
            for (_, sub_hash) in node.children {
                let sub = client.get_chunk(&sub_hash).await?;
                let leaf = LeafChunk::deserialize(&sub)?;
                all.extend(leaf.entries);
            }
            all
        } else {
            bail!("could not deserialize child chunk as Leaf or Internal");
        };
        for e in entries {
            let content = client.get_content(&e.hash).await?;
            out.push((e.path, content));
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

/// Generate a unique vault id for a test so tests can run sequentially in the
/// same container without colliding on vault state.
pub fn unique_vault_id(prefix: &str) -> String {
    let mut bytes = [0u8; 8];
    rand::rngs::OsRng.try_fill_bytes(&mut bytes).unwrap();
    format!("{}-{}", prefix, hex::encode(bytes))
}

/// Convenience: bring up a fresh harness, wait for /health, return env.
/// Most test files start with this.
pub async fn harness() -> E2eEnv {
    let env = E2eEnv::from_env();
    env.wait_for_health(Duration::from_secs(30))
        .await
        .expect("/health did not respond — is `just e2e-up` running?");
    env
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::{HeaderMap, HeaderValue, RETRY_AFTER};

    #[tokio::test]
    async fn health_wait_rejects_no_content_and_bounds_a_stalled_request() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let env = E2eEnv {
            base_url: format!("http://{}", listener.local_addr().unwrap()),
            admin_url: String::new(),
            http: reqwest::Client::builder().no_proxy().build().unwrap(),
            admin_http: reqwest::Client::new(),
        };
        let peer = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            assert!(socket.read(&mut request).await.unwrap() > 0);
            socket
                .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            // Keep the listener open so a retry can connect but receives no reply.
        };
        let (_, result) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(peer, env.wait_for_health(Duration::from_millis(500)))
        })
        .await
        .expect("a stalled request exceeded the health deadline");
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("did not become healthy"));
    }

    #[tokio::test]
    async fn wide_snapshot_contains_the_internal_node_and_all_leaf_entries() {
        let files: Vec<_> = (0..=sync_core::tree::TARGET_CHUNK_ENTRIES)
            .map(|i| (format!("wide/{i:05}.md"), i.to_string().into_bytes()))
            .collect();
        let (root, chunks) = build_root_for_files("vault", "device", &files)
            .await
            .unwrap();
        assert_eq!(root.total_files, files.len() as u64);
        let chunks: std::collections::HashMap<_, _> = chunks.into_iter().collect();
        assert_eq!(chunks.len(), 3);
        let node = InternalNode::deserialize(&chunks[&root.children[0].1]).unwrap();
        let mut entries = Vec::new();
        for (_, hash) in node.children {
            entries.extend(LeafChunk::deserialize(&chunks[&hash]).unwrap().entries);
        }
        assert_eq!(entries.len(), files.len());
        for (entry, (path, content)) in entries.iter().zip(files) {
            assert_eq!(entry.path, path);
            assert_eq!(entry.hash, hash_bytes(&content));
        }
    }

    #[tokio::test]
    async fn snapshot_stops_after_first_content_upload_failure() {
        // Invalid URL makes the transport fail locally before any network I/O.
        let env = E2eEnv {
            base_url: "invalid-url".into(),
            admin_url: String::new(),
            http: reqwest::Client::new(),
            admin_http: reqwest::Client::new(),
        };
        let public = PublicKey::from(&StaticSecret::from([42; KEY_LEN]));
        let client = WireClient::new(
            &env,
            DeviceCreds {
                code: String::new(),
                device_id: "fixture".into(),
                device_name: "fixture".into(),
                bearer: "0".repeat(BEARER_LEN),
                server_box_pub: public,
            },
        );
        let error = push_vault_snapshot(
            &client,
            "fixture",
            &[("first.md".into(), vec![1]), ("next.md".into(), vec![2])],
            ZERO_HASH_HEX,
        )
        .await
        .unwrap_err();
        assert_eq!(
            client.sequence.load(Ordering::Relaxed),
            2,
            "only the first request may be attempted"
        );
        assert!(error.to_string().contains("first.md"));
    }

    #[test]
    fn enrollment_code_comes_only_from_the_code_element() {
        assert_eq!(
            parse_enrollment_code(
                "<strong>ABCD-1234</strong><code class=\"code\">WXYZ-9876</code>"
            ),
            Some("WXYZ-9876".into())
        );
        for html in [
            "ABCD-1234",
            "<code>ABCD-1234</code>",
            "<code class=\"code\">ABCD-12345</code>",
            "<code class=\"code\">abcd-1234</code>",
            "<code class=\"code\">ABCD-1234",
            "<code class=\"code\">éBCD-1234</code>",
        ] {
            assert_eq!(parse_enrollment_code(html), None, "{html}");
        }
        assert_eq!(
            parse_enrollment_code("<code class=\"code\">ABCD-1234</code>"),
            Some("ABCD-1234".into())
        );
    }

    fn receive_memory_headers(retry_after: &'static str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-obsetync-backpressure",
            HeaderValue::from_static("receive-memory"),
        );
        headers.insert(RETRY_AFTER, HeaderValue::from_static(retry_after));
        headers
    }

    #[test]
    fn retry_after_requires_exact_pre_receive_pressure_response() {
        let headers = receive_memory_headers("1");
        assert_eq!(
            receive_memory_retry_after(StatusCode::SERVICE_UNAVAILABLE, &headers),
            Some(Duration::from_secs(1))
        );
        assert_eq!(
            receive_memory_retry_after(StatusCode::TOO_MANY_REQUESTS, &headers),
            None,
            "other statuses must not be retried"
        );

        let mut wrong_pressure = headers.clone();
        wrong_pressure.insert(
            "x-obsetync-backpressure",
            HeaderValue::from_static("storage-writer"),
        );
        assert_eq!(
            receive_memory_retry_after(StatusCode::SERVICE_UNAVAILABLE, &wrong_pressure),
            None,
            "other 503 classes must not be retried"
        );
    }

    #[test]
    fn retry_after_must_be_present_valid_and_within_budget() {
        assert_eq!(
            receive_memory_retry_after(
                StatusCode::SERVICE_UNAVAILABLE,
                &receive_memory_headers("2")
            ),
            None,
            "a server delay beyond the bounded test budget must fail fast"
        );
        assert_eq!(
            receive_memory_retry_after(
                StatusCode::SERVICE_UNAVAILABLE,
                &receive_memory_headers("invalid")
            ),
            None
        );

        let mut missing = receive_memory_headers("1");
        missing.remove(RETRY_AFTER);
        assert_eq!(
            receive_memory_retry_after(StatusCode::SERVICE_UNAVAILABLE, &missing),
            None
        );
    }
}
