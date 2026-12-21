//! HTTP wire v3 and sealed WebSocket frames.
//!
//! POST /api/v1/server-eph uses the pinned X25519 server key and a zero
//! fingerprint. The only request plaintext is a raw ML-KEM-768 public key.
//! The sealed reply carries a rotating X25519 public key, an ML-KEM ciphertext
//! and an opaque ticket bound to this client and rotation slot.
//!
//! ```text
//! request  = 03 || nonce12 || client_pub32 || fingerprint8 || [ticket92]
//!               || ciphertext || tag16
//! response = 03 || nonce12 || ciphertext || tag16
//! ```
//!
//! Every request after bootstrap requires the ticket. Its key material is
//! static DH || rotating DH || ML-KEM shared secret || KEM transcript digest.
//! HKDF-SHA256 uses each message's nonce as salt and a directional label.
//! AAD authenticates the semantic method and path, plus the original request
//! nonce for responses. The sealed enrollment claim has no bearer. All other
//! application requests include the bearer and a big-endian sequence number.
//! See `../../../docs/transport.md`.

use aes_gcm::aead::{Aead, AeadInPlace, Payload};
use aes_gcm::{Aes256Gcm, Key, KeyInit, Nonce};
use hkdf::Hkdf;
use sha2::Sha256;
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::{Zeroize, ZeroizeOnDrop, Zeroizing};

use crate::eph_rotation::{EphKeyMaterial, EphState, BOOTSTRAP_FINGERPRINT, FINGERPRINT_LEN};
use crate::kem;

pub const WIRE_VERSION: u8 = 0x03;
pub const NONCE_LEN: usize = 12; // AES-GCM-96
pub const PUBKEY_LEN: usize = 32;
pub const KEY_LEN: usize = 32;
pub const TAG_LEN: usize = 16;
pub const BEARER_LEN: usize = 64; // 32 random bytes, hex-encoded ASCII

const COMMON_HEADER_LEN: usize = 1 + NONCE_LEN + PUBKEY_LEN + FINGERPRINT_LEN;
pub const HTTP_TICKET_LEN: usize = NONCE_LEN + kem::MATERIAL_BYTES + TAG_LEN;
pub const BOOTSTRAP_REQUEST_LEN: usize = COMMON_HEADER_LEN + kem::PUBLIC_BYTES + TAG_LEN;
pub const REQUEST_HEADER_LEN: usize = COMMON_HEADER_LEN + HTTP_TICKET_LEN;
pub const RESPONSE_HEADER_LEN: usize = 1 + NONCE_LEN; // 13
pub const SEQUENCE_LEN: usize = 8;
/// A claim can have an empty payload at the transport layer.
pub const MIN_REQUEST_LEN: usize = REQUEST_HEADER_LEN + TAG_LEN;

const INFO_C2S: &[u8] = b"obsetync/v3/c2s";
const INFO_S2C: &[u8] = b"obsetync/v3/s2c";
const INFO_C2S_BOOT: &[u8] = b"obsetync/v3/c2s-boot";
const INFO_S2C_BOOT: &[u8] = b"obsetync/v3/s2c-boot";
const AAD_PREFIX: &[u8] = b"obsetync/v3";
const TICKET_AAD_PREFIX: &[u8] = b"obsetync/v3/http-ticket";
pub const BOOTSTRAP_PATH: &str = "/api/v1/server-eph";
pub const ENROLLMENT_PATH: &str = "/api/v1/enrollment/claim";

#[derive(Debug, thiserror::Error)]
pub enum SecureError {
    #[error("wire body too short: {0} bytes, need at least {1}")]
    TooShort(usize, usize),
    #[error("unsupported wire version {0}")]
    BadVersion(u8),
    #[error("AEAD decryption failed (tampered, wrong key, or replay with wrong AAD)")]
    AeadOpen,
    #[error("AEAD encryption failed: {0}")]
    AeadSeal(String),
    #[error("bad ephemeral public key length")]
    BadPubkey,
    #[error("plaintext too short to contain bearer token")]
    MissingBearer,
    #[error("bearer token in plaintext is not valid UTF-8")]
    BadBearer,
    #[error("bearer token is not 64 hexadecimal ASCII characters")]
    BadBearerFormat,
    #[error("plaintext too short to contain sequence number")]
    MissingSequence,
    #[error("server ephemeral fingerprint is unknown")]
    UnknownFingerprint,
    #[error("X25519 peer key produced a non-contributory shared secret")]
    NonContributoryKey,
    #[error("bootstrap fingerprint is not valid for this endpoint")]
    InvalidBootstrapPath,
    #[error("bootstrap requires exactly one ML-KEM-768 public key")]
    InvalidBootstrapBody,
    #[error("enrollment requires a sealed POST")]
    InvalidEnrollmentMethod,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportMode {
    Default,
    Bootstrap,
    Enrollment,
}

/// A request the server has decrypted successfully. The caller validates
/// `bearer_token`, then passes `inner_body` to the actual route handler.
/// `key_material` is reused by [`encrypt_response`] so the response
/// reuses the same ECDH result — no second key exchange needed.
pub struct DecryptedRequest {
    pub bearer_token: String,
    pub sequence: u64,
    pub inner_body: Vec<u8>,
    /// Public half of the client's per-process HTTP channel. It is not a
    /// credential, but it is a stable, authenticated session identifier:
    /// every request carrying it proved possession of the matching private
    /// key by opening the AEAD envelope. Capability reports are bound to this
    /// value so downgrading a plugin cannot inherit a newer process' feature
    /// declaration merely by reusing the same enrolled device identity.
    pub client_session: [u8; PUBKEY_LEN],
    /// Hybrid channel IKM is 128 bytes. Bootstrap uses only the static DH.
    pub key_material: Zeroizing<Vec<u8>>,
    pub mode: TransportMode,
    /// Nonce of the request envelope — [`encrypt_response`] folds it into the
    /// response AAD so the answer is bound to exactly this request.
    pub nonce_req: [u8; NONCE_LEN],
}

impl Drop for DecryptedRequest {
    fn drop(&mut self) {
        self.bearer_token.zeroize();
        self.inner_body.zeroize();
        self.key_material.zeroize();
    }
}

fn build_aad(method: &str, path: &str) -> Vec<u8> {
    let mut aad = Vec::with_capacity(AAD_PREFIX.len() + 1 + method.len() + 1 + path.len());
    aad.extend_from_slice(AAD_PREFIX);
    aad.push(b' ');
    aad.extend_from_slice(method.as_bytes());
    aad.push(b' ');
    aad.extend_from_slice(path.as_bytes());
    aad
}

/// Response AAD = request AAD || nonce_req. Binding the request nonce closes
/// in-session response replay across requests with identical method + path.
fn build_response_aad(method: &str, path: &str, nonce_req: &[u8; NONCE_LEN]) -> Vec<u8> {
    let mut aad = build_aad(method, path);
    aad.extend_from_slice(nonce_req);
    aad
}

fn hkdf_key(shared: &[u8], nonce: &[u8], info: &[u8]) -> [u8; KEY_LEN] {
    let hk = Hkdf::<Sha256>::new(Some(nonce), shared);
    let mut out = [0u8; KEY_LEN];
    // hkdf::expand can only fail for output lengths that exceed its per-invocation
    // maximum (8160 bytes for SHA-256). We're asking for 32 bytes; this is infallible.
    hk.expand(info, &mut out)
        .expect("HKDF expand 32 bytes from SHA-256 — unreachable");
    out
}

fn random_nonce() -> Result<[u8; NONCE_LEN], SecureError> {
    use rand::TryRngCore;
    let mut nonce = [0; NONCE_LEN];
    rand::rngs::OsRng
        .try_fill_bytes(&mut nonce)
        .map_err(|error| SecureError::AeadSeal(format!("OS RNG: {error}")))?;
    Ok(nonce)
}

fn ticket_aad(
    slot: &EphKeyMaterial,
    client_public: &[u8; PUBKEY_LEN],
) -> [u8; TICKET_AAD_PREFIX.len() + PUBKEY_LEN + FINGERPRINT_LEN] {
    let mut aad = [0; TICKET_AAD_PREFIX.len() + PUBKEY_LEN + FINGERPRINT_LEN];
    let client_at = TICKET_AAD_PREFIX.len();
    aad[..client_at].copy_from_slice(TICKET_AAD_PREFIX);
    aad[client_at..client_at + PUBKEY_LEN].copy_from_slice(client_public);
    aad[client_at + PUBKEY_LEN..].copy_from_slice(&slot.fingerprint);
    aad
}

/// Wrap the bootstrap exchange once. The ticket is reusable only with
/// this client's key and the same rotation slot, including its grace period.
pub(crate) fn issue_http_ticket(
    slot: &EphKeyMaterial,
    client_public: &[u8; PUBKEY_LEN],
    material: &[u8; kem::MATERIAL_BYTES],
) -> Result<[u8; HTTP_TICKET_LEN], SecureError> {
    let nonce = random_nonce()?;
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&slot.ticket_key));
    let mut ticket = Zeroizing::new([0; HTTP_TICKET_LEN]);
    ticket[..NONCE_LEN].copy_from_slice(&nonce);
    let encrypted = &mut ticket[NONCE_LEN..HTTP_TICKET_LEN - TAG_LEN];
    encrypted.copy_from_slice(material);
    let tag = cipher
        .encrypt_in_place_detached(
            Nonce::from_slice(&nonce),
            &ticket_aad(slot, client_public),
            encrypted,
        )
        .map_err(|error| SecureError::AeadSeal(error.to_string()))?;
    ticket[HTTP_TICKET_LEN - TAG_LEN..].copy_from_slice(&tag);
    Ok(*ticket)
}

fn open_http_ticket(
    slot: &EphKeyMaterial,
    client_public: &[u8; PUBKEY_LEN],
    ticket: &[u8; HTTP_TICKET_LEN],
) -> Result<Zeroizing<[u8; kem::MATERIAL_BYTES]>, SecureError> {
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&slot.ticket_key));
    let mut material = Zeroizing::new([0; kem::MATERIAL_BYTES]);
    material.copy_from_slice(&ticket[NONCE_LEN..HTTP_TICKET_LEN - TAG_LEN]);
    cipher
        .decrypt_in_place_detached(
            Nonce::from_slice(&ticket[..NONCE_LEN]),
            &ticket_aad(slot, client_public),
            &mut *material,
            aes_gcm::Tag::from_slice(&ticket[HTTP_TICKET_LEN - TAG_LEN..]),
        )
        .map_err(|_| SecureError::AeadOpen)?;
    Ok(material)
}

/// Decrypt a request from a raw HTTP body.
///
/// - `body` is the full request body bytes.
/// - `our_priv` is the server's long-term X25519 private key.
/// - `method` / `path` are the HTTP request line components used in AAD.
pub fn decrypt_request(
    body: &[u8],
    our_priv: &StaticSecret,
    eph_state: &EphState,
    method: &str,
    path: &str,
) -> Result<DecryptedRequest, SecureError> {
    if body.len() < MIN_REQUEST_LEN {
        return Err(SecureError::TooShort(body.len(), MIN_REQUEST_LEN));
    }
    if body[0] != WIRE_VERSION {
        return Err(SecureError::BadVersion(body[0]));
    }

    let nonce_bytes: [u8; NONCE_LEN] = body[1..1 + NONCE_LEN].try_into().unwrap();
    let pubkey_end = 1 + NONCE_LEN + PUBKEY_LEN;
    let pubkey_bytes: [u8; PUBKEY_LEN] = body[1 + NONCE_LEN..pubkey_end]
        .try_into()
        .map_err(|_| SecureError::BadPubkey)?;
    let request_fingerprint: [u8; FINGERPRINT_LEN] = body[pubkey_end..COMMON_HEADER_LEN]
        .try_into()
        .expect("fixed fingerprint slice");
    let mode = if request_fingerprint == BOOTSTRAP_FINGERPRINT {
        if method != "POST" || path != BOOTSTRAP_PATH {
            return Err(SecureError::InvalidBootstrapPath);
        }
        if body.len() != BOOTSTRAP_REQUEST_LEN {
            return Err(SecureError::InvalidBootstrapBody);
        }
        TransportMode::Bootstrap
    } else if path == BOOTSTRAP_PATH {
        return Err(SecureError::InvalidBootstrapPath);
    } else if path == ENROLLMENT_PATH {
        if method != "POST" {
            return Err(SecureError::InvalidEnrollmentMethod);
        }
        TransportMode::Enrollment
    } else {
        TransportMode::Default
    };

    let their_pub = PublicKey::from(pubkey_bytes);
    let static_shared = our_priv.diffie_hellman(&their_pub);
    if !static_shared.was_contributory() {
        return Err(SecureError::NonContributoryKey);
    }
    let (key_material, request_info, ct) = if mode == TransportMode::Bootstrap {
        (
            Zeroizing::new(static_shared.as_bytes().to_vec()),
            INFO_C2S_BOOT,
            &body[COMMON_HEADER_LEN..],
        )
    } else {
        let slot = if request_fingerprint == eph_state.current.fingerprint {
            &eph_state.current
        } else if let Some(previous) = eph_state
            .previous
            .as_ref()
            .filter(|slot| request_fingerprint == slot.fingerprint)
        {
            previous
        } else {
            return Err(SecureError::UnknownFingerprint);
        };
        let ticket = body[COMMON_HEADER_LEN..REQUEST_HEADER_LEN]
            .try_into()
            .expect("fixed HTTP ticket slice");
        let material = open_http_ticket(slot, &pubkey_bytes, ticket)?;
        let eph_private = StaticSecret::from(slot.private);
        let ephemeral_shared = eph_private.diffie_hellman(&their_pub);
        if !ephemeral_shared.was_contributory() {
            return Err(SecureError::NonContributoryKey);
        }
        let mut ikm = Zeroizing::new(Vec::with_capacity(KEY_LEN * 2 + kem::MATERIAL_BYTES));
        ikm.extend_from_slice(static_shared.as_bytes());
        ikm.extend_from_slice(ephemeral_shared.as_bytes());
        ikm.extend_from_slice(&*material);
        (ikm, INFO_C2S, &body[REQUEST_HEADER_LEN..])
    };

    let mut key_bytes = hkdf_key(&key_material, &nonce_bytes, request_info);
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&key_bytes));
    key_bytes.zeroize();
    let aad = build_aad(method, path);

    let mut plaintext = Zeroizing::new(
        cipher
            .decrypt(
                Nonce::from_slice(&nonce_bytes),
                Payload { msg: ct, aad: &aad },
            )
            .map_err(|_| SecureError::AeadOpen)?,
    );

    let (bearer_token, sequence, inner_body) = match mode {
        TransportMode::Bootstrap | TransportMode::Enrollment => {
            (String::new(), 0, std::mem::take(&mut *plaintext))
        }
        TransportMode::Default => {
            if plaintext.len() < BEARER_LEN {
                return Err(SecureError::MissingBearer);
            }
            if plaintext.len() < BEARER_LEN + SEQUENCE_LEN {
                return Err(SecureError::MissingSequence);
            }
            let bearer_bytes = &plaintext[..BEARER_LEN];
            if !bearer_bytes.iter().all(u8::is_ascii_hexdigit) {
                return Err(SecureError::BadBearerFormat);
            }
            let bearer_token = std::str::from_utf8(bearer_bytes)
                .map_err(|_| SecureError::BadBearer)?
                .to_owned();
            let sequence = u64::from_be_bytes(
                plaintext[BEARER_LEN..BEARER_LEN + SEQUENCE_LEN]
                    .try_into()
                    .expect("fixed sequence slice"),
            );
            (
                bearer_token,
                sequence,
                plaintext[BEARER_LEN + SEQUENCE_LEN..].to_vec(),
            )
        }
    };

    Ok(DecryptedRequest {
        bearer_token,
        sequence,
        inner_body,
        client_session: pubkey_bytes,
        key_material,
        mode,
        nonce_req: nonce_bytes,
    })
}

/// Encrypt a response body using the request's key material.
/// The AAD binds method + path + the request's nonce, so the client can't be
/// tricked into accepting a response minted for a different endpoint — or for
/// a different request to the same endpoint within the session.
pub fn encrypt_response(
    status: u16,
    body: &[u8],
    key_material: &[u8],
    mode: TransportMode,
    method: &str,
    path: &str,
    nonce_req: &[u8; NONCE_LEN],
) -> Result<Vec<u8>, SecureError> {
    let nonce_bytes = random_nonce()?;

    let response_info = match mode {
        TransportMode::Default | TransportMode::Enrollment => INFO_S2C,
        TransportMode::Bootstrap => INFO_S2C_BOOT,
    };
    let mut key_bytes = hkdf_key(key_material, &nonce_bytes, response_info);
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&key_bytes));
    key_bytes.zeroize();
    let aad = build_response_aad(method, path, nonce_req);

    // Build and encrypt the final wire allocation in place. Keeping separate
    // plaintext, ciphertext and output Vecs would transiently require three
    // response-sized allocations in addition to the handler body, defeating
    // the transport admission bound for large downloads.
    let output_bytes = RESPONSE_HEADER_LEN
        .checked_add(2)
        .and_then(|bytes| bytes.checked_add(body.len()))
        .and_then(|bytes| bytes.checked_add(TAG_LEN))
        .ok_or_else(|| SecureError::AeadSeal("response length overflow".into()))?;
    let mut out = Zeroizing::new(Vec::with_capacity(output_bytes));
    out.push(WIRE_VERSION);
    out.extend_from_slice(&nonce_bytes);
    out.extend_from_slice(&status.to_be_bytes());
    out.extend_from_slice(body);
    let tag = cipher
        .encrypt_in_place_detached(
            Nonce::from_slice(&nonce_bytes),
            &aad,
            &mut out[RESPONSE_HEADER_LEN..],
        )
        .map_err(|error| SecureError::AeadSeal(error.to_string()))?;
    out.extend_from_slice(&tag);
    debug_assert_eq!(out.len(), output_bytes);
    Ok(std::mem::take(&mut *out))
}

/// Helper used by tests to build a client-side request envelope. Lives in the
/// server crate so the wire-format tests don't drift from the decrypt path.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub fn encrypt_request_for_tests(
    our_priv: &StaticSecret,
    server_pub: &PublicKey,
    slot: Option<&EphKeyMaterial>,
    bearer_token: &str,
    sequence: u64,
    method: &str,
    path: &str,
    body: &[u8],
) -> Vec<u8> {
    let nonce = random_nonce().unwrap();
    let our_pub = PublicKey::from(our_priv);
    let mut wire = vec![WIRE_VERSION];
    wire.extend_from_slice(&nonce);
    wire.extend_from_slice(our_pub.as_bytes());

    let mut ikm = Zeroizing::new(Vec::with_capacity(KEY_LEN * 2 + kem::MATERIAL_BYTES));
    ikm.extend_from_slice(our_priv.diffie_hellman(server_pub).as_bytes());
    let info = match slot {
        Some(slot) => {
            // HTTP middleware fixtures start after bootstrap. Supply a test
            // secret and digest here, and exercise the real ticket wrapper.
            let material = [23; kem::MATERIAL_BYTES];
            let ticket = issue_http_ticket(slot, our_pub.as_bytes(), &material).unwrap();
            wire.extend_from_slice(&slot.fingerprint);
            wire.extend_from_slice(&ticket);
            let rotating = our_priv.diffie_hellman(&PublicKey::from(slot.public));
            ikm.extend_from_slice(rotating.as_bytes());
            ikm.extend_from_slice(&material);
            INFO_C2S
        }
        None => {
            wire.extend_from_slice(&BOOTSTRAP_FINGERPRINT);
            INFO_C2S_BOOT
        }
    };
    let key = Zeroizing::new(hkdf_key(&ikm, &nonce, info));
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&*key));
    let mut plain = Zeroizing::new(Vec::with_capacity(BEARER_LEN + SEQUENCE_LEN + body.len()));
    if slot.is_some() && !(method == "POST" && path == ENROLLMENT_PATH) {
        assert_eq!(bearer_token.len(), BEARER_LEN);
        plain.extend_from_slice(bearer_token.as_bytes());
        plain.extend_from_slice(&sequence.to_be_bytes());
    }
    plain.extend_from_slice(body);
    let ct = cipher
        .encrypt(
            Nonce::from_slice(&nonce),
            Payload {
                msg: &plain,
                aad: &build_aad(method, path),
            },
        )
        .unwrap();
    wire.extend_from_slice(&ct);
    wire
}

/// Open a transport-v3 response in integration tests. Keeping this next to
/// the production KDF/AAD builders prevents full-stack tests from silently
/// validating only the outer HTTP 200 while ignoring the encrypted semantic
/// status.
#[cfg(test)]
pub fn decrypt_response_for_tests(
    wire: &[u8],
    key_material: &[u8],
    mode: TransportMode,
    method: &str,
    path: &str,
    request_nonce: &[u8; NONCE_LEN],
) -> (u16, Vec<u8>) {
    assert!(wire.len() >= RESPONSE_HEADER_LEN + TAG_LEN + 2);
    assert_eq!(wire[0], WIRE_VERSION);
    let nonce: [u8; NONCE_LEN] = wire[1..RESPONSE_HEADER_LEN].try_into().unwrap();
    let info = match mode {
        TransportMode::Default | TransportMode::Enrollment => INFO_S2C,
        TransportMode::Bootstrap => INFO_S2C_BOOT,
    };
    let key = hkdf_key(key_material, &nonce, info);
    let plaintext = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&key))
        .decrypt(
            Nonce::from_slice(&nonce),
            Payload {
                msg: &wire[RESPONSE_HEADER_LEN..],
                aad: &build_response_aad(method, path, request_nonce),
            },
        )
        .unwrap();
    let status = u16::from_be_bytes(plaintext[..2].try_into().unwrap());
    (status, plaintext[2..].to_vec())
}

#[cfg(test)]
mod http_v3_tests {
    use super::*;
    use crate::eph_rotation::{init_eph_keys, rotate_now};
    use rand::TryRngCore;

    fn keypair() -> (StaticSecret, PublicKey) {
        let mut bytes = [0u8; KEY_LEN];
        rand::rngs::OsRng.try_fill_bytes(&mut bytes).unwrap();
        let private = StaticSecret::from(bytes);
        let public = PublicKey::from(&private);
        (private, public)
    }

    #[test]
    fn hybrid_round_trip_carries_sequence_and_encrypted_status() {
        let (static_private, static_public) = keypair();
        let state = init_eph_keys().unwrap();
        let (client_private, _) = keypair();
        let path = "/api/v1/root/vault";
        let wire = encrypt_request_for_tests(
            &client_private,
            &static_public,
            Some(&state.current),
            &"a".repeat(BEARER_LEN),
            42,
            "PUT",
            path,
            b"root",
        );
        let decrypted = decrypt_request(&wire, &static_private, &state, "PUT", path).unwrap();
        assert_eq!(decrypted.sequence, 42);
        assert_eq!(decrypted.key_material.len(), 128);
        assert_eq!(
            decrypted.client_session,
            *PublicKey::from(&client_private).as_bytes()
        );
        assert_eq!(decrypted.inner_body, b"root");
        assert_eq!(decrypted.mode, TransportMode::Default);

        let response = encrypt_response(
            409,
            b"conflict",
            &decrypted.key_material,
            decrypted.mode,
            "PUT",
            path,
            &decrypted.nonce_req,
        )
        .unwrap();
        let (status, plain) = decrypt_response_for_tests(
            &response,
            &decrypted.key_material,
            decrypted.mode,
            "PUT",
            path,
            &decrypted.nonce_req,
        );
        assert_eq!(status, 409);
        assert_eq!(plain, b"conflict");
    }

    #[test]
    fn bootstrap_is_single_dh_and_endpoint_scoped() {
        let (static_private, static_public) = keypair();
        let state = init_eph_keys().unwrap();
        let (client_private, _) = keypair();
        let kem = libcrux_ml_kem::mlkem768::generate_key_pair([13; 64]);
        let wire = encrypt_request_for_tests(
            &client_private,
            &static_public,
            None,
            &"b".repeat(BEARER_LEN),
            7,
            "POST",
            BOOTSTRAP_PATH,
            kem.pk(),
        );
        assert_eq!(wire.len(), BOOTSTRAP_REQUEST_LEN);
        let decrypted =
            decrypt_request(&wire, &static_private, &state, "POST", BOOTSTRAP_PATH).unwrap();
        assert_eq!(decrypted.mode, TransportMode::Bootstrap);
        assert_eq!(decrypted.key_material.len(), 32);
        assert_eq!(decrypted.inner_body.as_slice(), kem.pk());
        assert_eq!(decrypted.sequence, 0);
        assert!(decrypted.bearer_token.is_empty());
        assert!(matches!(
            decrypt_request(&wire, &static_private, &state, "POST", "/api/v1/root/x"),
            Err(SecureError::InvalidBootstrapPath)
        ));
        assert!(matches!(
            decrypt_request(&wire, &static_private, &state, "GET", BOOTSTRAP_PATH),
            Err(SecureError::InvalidBootstrapPath)
        ));
        assert!(matches!(
            decrypt_request(&wire, &static_private, &state, "POST", ENROLLMENT_PATH),
            Err(SecureError::InvalidBootstrapPath)
        ));
        for size in [0, kem::PUBLIC_BYTES - 1, kem::PUBLIC_BYTES + 1] {
            let invalid = encrypt_request_for_tests(
                &client_private,
                &static_public,
                None,
                "",
                0,
                "POST",
                BOOTSTRAP_PATH,
                &vec![0; size],
            );
            assert!(
                decrypt_request(&invalid, &static_private, &state, "POST", BOOTSTRAP_PATH).is_err()
            );
        }
    }

    #[test]
    fn enrollment_claim_requires_post_and_a_hybrid_ticket_without_bearer() {
        let (server, pin) = keypair();
        let state = init_eph_keys().unwrap();
        let (client, _) = keypair();
        let body = br#"{"code":"ABC","device_name":"test"}"#;
        let wire = encrypt_request_for_tests(
            &client,
            &pin,
            Some(&state.current),
            "",
            0,
            "POST",
            ENROLLMENT_PATH,
            body,
        );
        assert_eq!(wire.len(), REQUEST_HEADER_LEN + body.len() + TAG_LEN);
        let claim = decrypt_request(&wire, &server, &state, "POST", ENROLLMENT_PATH).unwrap();
        assert_eq!(claim.mode, TransportMode::Enrollment);
        assert_eq!(claim.key_material.len(), 128);
        assert_eq!(claim.inner_body, body);
        assert!(claim.bearer_token.is_empty());
        assert_eq!(claim.sequence, 0);
        assert!(matches!(
            decrypt_request(&wire, &server, &state, "GET", ENROLLMENT_PATH),
            Err(SecureError::InvalidEnrollmentMethod)
        ));
        assert!(matches!(
            decrypt_request(&wire, &server, &state, "POST", BOOTSTRAP_PATH),
            Err(SecureError::InvalidBootstrapPath)
        ));
        assert!(matches!(
            decrypt_request(&wire, &server, &state, "POST", "/api/v1/root/test"),
            Err(SecureError::AeadOpen)
        ));
    }

    #[test]
    fn ticket_is_bound_to_client_fingerprint_and_slot_secret() {
        let state = init_eph_keys().unwrap();
        let slot = &state.current;
        let (_, client) = keypair();
        let (_, other_client) = keypair();
        let kem = libcrux_ml_kem::mlkem768::generate_key_pair([31; 64]);
        let result = kem::encapsulate(kem.pk()).unwrap();
        let ticket = issue_http_ticket(slot, client.as_bytes(), &result.material).unwrap();
        assert_eq!(ticket.len(), 92);
        let opened = open_http_ticket(slot, client.as_bytes(), &ticket).unwrap();
        assert!(*opened == *result.material);
        assert!(open_http_ticket(slot, other_client.as_bytes(), &ticket).is_err());
        let mut other = slot.clone();
        other.fingerprint[0] ^= 1;
        assert!(open_http_ticket(&other, client.as_bytes(), &ticket).is_err());
        other.fingerprint = slot.fingerprint;
        other.ticket_key[0] ^= 1;
        assert!(open_http_ticket(&other, client.as_bytes(), &ticket).is_err());
    }

    #[test]
    fn hybrid_envelope_requires_a_valid_ticket_and_survives_one_rotation() {
        use std::sync::{Arc, RwLock};
        let (server, pin) = keypair();
        let (client, _) = keypair();
        let state = Arc::new(RwLock::new(init_eph_keys().unwrap()));
        let wire = encrypt_request_for_tests(
            &client,
            &pin,
            Some(&state.read().unwrap().current),
            &"e".repeat(BEARER_LEN),
            7,
            "POST",
            "/x",
            b"test",
        );
        let open =
            |bytes: &[u8]| decrypt_request(bytes, &server, &state.read().unwrap(), "POST", "/x");
        assert_eq!(open(&wire).unwrap().sequence, 7);
        let mut legacy = wire.clone();
        legacy[0] = 2;
        assert!(matches!(open(&legacy), Err(SecureError::BadVersion(2))));
        for pos in [
            COMMON_HEADER_LEN,
            COMMON_HEADER_LEN + NONCE_LEN,
            REQUEST_HEADER_LEN - 1,
        ] {
            let mut invalid = wire.clone();
            invalid[pos] ^= 1;
            assert!(matches!(open(&invalid), Err(SecureError::AeadOpen)));
        }
        let mut missing = wire.clone();
        missing.drain(COMMON_HEADER_LEN..REQUEST_HEADER_LEN);
        assert!(open(&missing).is_err());
        rotate_now(&state).unwrap();
        assert_eq!(open(&wire).unwrap().inner_body, b"test");
        rotate_now(&state).unwrap();
        assert!(matches!(open(&wire), Err(SecureError::UnknownFingerprint)));
    }

    #[test]
    fn wrong_ephemeral_fingerprint_is_rejected_before_open() {
        let (static_private, static_public) = keypair();
        let state = init_eph_keys().unwrap();
        let (client_private, _) = keypair();
        let mut wire = encrypt_request_for_tests(
            &client_private,
            &static_public,
            Some(&state.current),
            &"c".repeat(BEARER_LEN),
            1,
            "GET",
            "/x",
            b"",
        );
        wire[COMMON_HEADER_LEN - 1] ^= 1;
        assert!(matches!(
            decrypt_request(&wire, &static_private, &state, "GET", "/x"),
            Err(SecureError::UnknownFingerprint)
        ));
    }

    #[test]
    fn low_order_client_public_key_is_rejected() {
        let (static_private, _) = keypair();
        let state = init_eph_keys().unwrap();
        let mut wire = vec![0u8; MIN_REQUEST_LEN];
        wire[0] = WIRE_VERSION;
        wire[1 + NONCE_LEN + PUBKEY_LEN..COMMON_HEADER_LEN]
            .copy_from_slice(&state.current.fingerprint);
        assert!(matches!(
            decrypt_request(&wire, &static_private, &state, "GET", "/x"),
            Err(SecureError::NonContributoryKey)
        ));
    }
}

// --- WebSocket sealed frames (v3) --------------------------------------------
// Each ticket has an independent X25519 + ML-KEM-768 exchange. The inner
// OBW1/OBW2 protocol uses the data channel's keys and frame domain.
const WS_AAD_PREFIX: &[u8] = b"obsetync/ws/v3";
const WS_DATA_AAD_PREFIX: &[u8] = b"obsetync/ws-data/v3";

#[derive(Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum WsPurpose {
    Realtime,
    Data,
}

#[derive(Zeroize, ZeroizeOnDrop)]
pub struct WsSessionKeys {
    pub c2s: [u8; KEY_LEN],
    pub s2c: [u8; KEY_LEN],
}

pub(crate) fn derive_ws_keys(
    shared: &[u8; KEY_LEN],
    material: &[u8; crate::kem::MATERIAL_BYTES],
    ticket_hex: &str,
    purpose: WsPurpose,
) -> WsSessionKeys {
    let mut ikm = Zeroizing::new([0u8; KEY_LEN + crate::kem::MATERIAL_BYTES]);
    ikm[..KEY_LEN].copy_from_slice(shared);
    ikm[KEY_LEN..].copy_from_slice(material);
    let (c2s, s2c): (&[u8], &[u8]) = match purpose {
        WsPurpose::Realtime => (b"obsetync/ws/v3/c2s", b"obsetync/ws/v3/s2c"),
        WsPurpose::Data => (b"obsetync/ws-data/v3/c2s", b"obsetync/ws-data/v3/s2c"),
    };
    WsSessionKeys {
        c2s: hkdf_key(&*ikm, ticket_hex.as_bytes(), c2s),
        s2c: hkdf_key(&*ikm, ticket_hex.as_bytes(), s2c),
    }
}

fn ws_aad(prefix: &[u8], dir: &str, seq: u64) -> Vec<u8> {
    let mut aad = Vec::with_capacity(prefix.len() + 1 + dir.len() + 1 + 8);
    aad.extend_from_slice(prefix);
    aad.push(b' ');
    aad.extend_from_slice(dir.as_bytes());
    aad.push(b' ');
    aad.extend_from_slice(&seq.to_be_bytes());
    aad
}

/// Seal one frame. `dir` is the SENDER's direction ("c2s" or "s2c").
pub fn ws_seal(
    key: &[u8; KEY_LEN],
    dir: &str,
    seq: u64,
    plaintext: &[u8],
) -> Result<Vec<u8>, SecureError> {
    ws_seal_with_prefix(key, WS_AAD_PREFIX, dir, seq, plaintext)
}

/// Seal an OBW1 or OBW2 frame in the data channel's v3 domain.
pub fn ws_data_seal(
    key: &[u8; KEY_LEN],
    dir: &str,
    seq: u64,
    plaintext: &[u8],
) -> Result<Vec<u8>, SecureError> {
    ws_seal_with_prefix(key, WS_DATA_AAD_PREFIX, dir, seq, plaintext)
}

fn ws_seal_with_prefix(
    key: &[u8; KEY_LEN],
    prefix: &[u8],
    dir: &str,
    seq: u64,
    plaintext: &[u8],
) -> Result<Vec<u8>, SecureError> {
    let mut nonce = [0u8; NONCE_LEN];
    use rand::RngCore;
    rand::rng().fill_bytes(&mut nonce);

    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let aad = ws_aad(prefix, dir, seq);
    let ct = cipher
        .encrypt(
            Nonce::from_slice(&nonce),
            Payload {
                msg: plaintext,
                aad: &aad,
            },
        )
        .map_err(|e| SecureError::AeadSeal(e.to_string()))?;

    let mut out = Vec::with_capacity(NONCE_LEN + ct.len());
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&ct);
    Ok(out)
}

/// Open one frame sealed by the peer whose direction is `dir`.
pub fn ws_open(
    key: &[u8; KEY_LEN],
    dir: &str,
    seq: u64,
    frame: &[u8],
) -> Result<Vec<u8>, SecureError> {
    ws_open_with_prefix(key, WS_AAD_PREFIX, dir, seq, frame)
}

/// Open an OBW1 or OBW2 frame in the data channel's v3 domain.
pub fn ws_data_open(
    key: &[u8; KEY_LEN],
    dir: &str,
    seq: u64,
    frame: &[u8],
) -> Result<Vec<u8>, SecureError> {
    ws_open_with_prefix(key, WS_DATA_AAD_PREFIX, dir, seq, frame)
}

fn ws_open_with_prefix(
    key: &[u8; KEY_LEN],
    prefix: &[u8],
    dir: &str,
    seq: u64,
    frame: &[u8],
) -> Result<Vec<u8>, SecureError> {
    if frame.len() < NONCE_LEN + TAG_LEN {
        return Err(SecureError::TooShort(frame.len(), NONCE_LEN + TAG_LEN));
    }
    let (nonce, ct) = frame.split_at(NONCE_LEN);
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let aad = ws_aad(prefix, dir, seq);
    cipher
        .decrypt(Nonce::from_slice(nonce), Payload { msg: ct, aad: &aad })
        .map_err(|_| SecureError::AeadOpen)
}

#[cfg(test)]
mod ws_frame_tests {
    use super::*;

    fn keys() -> WsSessionKeys {
        derive_ws_keys(
            &[7; KEY_LEN],
            &[9; 64],
            &"ab".repeat(32),
            WsPurpose::Realtime,
        )
    }

    #[test]
    fn hybrid_keys_match_node_hkdf_vectors_for_each_lane() {
        let notify = keys();
        let data = derive_ws_keys(&[7; KEY_LEN], &[9; 64], &"ab".repeat(32), WsPurpose::Data);
        assert_eq!(
            hex::encode(notify.c2s),
            "6d1eb00c795a08b8f57d526da0f4c1437b6fc7d8e92c9d59a898dc33c2de8b66"
        );
        assert_eq!(
            hex::encode(notify.s2c),
            "3f99b634d0e25158582bc4a8b35c9ce65a81daf3876f68e9608ceee3651d7cae"
        );
        assert_eq!(
            hex::encode(data.c2s),
            "ab0d7c2256a9a71f9f2b360d5f1e624bbfee63af49087fd8fb2832a70e58d126"
        );
        assert_eq!(
            hex::encode(data.s2c),
            "deb1799340c9f7c36159bee781312319dbe1b24c32a3f29a9374009265bac9b4"
        );
    }

    #[test]
    fn seal_open_roundtrip_both_directions() {
        let k = keys();
        let frame = ws_seal(&k.c2s, "c2s", 0, b"{\"t\":\"sub\"}").unwrap();
        assert_eq!(
            ws_open(&k.c2s, "c2s", 0, &frame).unwrap(),
            b"{\"t\":\"sub\"}"
        );

        let frame = ws_seal(&k.s2c, "s2c", 5, b"{\"t\":\"root\"}").unwrap();
        assert_eq!(
            ws_open(&k.s2c, "s2c", 5, &frame).unwrap(),
            b"{\"t\":\"root\"}"
        );
    }

    #[test]
    fn wrong_seq_or_direction_fails() {
        let k = keys();
        let frame = ws_seal(&k.c2s, "c2s", 3, b"x").unwrap();
        // Replay at another position dies on AAD.
        assert!(ws_open(&k.c2s, "c2s", 4, &frame).is_err());
        // Cross-direction reflection dies on key AND AAD.
        assert!(ws_open(&k.s2c, "s2c", 3, &frame).is_err());
    }

    #[test]
    fn realtime_and_data_aad_domains_reject_each_other() {
        let k = keys();
        let realtime = ws_seal(&k.c2s, "c2s", 0, b"OBW1").unwrap();
        assert!(ws_data_open(&k.c2s, "c2s", 0, &realtime).is_err());

        let data = ws_data_seal(&k.c2s, "c2s", 0, b"OBW1").unwrap();
        assert!(ws_open(&k.c2s, "c2s", 0, &data).is_err());
        assert_eq!(ws_data_open(&k.c2s, "c2s", 0, &data).unwrap(), b"OBW1");
    }

    #[test]
    fn keys_differ_per_direction_and_ticket() {
        let a = keys();
        let b = derive_ws_keys(
            &[7; KEY_LEN],
            &[9; 64],
            &"bb".repeat(32),
            WsPurpose::Realtime,
        );
        assert_ne!(a.c2s, a.s2c);
        assert_ne!(a.c2s, b.c2s);
    }

    #[test]
    fn tampered_frame_fails() {
        let k = keys();
        let mut frame = ws_seal(&k.c2s, "c2s", 0, b"payload").unwrap();
        let last = frame.len() - 1;
        frame[last] ^= 0x01;
        assert!(ws_open(&k.c2s, "c2s", 0, &frame).is_err());
    }
}
