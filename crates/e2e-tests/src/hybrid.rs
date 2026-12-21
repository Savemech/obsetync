//! Independent v3 client wire implementation for the E2E harness.

use super::*;
use libcrux_ml_kem::mlkem768::{self, MlKem768Ciphertext, MlKem768KeyPair};
use zeroize::Zeroizing;

const TICKET_LEN: usize = 92;
const BOOTSTRAP_PATH: &str = "/api/v1/server-eph";

fn x25519_secret() -> StaticSecret {
    let mut random = Zeroizing::new([0u8; KEY_LEN]);
    rand::rngs::OsRng.try_fill_bytes(&mut *random).unwrap();
    StaticSecret::from(*random)
}

fn kem_keypair() -> MlKem768KeyPair {
    let mut random = Zeroizing::new([0u8; 64]);
    rand::rngs::OsRng.try_fill_bytes(&mut *random).unwrap();
    mlkem768::generate_key_pair(*random)
}

fn kem_material(pair: &MlKem768KeyPair, ciphertext: &str) -> Result<Zeroizing<[u8; 64]>> {
    let ct: [u8; 1088] = BASE64_STANDARD
        .decode(ciphertext)?
        .try_into()
        .map_err(|_| anyhow!("invalid ML-KEM ciphertext length"))?;
    let shared = Zeroizing::new(mlkem768::decapsulate(
        pair.private_key(),
        &MlKem768Ciphertext::from(ct),
    ));
    let mut transcript = Sha256::new();
    transcript.update(b"obsetync/v3/ml-kem-768");
    transcript.update(pair.pk());
    transcript.update(ct);
    let mut material = Zeroizing::new([0u8; 64]);
    material[..32].copy_from_slice(&*shared);
    material[32..].copy_from_slice(&transcript.finalize());
    Ok(material)
}

fn pubkey(value: &str) -> Result<PublicKey> {
    let bytes: [u8; 32] = BASE64_STANDARD
        .decode(value)?
        .try_into()
        .map_err(|_| anyhow!("invalid X25519 public key length"))?;
    Ok(PublicKey::from(bytes))
}

pub(super) async fn server_pin(env: &E2eEnv) -> Result<PublicKey> {
    let response = env
        .http
        .get(format!("{}/api/v1/server-key", env.base_url))
        .send()
        .await?
        .error_for_status()?;
    let value: serde_json::Value = serde_json::from_slice(&response.bytes().await?)?;
    if value["wire_version"] != "0x03" {
        bail!("unsupported server wire version");
    }
    pubkey(
        value["server_box_pub"]
            .as_str()
            .context("server pin missing")?,
    )
}

pub(super) struct HybridChannel {
    client_public: PublicKey,
    fingerprint: [u8; FINGERPRINT_LEN],
    ticket: [u8; TICKET_LEN],
    ikm: Zeroizing<Vec<u8>>,
}

impl HybridChannel {
    pub(super) async fn open(
        http: &reqwest::Client,
        base_url: &str,
        pin: &PublicKey,
    ) -> Result<Self> {
        let secret = x25519_secret();
        let public = PublicKey::from(&secret);
        let kem = kem_keypair();
        let static_dh = secret.diffie_hellman(pin);
        if !static_dh.was_contributory() {
            bail!("invalid static DH");
        }
        let mut header = vec![WIRE_VERSION];
        let nonce = request_nonce();
        header.extend_from_slice(&nonce);
        header.extend_from_slice(public.as_bytes());
        header.extend_from_slice(&[0u8; FINGERPRINT_LEN]);
        let request = seal_request(
            header,
            nonce,
            static_dh.as_bytes(),
            true,
            "POST",
            BOOTSTRAP_PATH,
            kem.pk(),
        )?;
        let response = send_envelope(http, base_url, &request, "POST", BOOTSTRAP_PATH)
            .await?
            .response;
        if !response.status.is_success() {
            bail!("bootstrap rejected: {}", response.status);
        }
        let bundle: serde_json::Value = serde_json::from_slice(&response.body)?;
        if bundle["wire_version"] != "0x03" {
            bail!("invalid bootstrap wire version");
        }
        let rotating = pubkey(bundle["Es_pub"].as_str().context("missing rotating key")?)?;
        let rotating_dh = secret.diffie_hellman(&rotating);
        if !rotating_dh.was_contributory() {
            bail!("invalid rotating DH");
        }
        let material = kem_material(
            &kem,
            bundle["mlkem_ct"]
                .as_str()
                .context("missing ML-KEM ciphertext")?,
        )?;
        let ticket = BASE64_STANDARD
            .decode(
                bundle["mlkem_ticket"]
                    .as_str()
                    .context("missing ML-KEM ticket")?,
            )?
            .try_into()
            .map_err(|_| anyhow!("invalid ML-KEM ticket length"))?;
        let mut ikm = Zeroizing::new(Vec::with_capacity(128));
        ikm.extend_from_slice(static_dh.as_bytes());
        ikm.extend_from_slice(rotating_dh.as_bytes());
        ikm.extend_from_slice(&*material);
        Ok(Self {
            client_public: public,
            fingerprint: Sha256::digest(rotating.as_bytes())[..FINGERPRINT_LEN]
                .try_into()
                .unwrap(),
            ticket,
            ikm,
        })
    }

    pub(super) fn seal(&self, method: &str, path: &str, plaintext: &[u8]) -> Result<SealedRequest> {
        let nonce = request_nonce();
        let mut header = Vec::with_capacity(REQUEST_HEADER_LEN);
        header.push(WIRE_VERSION);
        header.extend_from_slice(&nonce);
        header.extend_from_slice(self.client_public.as_bytes());
        header.extend_from_slice(&self.fingerprint);
        header.extend_from_slice(&self.ticket);
        seal_request(header, nonce, &self.ikm, false, method, path, plaintext)
    }
}

fn request_nonce() -> [u8; NONCE_LEN] {
    let mut nonce = [0; NONCE_LEN];
    rand::rngs::OsRng.try_fill_bytes(&mut nonce).unwrap();
    nonce
}

fn seal_request(
    mut header: Vec<u8>,
    nonce: [u8; NONCE_LEN],
    ikm: &[u8],
    bootstrap: bool,
    method: &str,
    path: &str,
    plaintext: &[u8],
) -> Result<SealedRequest> {
    let info = if bootstrap {
        b"obsetync/v3/c2s-boot".as_slice()
    } else {
        INFO_C2S
    };
    let key = Zeroizing::new(hkdf_key(ikm, &nonce, info));
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&*key));
    let ciphertext = cipher
        .encrypt(
            Nonce::from_slice(&nonce),
            Payload {
                msg: plaintext,
                aad: &build_aad(method, path),
            },
        )
        .map_err(|_| anyhow!("AEAD seal failed"))?;
    header.extend_from_slice(&ciphertext);
    Ok(SealedRequest {
        wire_body: header,
        ikm: Zeroizing::new(ikm.to_vec()),
        bootstrap,
        nonce_req: nonce,
    })
}

pub(super) fn decrypt_response(
    sealed: &SealedRequest,
    method: &str,
    path: &str,
    body: &[u8],
) -> Result<(u16, Vec<u8>)> {
    if body.len() < RESPONSE_HEADER_LEN + TAG_LEN || body[0] != WIRE_VERSION {
        bail!("invalid v3 response header");
    }
    let nonce = &body[1..RESPONSE_HEADER_LEN];
    let info = if sealed.bootstrap {
        b"obsetync/v3/s2c-boot".as_slice()
    } else {
        INFO_S2C
    };
    let key = Zeroizing::new(hkdf_key(&sealed.ikm, nonce, info));
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&*key));
    let mut aad = build_aad(method, path);
    aad.extend_from_slice(&sealed.nonce_req);
    let plaintext = Zeroizing::new(
        cipher
            .decrypt(
                Nonce::from_slice(nonce),
                Payload {
                    msg: &body[RESPONSE_HEADER_LEN..],
                    aad: &aad,
                },
            )
            .map_err(|_| anyhow!("response AEAD open failed"))?,
    );
    if plaintext.len() < 2 {
        bail!("encrypted response omitted semantic status");
    }
    Ok((
        u16::from_be_bytes(plaintext[..2].try_into().unwrap()),
        plaintext[2..].to_vec(),
    ))
}

pub(super) async fn send_envelope(
    http: &reqwest::Client,
    base_url: &str,
    sealed: &SealedRequest,
    method: &str,
    path: &str,
) -> Result<SealedResponse> {
    let response = http
        .post(format!("{base_url}{path}"))
        .header("X-Obsetync-Method", method)
        .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
        .body(sealed.wire_body.clone())
        .send()
        .await
        .context("HTTP send")?;
    let status = response.status();
    let headers = response.headers().clone();
    let retry = receive_memory_retry_after(status, &headers);
    let body = response.bytes().await?.to_vec();
    if status != StatusCode::OK {
        return Ok(SealedResponse {
            receive_memory_retry_after: retry.filter(|_| body.is_empty()),
            response: RawResponse {
                status,
                body,
                headers,
            },
        });
    }
    if body.len() == 256 && body.iter().all(|byte| *byte == 0) {
        return Ok(SealedResponse {
            receive_memory_retry_after: None,
            response: RawResponse {
                status: StatusCode::UNAUTHORIZED,
                body: b"transport decrypt decoy".to_vec(),
                headers,
            },
        });
    }
    let (semantic_status, plaintext) =
        decrypt_response(sealed, method, path, &body).context("decrypt response")?;
    Ok(SealedResponse {
        receive_memory_retry_after: None,
        response: RawResponse {
            status: StatusCode::from_u16(semantic_status)?,
            body: plaintext,
            headers,
        },
    })
}

/// Fresh hybrid ticket keys for a single realtime or bulk socket.
pub async fn mint_ws_ticket(
    client: &WireClient,
    purpose: &str,
) -> Result<(String, Zeroizing<[u8; 96]>)> {
    let secret = x25519_secret();
    let public = PublicKey::from(&secret);
    let kem = kem_keypair();
    let body = serde_json::json!({"client_eph_pub":BASE64_STANDARD.encode(public.as_bytes()),"mlkem_pub":BASE64_STANDARD.encode(kem.pk()),"purpose":purpose});
    let response = client
        .raw("POST", "/api/v1/ws-ticket", &serde_json::to_vec(&body)?)
        .await?;
    if !response.status.is_success() {
        bail!("ticket mint rejected: {}", response.status);
    }
    let value: serde_json::Value = serde_json::from_slice(&response.body)?;
    let ticket = value["ticket"]
        .as_str()
        .context("ticket missing")?
        .to_owned();
    let server = pubkey(
        value["server_eph_pub"]
            .as_str()
            .context("server ephemeral key missing")?,
    )?;
    let shared = secret.diffie_hellman(&server);
    if !shared.was_contributory() {
        bail!("invalid ticket DH");
    }
    let material = kem_material(
        &kem,
        value["mlkem_ct"]
            .as_str()
            .context("missing ticket ML-KEM ciphertext")?,
    )?;
    let mut ikm = Zeroizing::new([0u8; 96]);
    ikm[..32].copy_from_slice(shared.as_bytes());
    ikm[32..].copy_from_slice(&*material);
    Ok((ticket, ikm))
}
