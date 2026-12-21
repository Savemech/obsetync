//! Device- and channel-bound v3 WebSocket tickets minted over sealed HTTP.
//! Only the first text frame carries the short-lived token. The server
//! atomically consumes it before opening either sealed channel.

use crate::secure::{WsPurpose, WsSessionKeys};
use crate::storage::StorageLayout;
use axum::extract::ws::{Message, WebSocket};
use base64::prelude::*;
use rand::TryRngCore;
use std::fs;
use std::io::Write;
use std::path::PathBuf;
use tokio_util::sync::CancellationToken;
use zeroize::Zeroizing;

pub(crate) const VERSION: u8 = 3;
pub(crate) const HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
const TICKET_TTL_MS: u64 = 10 * 60 * 1000;

// Borrow secret strings directly from the zeroized file buffer on read.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct WsTicket<'a> {
    version: u8,
    purpose: WsPurpose,
    ticket: &'a str,
    device_id: &'a str,
    created_at: u64,
    expires_at: u64,
    c2s_key_hex: &'a str,
    s2c_key_hex: &'a str,
}

#[derive(serde::Serialize)]
pub(crate) struct MintOutcome {
    ticket: String,
    expires_at: u64,
    server_eph_pub: String,
    mlkem_ct: String,
}

fn tickets_dir(layout: &StorageLayout) -> PathBuf {
    layout.base.join("server").join("ws-tickets")
}

fn valid_token(ticket: &str) -> bool {
    ticket.len() == 64
        && ticket
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}

fn ticket_path(layout: &StorageLayout, ticket: &str) -> Option<PathBuf> {
    valid_token(ticket).then(|| tickets_dir(layout).join(ticket))
}

fn live_ticket<'a>(data: &'a str, ticket: &str, now: u64) -> Option<WsTicket<'a>> {
    if !data.trim_ascii_start().starts_with('{') {
        return None;
    }
    let info: WsTicket = serde_json::from_str(data).ok()?;
    (info.version == VERSION
        && info.ticket == ticket
        && info.created_at <= now
        && now < info.expires_at
        && info.expires_at.checked_sub(info.created_at) == Some(TICKET_TTL_MS))
    .then_some(info)
}

pub(crate) fn mint(
    layout: &StorageLayout,
    device_id: &str,
    client_eph_pub: [u8; 32],
    mlkem_pub: &[u8; crate::kem::PUBLIC_BYTES],
    purpose: WsPurpose,
) -> Result<MintOutcome, std::io::Error> {
    let mut random = Zeroizing::new([[0u8; 32]; 2]);
    rand::rngs::OsRng
        .try_fill_bytes(random.as_flattened_mut())
        .map_err(|e| std::io::Error::other(format!("OS RNG failed: {e}")))?;
    let ticket = hex::encode(random[0].as_slice());
    let server_eph = x25519_dalek::StaticSecret::from(random[1]);
    let server_pub = x25519_dalek::PublicKey::from(&server_eph);
    let client_pub = x25519_dalek::PublicKey::from(client_eph_pub);
    let shared = server_eph.diffie_hellman(&client_pub);
    if !shared.was_contributory() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "client_eph_pub is a low-order X25519 point",
        ));
    }
    let encapsulated = crate::kem::encapsulate(mlkem_pub)?;
    let keys =
        crate::secure::derive_ws_keys(shared.as_bytes(), &encapsulated.material, &ticket, purpose);
    let c2s = Zeroizing::new(hex::encode(keys.c2s.as_slice()));
    let s2c = Zeroizing::new(hex::encode(keys.s2c.as_slice()));
    let now = now_ms();
    let expires_at = now + TICKET_TTL_MS;
    let info = WsTicket {
        version: VERSION,
        purpose,
        ticket: &ticket,
        device_id,
        created_at: now,
        expires_at,
        c2s_key_hex: &c2s,
        s2c_key_hex: &s2c,
    };

    let dir = tickets_dir(layout);
    fs::create_dir_all(&dir)?;
    let path = ticket_path(layout, &ticket).expect("hex ticket is always a valid path");
    let encoded = Zeroizing::new(serde_json::to_string(&info)?);
    let mut staged = tempfile::Builder::new()
        .prefix(".mint-")
        .tempfile_in(&dir)?;
    staged.write_all(encoded.as_bytes())?;
    staged
        .persist_noclobber(&path)
        .map_err(|error| error.error)?;

    sweep_expired(layout);

    Ok(MintOutcome {
        ticket,
        expires_at,
        server_eph_pub: BASE64_STANDARD.encode(server_pub.as_bytes()),
        mlkem_ct: BASE64_STANDARD.encode(encapsulated.ciphertext),
    })
}

fn claim(
    layout: &StorageLayout,
    ticket: &str,
    purpose: WsPurpose,
) -> Option<(String, WsSessionKeys)> {
    let path = ticket_path(layout, ticket)?;
    // Exactly one rename can consume the source path, even if both lanes race.
    let claimed_path = path.with_extension(format!("claim-{:016x}", rand::random::<u64>()));
    fs::rename(&path, &claimed_path).ok()?;
    let data = fs::read_to_string(&claimed_path).map(Zeroizing::new);
    let _ = fs::remove_file(&claimed_path);
    // A successful handshake must not leave a replayable ticket after power loss.
    #[cfg(unix)]
    fs::File::open(tickets_dir(layout)).ok()?.sync_all().ok()?;
    let data = data.ok()?;
    let info = live_ticket(&data, ticket, now_ms())?;
    if info.purpose != purpose {
        return None;
    }
    let mut keys = WsSessionKeys {
        c2s: [0; 32],
        s2c: [0; 32],
    };
    hex::decode_to_slice(info.c2s_key_hex, &mut keys.c2s).ok()?;
    hex::decode_to_slice(info.s2c_key_hex, &mut keys.s2c).ok()?;
    Some((info.device_id.to_owned(), keys))
}

fn auth_token(text: &str) -> Option<&str> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Auth<'a> {
        v: u8,
        t: &'a str,
        ticket: &'a str,
    }
    if text.len() > 256 || !text.trim_ascii_start().starts_with('{') {
        return None;
    }
    let frame: Auth = serde_json::from_str(text).ok()?;
    (frame.v == VERSION && frame.t == "auth" && valid_token(frame.ticket)).then_some(frame.ticket)
}

pub(crate) async fn authenticate(
    state: &crate::state::SharedState,
    socket: &mut WebSocket,
    purpose: WsPurpose,
) -> Option<(String, WsSessionKeys, CancellationToken)> {
    tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        let Message::Text(text) = socket.recv().await?.ok()? else {
            return None;
        };
        let token = Zeroizing::new(auth_token(&text)?.to_owned());
        let layout = state.layout.clone();
        let (device, keys) = state
            .control_io
            .run(move || claim(&layout, &token, purpose))
            .await
            .ok()??;
        let cancelled = state.devices.session_token(&device)?;
        Some((device, keys, cancelled))
    })
    .await
    .ok()?
}

fn sweep_expired(layout: &StorageLayout) {
    let Ok(entries) = fs::read_dir(tickets_dir(layout)) else {
        return;
    };
    for entry in entries.filter_map(|e| e.ok()) {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if name.starts_with(".mint-") {
            let age = entry
                .metadata()
                .and_then(|m| m.modified())
                .ok()
                .and_then(|modified| modified.elapsed().ok());
            if age.is_some_and(|age| age.as_millis() >= u128::from(TICKET_TTL_MS)) {
                let _ = fs::remove_file(entry.path());
            }
            continue;
        }
        let ticket = match name.split_once(".claim-") {
            Some((ticket, nonce))
                if nonce.len() == 16 && nonce.bytes().all(|byte| byte.is_ascii_hexdigit()) =>
            {
                ticket
            }
            None => name,
            _ => continue,
        };
        // Only published tickets and abandoned claims belong to the sweeper.
        if ticket_path(layout, ticket).is_none() {
            continue;
        }
        let Ok(data) = fs::read_to_string(entry.path()).map(Zeroizing::new) else {
            continue;
        };
        if live_ticket(&data, ticket, now_ms()).is_none() {
            let _ = fs::remove_file(entry.path());
        }
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn fresh_layout() -> (tempfile::TempDir, StorageLayout) {
        let dir = tempdir().unwrap();
        let layout = StorageLayout::new(dir.path());
        layout.init_directories().unwrap();
        (dir, layout)
    }

    #[test]
    fn v3_mint_uses_both_exchanges_for_each_lane() {
        use libcrux_ml_kem::mlkem768::{decapsulate, generate_key_pair, MlKem768Ciphertext};
        use sha2::{Digest, Sha256};
        let (_d, layout) = fresh_layout();
        let client_secret = x25519_dalek::StaticSecret::from([5u8; 32]);
        let client_pub = x25519_dalek::PublicKey::from(&client_secret);
        let pair = generate_key_pair([19; 64]);
        for purpose in [WsPurpose::Realtime, WsPurpose::Data] {
            let m = mint(
                &layout,
                "device",
                *client_pub.as_bytes(),
                pair.pk(),
                purpose,
            )
            .unwrap();
            assert!(valid_token(&m.ticket));
            assert!(m.expires_at > now_ms());
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let path = ticket_path(&layout, &m.ticket).unwrap();
                assert_eq!(
                    fs::metadata(path).unwrap().permissions().mode() & 0o777,
                    0o600
                );
            }
            let server_pub: [u8; 32] = BASE64_STANDARD
                .decode(m.server_eph_pub)
                .unwrap()
                .try_into()
                .unwrap();
            let shared = client_secret.diffie_hellman(&x25519_dalek::PublicKey::from(server_pub));
            let ct: [u8; 1088] = BASE64_STANDARD
                .decode(m.mlkem_ct)
                .unwrap()
                .try_into()
                .unwrap();
            let mut material = Zeroizing::new([0u8; 64]);
            material[..32].copy_from_slice(&decapsulate(
                pair.private_key(),
                &MlKem768Ciphertext::from(ct),
            ));
            material[32..].copy_from_slice(
                &Sha256::new()
                    .chain_update(b"obsetync/v3/ml-kem-768")
                    .chain_update(pair.pk())
                    .chain_update(ct)
                    .finalize(),
            );
            let expected =
                crate::secure::derive_ws_keys(shared.as_bytes(), &material, &m.ticket, purpose);
            let (device, keys) = claim(&layout, &m.ticket, purpose).unwrap();
            assert_eq!(device, "device");
            assert_eq!(keys.c2s, expected.c2s);
            assert_eq!(keys.s2c, expected.s2c);
            assert!(claim(&layout, &m.ticket, purpose).is_none());
        }
    }

    fn mint_notify(layout: &StorageLayout) -> String {
        let pair = libcrux_ml_kem::mlkem768::generate_key_pair([37; 64]);
        mint(layout, "device", [9; 32], pair.pk(), WsPurpose::Realtime)
            .unwrap()
            .ticket
    }

    fn edit_ticket(path: &std::path::Path, edit: impl FnOnce(&mut serde_json::Value)) {
        let mut stored = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        edit(&mut stored);
        fs::write(path, serde_json::to_vec(&stored).unwrap()).unwrap();
    }

    #[test]
    fn rejects_wrong_lane_old_tickets_and_mismatched_records() {
        let (_d, layout) = fresh_layout();
        let token = mint_notify(&layout);
        assert!(claim(&layout, &token, WsPurpose::Data).is_none());
        assert!(claim(&layout, &token, WsPurpose::Realtime).is_none());
        for mutation in ["legacy", "version", "mismatch", "lifetime", "empty-key"] {
            let ticket = mint_notify(&layout);
            edit_ticket(
                &ticket_path(&layout, &ticket).unwrap(),
                |record| match mutation {
                    "legacy" => {
                        let fields = record.as_object_mut().unwrap();
                        fields.remove("version");
                        fields.remove("purpose");
                    }
                    "version" => record["version"] = 2.into(),
                    "mismatch" => record["ticket"] = "ab".repeat(32).into(),
                    "lifetime" => record["expires_at"] = u64::MAX.into(),
                    _ => record["c2s_key_hex"] = "".into(),
                },
            );
            assert!(
                claim(&layout, &ticket, WsPurpose::Realtime).is_none(),
                "{mutation}"
            );
        }
    }

    #[test]
    fn auth_is_strictly_v3_and_bounded() {
        let ticket = "ab".repeat(32);
        let auth = serde_json::json!({"v":3,"t":"auth","ticket":ticket});
        assert_eq!(auth_token(&auth.to_string()), Some(ticket.as_str()));
        for invalid in [
            serde_json::json!([3, "auth", ticket]),
            serde_json::json!({"v":2,"t":"auth","ticket":ticket}),
            serde_json::json!({"t":"auth","ticket":ticket}),
            serde_json::json!({"v":3,"t":"sub","ticket":ticket}),
            serde_json::json!({"v":3,"t":"auth","ticket":ticket,"extra":false}),
            serde_json::json!({"v":3,"t":"auth","ticket":ticket.to_uppercase()}),
        ] {
            assert!(auth_token(&invalid.to_string()).is_none());
        }
        assert!(auth_token(&format!("{auth}{}", " ".repeat(256))).is_none());
    }

    #[test]
    fn parallel_claim_has_exactly_one_winner() {
        let (_d, layout) = fresh_layout();
        let ticket = mint_notify(&layout);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(3));
        let mut workers = Vec::new();
        for _ in 0..2 {
            let layout = layout.clone();
            let ticket = ticket.clone();
            let barrier = barrier.clone();
            workers.push(std::thread::spawn(move || {
                barrier.wait();
                claim(&layout, &ticket, WsPurpose::Realtime).is_some()
            }));
        }
        barrier.wait();
        let winners = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .filter(|won| *won)
            .count();
        assert_eq!(winners, 1);
    }

    #[test]
    fn parallel_mints_are_all_claimable() {
        let (_d, layout) = fresh_layout();
        let barrier = std::sync::Barrier::new(16);
        std::thread::scope(|scope| {
            let workers: Vec<_> = (0..16)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        (0..16)
                            .map(|_| {
                                let ticket = mint_notify(&layout);
                                claim(&layout, &ticket, WsPurpose::Realtime).is_some()
                            })
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            let successes: Vec<_> = workers
                .into_iter()
                .flat_map(|worker| worker.join().unwrap())
                .collect();
            assert!(
                successes.iter().all(|ok| *ok),
                "a fresh ticket was swept during publication"
            );
        });
    }

    #[test]
    fn sweep_preserves_unpublished_files_and_cleans_abandoned_claims() {
        use std::io::Write;
        let (_d, layout) = fresh_layout();
        let ticket = mint_notify(&layout);
        let path = ticket_path(&layout, &ticket).unwrap();
        let claimed = path.with_extension("claim-0123456789abcdef");
        fs::rename(path, &claimed).unwrap();
        let mut staged = tempfile::Builder::new()
            .prefix(".mint-")
            .tempfile_in(tickets_dir(&layout))
            .unwrap();
        staged.write_all(b"{").unwrap();
        sweep_expired(&layout);
        assert!(
            staged.path().exists(),
            "the sweeper must not unlink an active write"
        );
        assert!(claimed.exists(), "an unexpired claim may still be in use");
        edit_ticket(&claimed, |record| record["expires_at"] = 0.into());
        staged
            .as_file()
            .set_times(fs::FileTimes::new().set_modified(std::time::UNIX_EPOCH))
            .unwrap();
        sweep_expired(&layout);
        assert!(!claimed.exists());
        assert!(
            !staged.path().exists(),
            "abandoned publication is swept after the TTL"
        );
    }

    #[test]
    fn expired_ticket_is_rejected() {
        let (_d, layout) = fresh_layout();
        let token = mint_notify(&layout);
        let path = ticket_path(&layout, &token).unwrap();
        edit_ticket(&path, |record| {
            record["created_at"] = 0.into();
            record["expires_at"] = TICKET_TTL_MS.into();
        });
        assert!(claim(&layout, &token, WsPurpose::Realtime).is_none());
    }

    #[test]
    fn garbage_tickets_never_touch_disk() {
        let (_d, layout) = fresh_layout();
        assert!(claim(&layout, "../../../etc/passwd", WsPurpose::Realtime).is_none());
        assert!(claim(&layout, "short", WsPurpose::Realtime).is_none());
        assert!(claim(&layout, &"zz".repeat(32), WsPurpose::Realtime).is_none());
    }

    #[test]
    fn sweep_removes_expired_and_obsolete_tickets() {
        let (_d, layout) = fresh_layout();
        let live = mint_notify(&layout);
        let dead = mint_notify(&layout);
        let legacy = ticket_path(&layout, &mint_notify(&layout)).unwrap();
        edit_ticket(&legacy, |record| record["version"] = 2.into());
        let dead_path = ticket_path(&layout, &dead).unwrap();
        edit_ticket(&dead_path, |record| record["expires_at"] = 0.into());

        sweep_expired(&layout);
        assert!(!dead_path.exists());
        assert!(!legacy.exists());
        assert!(ticket_path(&layout, &live).unwrap().exists());
    }
}
