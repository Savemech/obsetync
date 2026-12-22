//! Realtime v3. A client presents its one-use ticket in the first auth
//! frame. The server confirms with a sealed ready message. Subscriptions,
//! notifications, presence and live updates all use sealed binary frames.

use crate::secure;
use crate::state::SharedState;
use crate::ws_ticket;
use axum::{
    extract::ws::{Message, Utf8Bytes, WebSocket, WebSocketUpgrade},
    extract::{RawQuery, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use futures_util::stream::SplitStream;
use futures_util::{SinkExt, StreamExt};

const MAX_VAULTS_PER_SUB: usize = 16;
// Match the client's receive queue, including a base64-encoded CRDT update.
const MAX_MESSAGE_BYTES: usize = 8 * 1024 * 1024;

pub async fn ws_route(
    State(state): State<SharedState>,
    RawQuery(query): RawQuery,
    upgrade: WebSocketUpgrade,
) -> Response {
    if query.is_some() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    upgrade
        .max_message_size(MAX_MESSAGE_BYTES)
        .max_frame_size(MAX_MESSAGE_BYTES)
        .on_upgrade(move |socket| session(state, socket))
}

#[derive(zeroize::Zeroize, zeroize::ZeroizeOnDrop)]
struct SealCtx {
    keys: secure::WsSessionKeys,
    seq_in: u64,
    seq_out: u64,
}

impl SealCtx {
    fn seal(&mut self, inner_json: &str) -> Option<Vec<u8>> {
        let framed =
            secure::ws_seal(&self.keys.s2c, "s2c", self.seq_out, inner_json.as_bytes()).ok()?;
        self.seq_out = self.seq_out.checked_add(1)?;
        Some(framed)
    }

    fn open(&mut self, frame: &[u8]) -> Option<String> {
        let plain = secure::ws_open(&self.keys.c2s, "c2s", self.seq_in, frame).ok()?;
        self.seq_in = self.seq_in.checked_add(1)?;
        String::from_utf8(plain).ok()
    }
}

async fn session(state: SharedState, mut socket: WebSocket) {
    let Some((device_id, keys, session_cancelled)) =
        ws_ticket::authenticate(&state, &mut socket, secure::WsPurpose::Realtime).await
    else {
        return;
    };
    let (mut sink, mut stream) = socket.split();
    let device_short = format!("{device_id:.12}");
    let mut seal = SealCtx {
        keys,
        seq_in: 0,
        seq_out: 0,
    };
    let presence_session = state.new_presence_session_id();

    // Sealed handshake ack — also proves to the client that both sides
    // derived the same keys before it sends anything sensitive.
    let ready = serde_json::json!({"v": ws_ticket::VERSION, "t": "ready"}).to_string();
    match seal.seal(&ready) {
        Some(frame) => {
            if sink.send(Message::Binary(frame.into())).await.is_err() {
                return;
            }
        }
        None => return,
    }

    // Wait for the (sealed) sub frame.
    let subscription = tokio::select! {
        _ = session_cancelled.cancelled() => return,
        result = tokio::time::timeout(
            ws_ticket::HANDSHAKE_TIMEOUT,
            read_sub_sealed(&mut stream, &mut seal),
        ) => result,
    };
    let (vaults, sync_status) = match subscription {
        Ok(Some((v, sync_status))) if !v.is_empty() => (v, sync_status),
        _ => {
            if let Some(f) = seal.seal(&bye("expected sub frame")) {
                let _ = sink.send(Message::Binary(f.into())).await;
            }
            return;
        }
    };
    tracing::info!(device = %device_short, vaults = ?vaults, "ws: v3 subscribed");
    let _live = state.devices.live_socket(&device_id, false);
    state.devices.note_live(
        &device_id,
        crate::devices::LiveActivity::Check,
        crate::devices::LiveChannel::Ws,
        0,
        (vaults.len() == 1).then(|| vaults[0].as_str()),
    );

    // Device name for presence frames — fetched once.
    let device_name = state
        .devices
        .get(&device_id)
        .map(|d| d.name)
        .unwrap_or_else(|| device_short.clone());

    // Fan-in: per-vault forwarders → one outbound queue.
    let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<Utf8Bytes>(32);
    let mut forwarders = tokio::task::JoinSet::new();
    for vault in &vaults {
        let mut rx = state.subscribe_roots(vault);
        let tx = out_tx.clone();
        let my_device = device_id.clone();
        forwarders.spawn(async move {
            loop {
                match rx.recv().await {
                    Ok(frame) => {
                        let Some(frame) = frame.for_device(&my_device) else {
                            continue;
                        };
                        if tx.send(frame).await.is_err() {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        });
    }
    drop(out_tx);

    // Fresh subscriber immediately learns who is where (minus itself).
    for vault in &vaults {
        for frame in state.presence_snapshot(vault, &device_id) {
            if let Some(f) = seal.seal(&frame) {
                if sink.send(Message::Binary(f.into())).await.is_err() {
                    return;
                }
            }
        }
    }

    let mut demand = sync_status.then(|| state.devices.live_demand());
    let mut reported_demand = None;
    loop {
        if let Some(receiver) = demand.as_mut() {
            let requested = *receiver.borrow_and_update();
            if reported_demand != Some(requested) {
                let Some(frame) = seal.seal(&activity_demand(requested)) else {
                    break;
                };
                if sink.send(Message::Binary(frame.into())).await.is_err() {
                    break;
                }
                reported_demand = Some(requested);
            }
        }
        tokio::select! {
            _ = async {
                if let Some(receiver) = demand.as_mut() {
                    let _ = receiver.changed().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {},
            _ = session_cancelled.cancelled() => {
                if let Some(frame) = seal.seal(&bye("device revoked")) {
                    let _ = sink.send(Message::Binary(frame.into())).await;
                }
                break;
            }
            frame = out_rx.recv() => {
                match frame {
                    Some(inner) => {
                        let Some(f) = seal.seal(&inner) else { break };
                        if sink.send(Message::Binary(f.into())).await.is_err() {
                            break;
                        }
                    }
                    None => break,
                }
            }
            msg = stream.next() => {
                match msg {
                    Some(Ok(Message::Binary(data))) => {
                        // A frame that fails to open is tampering or a
                        // desynced counter — kill the session, the client
                        // reconnects with a fresh ticket.
                        let Some(inner) = seal.open(&data) else {
                            tracing::warn!(device = %device_short, "ws: sealed frame failed to open — closing");
                            break;
                        };
                        let Ok(v) = serde_json::from_str::<serde_json::Value>(&inner) else { continue };
                        state.devices.note_live(&device_id, crate::devices::LiveActivity::Check, crate::devices::LiveChannel::Ws, 0,
                            v.get("vault").and_then(|value| value.as_str()).filter(|vault| vaults.iter().any(|known| known.as_str() == *vault)));
                        match v.get("t").and_then(|t| t.as_str()) {
                            Some("ping") => {
                                let pong = serde_json::json!({"v": ws_ticket::VERSION, "t": "pong"}).to_string();
                                let Some(f) = seal.seal(&pong) else { break };
                                if sink.send(Message::Binary(f.into())).await.is_err() {
                                    break;
                                }
                            }
                            Some("presence") => {
                                let vault = v.get("vault").and_then(|x| x.as_str()).unwrap_or("");
                                if vaults.iter().any(|s| s == vault) {
                                    let file = v.get("file").and_then(|x| x.as_str()).map(String::from);
                                    let p_state = v.get("state").and_then(|x| x.as_str()).unwrap_or("active");
                                    state.set_presence(
                                        vault,
                                        &device_id,
                                        presence_session,
                                        &device_name,
                                        file,
                                        if p_state == "idle" { "idle" } else { "active" },
                                    );
                                }
                            }
                            Some("ops") => {
                                // Ph4 live co-editing: an opaque Yjs update for
                                // one note. Persist it to the durable log
                                // (durability never depends on any one client)
                                // and fan the SAME frame out to the note's
                                // peers; the server never interprets the blob.
                                let vault = v.get("vault").and_then(|x| x.as_str()).unwrap_or("");
                                let note = v.get("note").and_then(|x| x.as_str()).unwrap_or("");
                                if !note.is_empty() && vaults.iter().any(|s| s == vault) {
                                    if let Some(b64) = v.get("update").and_then(|x| x.as_str()) {
                                        use base64::prelude::*;
                                        match BASE64_STANDARD.decode(b64) {
                                            Ok(update)
                                                if update.len() <= crate::crdt::MAX_UPDATE_BYTES =>
                                            {
                                                if let Err(e) = state.relay_crdt_update(
                                                    vault,
                                                    note,
                                                    update,
                                                    inner,
                                                ).await {
                                                    tracing::warn!(vault, note, err = %e, "ws: crdt append failed");
                                                }
                                            }
                                            Ok(_) => tracing::warn!(
                                                device = %device_short,
                                                "ws: oversized crdt update dropped"
                                            ),
                                            Err(_) => {} // malformed base64 — ignore
                                        }
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                    Some(Ok(Message::Close(_) | Message::Text(_))) | None => break,
                    Some(Ok(_)) => {} // protocol pings
                    Some(Err(_)) => break,
                }
            }
        }
    }

    drop(forwarders);
    // Session over → this device is gone from every vault it was visible in.
    for vault in &vaults {
        state.clear_presence(vault, &device_id, presence_session);
    }
    tracing::info!(device = %device_short, "ws: v3 session closed");
}

/// Read sealed frames until the sub arrives, return its vault list and opt-in.
async fn read_sub_sealed(
    stream: &mut SplitStream<WebSocket>,
    seal: &mut SealCtx,
) -> Option<(Vec<String>, bool)> {
    while let Some(Ok(msg)) = stream.next().await {
        if matches!(msg, Message::Text(_) | Message::Close(_)) {
            return None;
        }
        if let Message::Binary(data) = msg {
            let inner = seal.open(&data)?;
            let v: serde_json::Value = serde_json::from_str(&inner).ok()?;
            if v.get("t").and_then(|t| t.as_str()) == Some("sub") {
                return Some((extract_vaults(&v), sync_status_requested(&v)));
            }
        }
    }
    None
}

fn extract_vaults(v: &serde_json::Value) -> Vec<String> {
    let mut vaults = Vec::new();
    if let Some(ids) = v.get("vaults").and_then(|ids| ids.as_array()) {
        for id in ids.iter().filter_map(|v| v.as_str()) {
            if crate::devices::validate_vault_id(id).is_ok()
                && !vaults.iter().any(|existing| existing == id)
            {
                vaults.push(id.to_owned());
                if vaults.len() == MAX_VAULTS_PER_SUB {
                    break;
                }
            }
        }
    }
    vaults
}

fn sync_status_requested(v: &serde_json::Value) -> bool {
    v.get("v").and_then(|v| v.as_u64()) == Some(2)
        && v.get("sync_status").and_then(|v| v.as_bool()) == Some(true)
}

fn activity_demand(requested: bool) -> String {
    serde_json::json!({"v": ws_ticket::VERSION, "t": "activity_demand", "requested": requested})
        .to_string()
}

fn bye(reason: &str) -> String {
    serde_json::json!({"v": ws_ticket::VERSION, "t": "bye", "reason": reason}).to_string()
}

#[cfg(test)]
mod tests {

    #[test]
    fn realtime_activity_demand_requires_explicit_opt_in() {
        let legacy = serde_json::json!({"v": 2, "t": "sub", "vaults": ["a"]});
        assert!(!super::sync_status_requested(&legacy));
        assert!(!super::sync_status_requested(
            &serde_json::json!({"v": 2, "sync_status": "true"})
        ));
        assert!(!super::sync_status_requested(
            &serde_json::json!({"v": 3, "sync_status": true})
        ));
        assert!(super::sync_status_requested(
            &serde_json::json!({"v": 2, "sync_status": true})
        ));
        let frame: serde_json::Value =
            serde_json::from_str(&super::activity_demand(false)).unwrap();
        assert_eq!(
            frame,
            serde_json::json!({"v": 3, "t": "activity_demand", "requested": false})
        );
    }

    #[test]
    fn subscriptions_preserve_order_and_bound_distinct_valid_vaults() {
        let mut ids = vec![
            "a".to_owned(),
            "".into(),
            "a".into(),
            "bad\n".into(),
            "x".repeat(1025),
        ];
        ids.extend((0..20).map(|n| n.to_string()));
        let actual = super::extract_vaults(&serde_json::json!({"vaults": ids}));
        let expected: Vec<_> = std::iter::once("a".to_owned())
            .chain((0..15).map(|n| n.to_string()))
            .collect();
        assert_eq!(actual, expected);
    }
}
