use crate::bridge;
use crate::bulk::{
    self, ObjectKind, UploadRecord, UploadStatus, DOWNLOAD_HEADER_BYTES, PACK_HEADER_BYTES,
    RECORD_HEADER_BYTES,
};
use crate::devices;
use crate::error::ServerError;
use crate::perf::{DiffSample, HttpReceiveGuard, RequestPhase, ServerPerfCounters};
use crate::root_head::RootReceipt;
use crate::root_outcome::{self, RootCommit};
use crate::secure;
use crate::state::SharedState;
use crate::storage_writer::{
    DurableObject, StorageObjectKind, StorageWriter, StoreError, StoreOutcome, StoreResult,
    WriterAdmission, WriterClass,
};
use crate::transport_memory::{TransportMemoryError, TransportMemoryReservation};
use axum::{
    body::Body,
    extract::{DefaultBodyLimit, Path, Request, State},
    http::{HeaderMap, Method, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::{get, post},
    Router,
};
use http_body::Body as _;
use sync_core::diff_page::{
    self, MAX_PAGE_BYTES as DIFF_PAGE_BYTES, MAX_PAGE_RECORDS, MAX_PATH_BYTES,
};
use sync_core::hash::{hash_bytes, hash_to_hex, hex_to_hash, FileHash};
use x25519_dalek::StaticSecret;

/// Max body size we'll consume in one shot. Generous to accommodate the
/// occasional large-file blob upload (FastCDC caps chunks at 4 MiB each,
/// while large manifests and root batches can also exceed small defaults).
const MAX_BODY_BYTES: usize = 64 * 1024 * 1024; // 64 MiB

// AES-GCM open briefly owns the sealed input, the full opened plaintext and
// the authenticated inner-body copy returned by `decrypt_request`. Reserve
// all three before `to_bytes`; retaining the owner through handler settlement
// also covers the inner Body after the temporary plaintext is zeroized.
const HTTP_RECEIVE_BUFFER_COPIES: usize = 3;
const HTTP_CONTROL_RESPONSE_BYTES: usize = 64 * 1024;
const HTTP_HISTORY_RESPONSE_BYTES: usize = 32 * 1024;
const LEGACY_HASH_CHECK_ITEMS: usize = 1_000;
const LEGACY_HASH_CHECK_REQUEST_BYTES: usize = 128 * 1024;
const LEGACY_HASH_CHECK_RESPONSE_BYTES: usize = 128 * 1024;
const MAX_ACTIVITY_REPORT_BYTES: usize = 16 * 1024;
const ACTIVITY_PATH: &str = "/api/v1/activity";

struct HttpReceiveAdmission {
    _memory: TransportMemoryReservation,
    _telemetry: HttpReceiveGuard,
}

struct AdmittedResponseBody {
    inner: Body,
    _admission: HttpReceiveAdmission,
}

impl http_body::Body for AdmittedResponseBody {
    type Data = axum::body::Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        std::pin::Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

fn attach_http_admission(
    response: Response,
    admission: &mut Option<HttpReceiveAdmission>,
) -> Response {
    let admission = admission
        .take()
        .expect("HTTP transport admission attached exactly once");
    let (parts, body) = response.into_parts();
    Response::from_parts(
        parts,
        Body::new(AdmittedResponseBody {
            inner: body,
            _admission: admission,
        }),
    )
}

fn http_receive_wire_bound(headers: &HeaderMap, body: &Body) -> Result<Option<usize>, ()> {
    let declared = headers
        .get(axum::http::header::CONTENT_LENGTH)
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| value.parse::<usize>().ok())
                .ok_or(())
        })
        .transpose()?;
    let hinted = body
        .size_hint()
        .upper()
        .map(|bytes| usize::try_from(bytes).map_err(|_| ()))
        .transpose()?;
    let bytes = declared.into_iter().chain(hinted).max();
    if bytes.is_some_and(|bytes| bytes > MAX_BODY_BYTES) {
        return Err(());
    }
    Ok(bytes)
}

fn http_receive_reservation_bytes(wire_bytes: usize) -> Option<usize> {
    wire_bytes
        .max(secure::MIN_REQUEST_LEN)
        .checked_mul(HTTP_RECEIVE_BUFFER_COPIES)
}

fn http_response_plaintext_bound(method: &Method, path: &str) -> usize {
    if path == ACTIVITY_PATH {
        return 1024;
    }
    if method == Method::GET {
        if path.starts_with("/api/v1/root/") {
            crate::root_head::MAX_ROOT_HEAD_BYTES
        } else if path.starts_with("/api/v1/history/") {
            HTTP_HISTORY_RESPONSE_BYTES
        } else if path.starts_with("/api/v1/chunk/") || path.starts_with("/api/v1/content/") {
            // Legacy single-object PUT accepted every pack-store object up to
            // 64 MiB, including ContentChunk. Keep old stored data readable;
            // the 4 MiB chunking target is not yet a storage invariant.
            MAX_BODY_BYTES
        } else {
            HTTP_CONTROL_RESPONSE_BYTES
        }
    } else if is_legacy_hash_check_path(method, path) {
        LEGACY_HASH_CHECK_RESPONSE_BYTES
    } else if (method == Method::PUT && path.starts_with("/api/v1/root/"))
        || (method == Method::POST && path.starts_with("/api/v1/diff/"))
        || (method == Method::POST
            && path
                .strip_prefix("/api/v1/crdt/")
                .is_some_and(|vault| !vault.is_empty() && !vault.contains('/')))
    {
        MAX_BODY_BYTES
    } else if method == Method::POST && path == "/api/v1/bulk/get" {
        BULK_REQUEST_BYTES
    } else if method == Method::POST && path.starts_with("/api/v1/diff-page/") {
        DIFF_PAGE_BYTES
    } else {
        HTTP_CONTROL_RESPONSE_BYTES
    }
}

/// Attribute only object operations to transfer bytes. A root poll, diff,
/// history lookup or object check may identify a vault but is not a download.
fn live_http_operation<'a>(
    method: &Method,
    path: &'a str,
) -> (devices::LiveActivity, Option<&'a str>) {
    use devices::LiveActivity::{Check, Pull, Push};
    let segments = path.strip_prefix("/api/v1/").unwrap_or("");
    let mut parts = segments.split('/');
    let route = parts.next().unwrap_or("");
    let next = parts.next();
    let vault = match route {
        "root" | "root-commit" | "root-outcome" | "root-cancel" | "diff" | "diff-page"
        | "history" | "rollback" | "crdt" => next,
        _ => None,
    };
    let object = matches!((route, next, parts.next(), parts.next()),
        ("chunk" | "content", Some(hash), None, None) | ("content", Some("manifest" | "chunk"), Some(hash), None)
            if hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let activity = if (object && method == Method::GET)
        || (path == "/api/v1/bulk/get" && method == Method::POST)
    {
        Pull
    } else if (object && method == Method::PUT)
        || (path == "/api/v1/bulk/put" && method == Method::POST)
    {
        Push
    } else {
        Check
    };
    (activity, vault)
}

fn is_legacy_hash_check_path(method: &Method, path: &str) -> bool {
    method == Method::POST
        && matches!(
            path,
            "/api/v1/chunks/check"
                | "/api/v1/content/check"
                | "/api/v1/content/manifests/check"
                | "/api/v1/content/chunks/check"
        )
}

fn http_response_reservation_bytes(plaintext_bytes: usize) -> Option<usize> {
    // Handler Bytes and the final in-place-sealed wire Vec coexist. The
    // status prefix, response header and GCM tag are charged exactly.
    let wire_bytes = plaintext_bytes
        .checked_add(2)?
        .checked_add(secure::RESPONSE_HEADER_LEN)?
        .checked_add(secure::TAG_LEN)?;
    plaintext_bytes.checked_add(wire_bytes)
}

fn http_transport_reservation_bytes(wire_bytes: usize, response_bytes: usize) -> Option<usize> {
    // The sealed request is dropped immediately after open and the handler
    // settles before its response is aggregated, so these peaks are
    // sequential. One atomic max reservation avoids nested self-deadlock.
    Some(
        http_receive_reservation_bytes(wire_bytes)?
            .max(http_response_reservation_bytes(response_bytes)?),
    )
}

/// Authenticated bulk-v1 limits. The legacy sealed middleware accepts larger
/// single-object requests, while the buffering fast path stays deliberately
/// small enough for old mobile renderers and bounded server allocations.
pub(crate) const BULK_REQUEST_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const BULK_OBJECTS: usize = 256;
pub(crate) const BULK_OBJECT_BYTES: usize = 1024 * 1024 - 1;
pub(crate) const WS_FRAME_BYTES: usize = 4 * 1024 * 1024;
const STORAGE_CONTROL_BYTES: usize = 8 * 1024 * 1024;
// HTTP handlers retain the extracted body while validation may build one
// owned payload copy for the durable writer. Charge both byte-bearing buffers
// before entering the blocking pool. Parser metadata remains bounded by the
// endpoint's object/manifest structural limits, not by this payload ledger.
const HTTP_STORAGE_PAYLOAD_COPIES: usize = 2;
fn storage_writer_error(error: StoreError) -> ServerError {
    match error {
        StoreError::InvalidObject(message) => ServerError::BadRequest(message),
        StoreError::Busy | StoreError::Closed | StoreError::Io(_) => {
            ServerError::ServiceUnavailable(error.to_string())
        }
    }
}

async fn store_one_object(
    state: &SharedState,
    admission: WriterAdmission,
    kind: StorageObjectKind,
    hash: FileHash,
    bytes: Vec<u8>,
) -> Result<StoreOutcome, ServerError> {
    let mut results = state
        .storage_writer
        .store_admitted(admission, vec![DurableObject { kind, hash, bytes }])
        .await
        .map_err(storage_writer_error)?;
    results
        .pop()
        .ok_or_else(|| ServerError::Internal("storage writer returned no object result".into()))?
        .map_err(storage_writer_error)
}

fn admit_object_request(
    state: &SharedState,
    owner: &str,
    kind: StorageObjectKind,
    bytes: usize,
) -> Result<WriterAdmission, ServerError> {
    let retained_payload_bytes = bytes
        .checked_mul(HTTP_STORAGE_PAYLOAD_COPIES)
        .ok_or_else(|| ServerError::PayloadTooLarge("HTTP storage workset overflow".into()))?;
    state
        .storage_writer
        .admit_batch_for(
            owner,
            if kind == StorageObjectKind::IndexChunk
                && retained_payload_bytes <= STORAGE_CONTROL_BYTES
            {
                WriterClass::Control
            } else {
                WriterClass::Bulk
            },
            retained_payload_bytes,
        )
        .map_err(storage_writer_error)
}

fn read_stored_object_blocking(
    writer: &StorageWriter,
    kind: StorageObjectKind,
    hash: &FileHash,
) -> Result<Option<Vec<u8>>, ServerError> {
    writer
        .read(kind, hash)
        .map_err(|error| ServerError::Internal(error.to_string()))
}

async fn read_stored_object(
    state: &SharedState,
    kind: StorageObjectKind,
    hash: FileHash,
) -> Result<Option<Vec<u8>>, ServerError> {
    let writer = state.storage_writer.clone();
    writer
        .run_blocking(move |writer| read_stored_object_blocking(&writer, kind, &hash))
        .await
        .map_err(|error| ServerError::ServiceUnavailable(error.to_string()))?
}

/// Authenticated device id, inserted into request extensions by
/// `secure_envelope` after bearer validation.
#[derive(Clone)]
pub struct DeviceIdExt(pub String);

/// Authenticated per-process HTTP channel id, inserted by `secure_envelope`.
/// Unlike `DeviceIdExt`, this changes whenever the plugin establishes a new
/// hybrid channel and therefore cannot carry stale runtime capabilities across
/// a plugin downgrade/reload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClientSessionExt(pub [u8; 32]);

/// Transport-v3 middleware. Every post-decrypt outcome is returned as an
/// encrypted semantic status over wire HTTP 200. Invalid envelopes collapse
/// to one constant 256-byte decoy; pre-receive process saturation is the sole
/// plaintext 503 so a valid client can back off instead of treating pressure
/// as a stale cryptographic session.
async fn secure_envelope(
    State(state): State<SharedState>,
    request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path().to_owned();
    let started = std::time::Instant::now();
    state.perf.request_started();
    state
        .perf
        .record_request_phase(RequestPhase::QueueWait, std::time::Duration::ZERO);
    if request.method() != Method::POST {
        state.perf.record_request_error();
        tracing::warn!(path = %path, "transport-v3 request used a non-POST wire method");
        return decrypt_failure_decoy(state.perf.as_ref());
    }
    let Some(method) = request
        .headers()
        .get("X-Obsetync-Method")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<Method>().ok())
    else {
        state.perf.record_request_error();
        tracing::warn!(path = %path, "transport-v3 request omitted/invalidated semantic method");
        return decrypt_failure_decoy(state.perf.as_ref());
    };

    let wire_cap = match path.as_str() {
        secure::BOOTSTRAP_PATH => secure::BOOTSTRAP_REQUEST_LEN,
        secure::ENROLLMENT_PATH => 2048,
        ACTIVITY_PATH => {
            secure::MIN_REQUEST_LEN
                + secure::BEARER_LEN
                + secure::SEQUENCE_LEN
                + MAX_ACTIVITY_REPORT_BYTES
        }
        _ => MAX_BODY_BYTES,
    };
    let wire_bound = match http_receive_wire_bound(request.headers(), request.body()) {
        Ok(Some(bytes)) if bytes <= wire_cap => bytes,
        Ok(None) => {
            state.perf.record_http_receive_unknown_length();
            wire_cap
        }
        Ok(Some(_)) | Err(()) => {
            state.perf.record_http_receive_oversized();
            state.perf.record_request_error();
            tracing::warn!(method = %method, path = %path, "transport-v3 request length rejected before receive");
            return decrypt_failure_decoy(state.perf.as_ref());
        }
    };
    let response_bound = http_response_plaintext_bound(&method, &path);
    let Some(reserved_bytes) = http_transport_reservation_bytes(wire_bound, response_bound) else {
        state.perf.record_http_receive_oversized();
        state.perf.record_request_error();
        tracing::warn!(method = %method, path = %path, "transport-v3 receive workset overflow");
        return decrypt_failure_decoy(state.perf.as_ref());
    };
    let available_bytes = state.transport_memory.available_bytes();
    let memory = match state.transport_memory.try_reserve(reserved_bytes) {
        Ok(owner) => owner,
        Err(TransportMemoryError::Busy) => {
            state.perf.record_http_receive_busy();
            state.perf.record_request_error();
            tracing::warn!(
                method = %method,
                path = %path,
                reserved_bytes,
                available_bytes,
                "transport-v3 receive admission busy"
            );
            return receive_busy_response();
        }
        Err(TransportMemoryError::Oversized) => {
            state.perf.record_http_receive_oversized();
            state.perf.record_request_error();
            tracing::warn!(
                method = %method,
                path = %path,
                reserved_bytes,
                capacity_bytes = state.transport_memory.capacity_bytes(),
                "transport-v3 receive admission exceeds process budget"
            );
            return decrypt_failure_decoy(state.perf.as_ref());
        }
    };
    let mut receive_admission = Some(HttpReceiveAdmission {
        _memory: memory,
        _telemetry: state.perf.begin_http_receive(reserved_bytes),
    });

    let (mut parts, body) = request.into_parts();
    let body_bytes = match axum::body::to_bytes(body, wire_bound).await {
        Ok(bytes) => bytes,
        Err(_) => {
            state.perf.record_http_receive_bounded_failure();
            state.perf.record_request_error();
            tracing::warn!(method = %method, path = %path, "transport-v3 request body unavailable");
            return attach_http_admission(
                decrypt_failure_decoy(state.perf.as_ref()),
                &mut receive_admission,
            );
        }
    };
    if body_bytes.len() > wire_bound {
        state.perf.record_http_receive_oversized();
        state.perf.record_request_error();
        tracing::warn!(
            method = %method,
            path = %path,
            declared_bytes = wire_bound,
            received_bytes = body_bytes.len(),
            "transport-v3 request exceeded declared receive bound"
        );
        return attach_http_admission(
            decrypt_failure_decoy(state.perf.as_ref()),
            &mut receive_admission,
        );
    }
    state
        .perf
        .record_wire_request_bytes(body_bytes.len() as u64);
    let server_private = StaticSecret::from(state.server_priv_bytes);
    let envelope_started = std::time::Instant::now();
    let decrypted_result = {
        let eph = state.eph.read().expect("eph state poisoned");
        secure::decrypt_request(&body_bytes, &server_private, &eph, method.as_str(), &path)
    };
    let envelope_elapsed = envelope_started.elapsed();
    state
        .perf
        .record_request_phase(RequestPhase::EnvelopeOpen, envelope_elapsed);
    let mut decrypted = match decrypted_result {
        Ok(value) => value,
        Err(error) => {
            state.perf.record_request_error();
            tracing::warn!(method = %method, path = %path, reason = %error, "transport-v3 envelope rejected");
            return attach_http_admission(
                decrypt_failure_decoy(state.perf.as_ref()),
                &mut receive_admission,
            );
        }
    };
    drop(body_bytes);
    state
        .perf
        .record_plaintext_request_bytes(decrypted.inner_body.len() as u64);

    let auth_started = std::time::Instant::now();
    parts
        .extensions
        .insert(ClientSessionExt(decrypted.client_session));
    let device_short = match decrypted.mode {
        secure::TransportMode::Bootstrap => "bootstrap".to_owned(),
        secure::TransportMode::Enrollment => "enrollment".to_owned(),
        secure::TransportMode::Default => {
            let authenticated = match state.devices.authenticate(&decrypted.bearer_token) {
                Ok(device) => device,
                Err(devices::AuthenticationError::Unknown) => {
                    state
                        .perf
                        .record_request_phase(RequestPhase::TokenReplay, auth_started.elapsed());
                    state.perf.record_request_error();
                    tracing::warn!(method = %method, path = %path, "transport-v3 unknown bearer");
                    return admitted_encrypted_semantic_response(
                        &decrypted,
                        StatusCode::UNAUTHORIZED,
                        br#"{"error":"unknown_bearer"}"#,
                        &method,
                        &path,
                        state.perf.as_ref(),
                        &mut receive_admission,
                    );
                }
                Err(devices::AuthenticationError::Revoked) => {
                    state
                        .perf
                        .record_request_phase(RequestPhase::TokenReplay, auth_started.elapsed());
                    state.perf.record_request_error();
                    tracing::warn!(method = %method, path = %path, "revoked device attempted request");
                    return admitted_encrypted_semantic_response(
                        &decrypted,
                        StatusCode::FORBIDDEN,
                        br#"{"error":"revoked"}"#,
                        &method,
                        &path,
                        state.perf.as_ref(),
                        &mut receive_admission,
                    );
                }
            };
            let device_id = authenticated.device_id;
            let device_short = device_id[..device_id.len().min(12)].to_owned();

            let request_sequence = decrypted.sequence;
            let replay_result = match state
                .sequences
                .check_in_memory(&device_id, request_sequence)
            {
                Some(decision) => Ok(decision),
                None => {
                    let sequence_state = state.clone();
                    let sequence_device = device_id.clone();
                    match state
                        .control_io
                        .run(move || {
                            sequence_state
                                .sequences
                                .check_and_record(&sequence_device, request_sequence)
                        })
                        .await
                    {
                        Ok(result) => result,
                        Err(error) => {
                            state.perf.record_request_phase(
                                RequestPhase::TokenReplay,
                                auth_started.elapsed(),
                            );
                            state.perf.record_request_error();
                            tracing::error!(device = %device_short, reason = %error, "anti-replay reservation task failed");
                            return admitted_encrypted_semantic_response(
                                &decrypted,
                                StatusCode::INTERNAL_SERVER_ERROR,
                                br#"{"error":"anti_replay_unavailable"}"#,
                                &method,
                                &path,
                                state.perf.as_ref(),
                                &mut receive_admission,
                            );
                        }
                    }
                }
            };
            match replay_result {
                Ok(crate::seq_tracker::ReplayDecision::Accepted) => {}
                Ok(crate::seq_tracker::ReplayDecision::Replay { greatest_seen }) => {
                    let body = serde_json::json!({
                        "error": "replay",
                        "last_seen_seq": greatest_seen,
                    })
                    .to_string();
                    tracing::warn!(device = %device_short, sequence = decrypted.sequence, greatest_seen, "transport-v3 replay rejected");
                    state
                        .perf
                        .record_request_phase(RequestPhase::TokenReplay, auth_started.elapsed());
                    state.perf.record_request_error();
                    return admitted_encrypted_semantic_response(
                        &decrypted,
                        StatusCode::UNAUTHORIZED,
                        body.as_bytes(),
                        &method,
                        &path,
                        state.perf.as_ref(),
                        &mut receive_admission,
                    );
                }
                Err(error) => {
                    state
                        .perf
                        .record_request_phase(RequestPhase::TokenReplay, auth_started.elapsed());
                    state.perf.record_request_error();
                    tracing::error!(device = %device_short, reason = %error, "anti-replay state persistence failed");
                    return admitted_encrypted_semantic_response(
                        &decrypted,
                        StatusCode::INTERNAL_SERVER_ERROR,
                        br#"{"error":"anti_replay_unavailable"}"#,
                        &method,
                        &path,
                        state.perf.as_ref(),
                        &mut receive_admission,
                    );
                }
            }
            parts.extensions.insert(DeviceIdExt(device_id));
            device_short
        }
    };
    let auth_elapsed = auth_started.elapsed();
    state
        .perf
        .record_request_phase(RequestPhase::TokenReplay, auth_elapsed);

    let live_device = parts
        .extensions
        .get::<DeviceIdExt>()
        .map(|device| device.0.clone());
    parts.method = method.clone();
    let inner_body_len = decrypted.inner_body.len();
    let inner_body = std::mem::take(&mut decrypted.inner_body);
    let mut inner_request = Request::from_parts(parts, Body::from(inner_body));
    inner_request
        .headers_mut()
        .remove(axum::http::header::CONTENT_LENGTH);
    let handler_started = std::time::Instant::now();
    let inner_response = next.run(inner_request).await;
    let semantic_status = inner_response.status();
    let (_, response_body) = inner_response.into_parts();
    let response_bytes = if semantic_status == StatusCode::NO_CONTENT
        || semantic_status == StatusCode::NOT_MODIFIED
    {
        axum::body::Bytes::new()
    } else {
        match axum::body::to_bytes(response_body, response_bound).await {
            Ok(bytes) => bytes,
            Err(_) => {
                state
                    .perf
                    .record_request_phase(RequestPhase::Handler, handler_started.elapsed());
                state.perf.record_request_error();
                tracing::error!(device = %device_short, method = %method, path = %path, "handler response body unavailable");
                return admitted_encrypted_semantic_response(
                    &decrypted,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    br#"{"error":"internal"}"#,
                    &method,
                    &path,
                    state.perf.as_ref(),
                    &mut receive_admission,
                );
            }
        }
    };
    let handler_elapsed = handler_started.elapsed();
    state
        .perf
        .record_request_phase(RequestPhase::Handler, handler_elapsed);
    if !semantic_status.is_success() {
        state.perf.record_request_error();
    }

    tracing::debug!(
        device = %device_short,
        method = %method,
        path = %path,
        sequence = decrypted.sequence,
        status = semantic_status.as_u16(),
        in_body = inner_body_len,
        out_body = response_bytes.len(),
        envelope_open_us = envelope_elapsed.as_micros() as u64,
        token_replay_us = auth_elapsed.as_micros() as u64,
        handler_us = handler_elapsed.as_micros() as u64,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "transport-v3 sync request"
    );
    let mut response = admitted_encrypted_semantic_response(
        &decrypted,
        semantic_status,
        &response_bytes,
        &method,
        &path,
        state.perf.as_ref(),
        &mut receive_admission,
    );
    if let Some(device) = live_device.as_deref() {
        let success = semantic_status.is_success() || semantic_status == StatusCode::NOT_MODIFIED;
        if path != ACTIVITY_PATH {
            let (mut activity, vault) = live_http_operation(&method, &path);
            if !success {
                activity = devices::LiveActivity::Check;
            }
            let bytes = match activity {
                devices::LiveActivity::Pull => response_bytes.len(),
                devices::LiveActivity::Push => inner_body_len,
                _ => 0,
            };
            state
                .devices
                .note_live(device, activity, devices::LiveChannel::Http, bytes, vault);
        }
        if success && state.devices.activity_requested() {
            response.headers_mut().insert(
                "x-obsetync-activity",
                axum::http::HeaderValue::from_static("1"),
            );
        }
    }
    response
}

fn admitted_encrypted_semantic_response(
    request: &secure::DecryptedRequest,
    status: StatusCode,
    body: &[u8],
    method: &Method,
    path: &str,
    perf: &ServerPerfCounters,
    admission: &mut Option<HttpReceiveAdmission>,
) -> Response {
    attach_http_admission(
        encrypted_semantic_response(request, status, body, method, path, perf),
        admission,
    )
}

fn encrypted_semantic_response(
    request: &secure::DecryptedRequest,
    status: StatusCode,
    body: &[u8],
    method: &Method,
    path: &str,
    perf: &ServerPerfCounters,
) -> Response {
    let seal_started = std::time::Instant::now();
    match secure::encrypt_response(
        status.as_u16(),
        body,
        &request.key_material,
        request.mode,
        method.as_str(),
        path,
        &request.nonce_req,
    ) {
        Ok(encrypted) => {
            let seal_elapsed = seal_started.elapsed();
            perf.record_request_phase(RequestPhase::ResponseSeal, seal_elapsed);
            perf.record_response_bytes(encrypted.len() as u64, body.len() as u64);
            tracing::trace!(
                response_seal_us = seal_elapsed.as_micros() as u64,
                "transport-v3 response sealed"
            );
            (
                StatusCode::OK,
                [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
                encrypted,
            )
                .into_response()
        }
        Err(error) => {
            perf.record_request_phase(RequestPhase::ResponseSeal, seal_started.elapsed());
            perf.record_response_seal_failure();
            tracing::error!(reason = %error, "transport-v3 response encryption failed");
            decrypt_failure_decoy(perf)
        }
    }
}

fn decrypt_failure_decoy(perf: &ServerPerfCounters) -> Response {
    perf.record_response_bytes(256, 0);
    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
        vec![0u8; 256],
    )
        .into_response()
}

fn receive_busy_response() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [
            ("retry-after", "1"),
            ("cache-control", "no-store"),
            ("x-obsetync-backpressure", "receive-memory"),
        ],
        Body::empty(),
    )
        .into_response()
}

pub fn sync_router(state: SharedState) -> Router {
    // Why every per-method path also has a `.post(...)` dispatcher:
    //
    // The plugin tunnels every verb through HTTP POST (iOS' requestUrl drops
    // the body on GET, so we can't rely on semantic verbs on the wire). Axum's
    // MethodRouter dispatches *before* our secure-envelope layer runs — when a
    // POST hits a GET-only route, the MethodRouter routes it to its internal
    // 405 fallback, and our middleware's `next.run(...)` just re-returns that
    // 405 regardless of any method rewrite we perform on `parts.method`. Fix:
    // register an explicit POST handler on each per-method path that reads
    // `X-Obsetync-Method` and delegates to the right semantic handler.
    let protected = Router::new()
        .route(secure::BOOTSTRAP_PATH, post(get_server_eph))
        .route("/api/v1/capabilities", post(post_capabilities))
        .route(ACTIVITY_PATH, post(post_activity))
        .route("/api/v1/bulk/check", post(post_bulk_check))
        .route("/api/v1/bulk/put", post(post_bulk_put))
        .route("/api/v1/bulk/get", post(post_bulk_get))
        .route("/api/v1/root-commit/{vault_id}", post(post_root_commit))
        .route("/api/v1/root-outcome/{vault_id}", post(post_root_outcome))
        .route("/api/v1/root-cancel/{vault_id}", post(post_root_cancel))
        .route(
            "/api/v1/root/{vault_id}",
            get(get_root).put(put_root).post(root_dispatcher),
        )
        .route("/api/v1/diff/{vault_id}", post(post_diff))
        .route("/api/v1/diff-page/{vault_id}", post(post_diff_page))
        .route(
            "/api/v1/root/{vault_id}/{hash}",
            get(get_root_at).post(root_at_dispatcher),
        )
        .route(
            "/api/v1/chunk/{hash}",
            get(get_chunk).put(put_chunk).post(chunk_dispatcher),
        )
        .route("/api/v1/chunks/check", post(post_chunks_check))
        .route(
            "/api/v1/content/{hash}",
            get(get_content).put(put_content).post(content_dispatcher),
        )
        .route("/api/v1/content/check", post(post_content_check))
        .route(
            "/api/v1/content/manifest/{hash}",
            get(get_manifest)
                .put(put_manifest)
                .post(manifest_dispatcher),
        )
        .route(
            "/api/v1/content/manifests/check",
            post(post_manifests_check),
        )
        .route(
            "/api/v1/content/chunk/{hash}",
            get(get_content_chunk)
                .put(put_content_chunk)
                .post(content_chunk_dispatcher),
        )
        .route(
            "/api/v1/content/chunks/check",
            post(post_content_chunks_check),
        )
        .route(
            "/api/v1/history/{vault_id}",
            get(get_history).post(history_dispatcher),
        )
        .route("/api/v1/rollback/{vault_id}", post(post_rollback))
        .route("/api/v1/ws-ticket", post(post_ws_ticket))
        // Legacy note logs and snapshots use sealed HTTP; live edits use WS ops.
        .route("/api/v1/crdt/{vault_id}", post(post_crdt_get))
        .route("/api/v1/crdt/{vault_id}/compact", post(post_crdt_compact))
        .route(
            "/api/v1/crdt/{vault_id}/compact-prefix",
            post(post_crdt_compact_prefix),
        )
        // `Bytes` extractors otherwise retain Axum's implicit 2 MiB ceiling.
        // The envelope already bounds every wire body at MAX_BODY_BYTES, while
        // individual handlers enforce their smaller advertised protocol caps.
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            secure_envelope,
        ));

    Router::new()
        // Health is public (plaintext) — clients ping it before enrollment to
        // check connectivity without needing the server's box pubkey.
        .route("/health", get(health))
        .route(
            "/api/v1/server-key",
            get(get_server_key).layer(axum::middleware::from_fn(enrollment_no_store)),
        )
        .route(
            secure::ENROLLMENT_PATH,
            post(claim_enrollment)
                .layer(DefaultBodyLimit::max(1024))
                .layer(axum::middleware::from_fn_with_state(
                    state.clone(),
                    secure_envelope,
                ))
                .layer(axum::middleware::from_fn(enrollment_no_store)),
        )
        // The notify WebSocket is a sibling of the sealed routes: it
        // self-authenticates with a single-use ticket (minted over the
        // sealed /api/v1/ws-ticket) because secure_envelope buffers whole
        // responses and cannot wrap a stream. Wire-v3 frames are separately
        // sealed; root notifications carry hashes and presence carries paths.
        .route("/api/v1/ws", get(crate::ws::ws_route))
        .route("/api/v1/ws-data", get(crate::ws_data::ws_data_route))
        .merge(protected)
        .with_state(state)
}

async fn enrollment_no_store(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        "no-store".parse().unwrap(),
    );
    response.headers_mut().insert(
        axum::http::header::REFERRER_POLICY,
        "no-referrer".parse().unwrap(),
    );
    response
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct EnrollmentClaim {
    code: String,
    device_name: String,
}

async fn get_server_key(State(state): State<SharedState>) -> impl IntoResponse {
    axum::Json(serde_json::json!({
        "wire_version":"0x03","server_box_pub":state.server_box_pub
    }))
}

async fn claim_enrollment(State(state): State<SharedState>, body: axum::body::Bytes) -> Response {
    {
        let Ok(mut attempts) = state.enrollment_attempts.lock() else {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        };
        let now = std::time::Instant::now();
        while attempts
            .front()
            .is_some_and(|t| now.duration_since(*t) >= std::time::Duration::from_secs(60))
        {
            attempts.pop_front();
        }
        if attempts.len() >= 120 {
            return StatusCode::TOO_MANY_REQUESTS.into_response();
        }
        attempts.push_back(now);
    }
    let Ok(request) = serde_json::from_slice::<EnrollmentClaim>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let b = request.code.as_bytes();
    if b.len() != 9
        || !b[..4].iter().all(u8::is_ascii_uppercase)
        || b[4] != b'-'
        || !b[5..].iter().all(u8::is_ascii_digit)
        || !crate::enrollment::valid_device_name(&request.device_name)
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let layout = state.layout.clone();
    let registry = state.devices.clone();
    let result = state
        .control_io
        .run(move || {
            crate::enrollment::claim_enrollment_named(
                &layout,
                &registry,
                &request.code,
                &request.device_name,
            )
            .map_err(|_| ())
        })
        .await;
    match result {
        Ok(Ok(info)) => {
            let (eph_public, eph_valid_until) = crate::eph_rotation::current_bundle(&state.eph);
            axum::Json(
                serde_json::json!({"device_name":info.device_name,"device_id":info.device_id,
                "bearer_token":info.bearer_token,"server_box_pub":state.server_box_pub,"wire_version":"0x03",
                "eph_endpoint":"/api/v1/server-eph","Es_pub_initial":eph_public,
                "Es_pub_valid_until":eph_valid_until}),
            )
            .into_response()
        }
        Ok(Err(())) => StatusCode::BAD_REQUEST.into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn get_server_eph(
    State(state): State<SharedState>,
    axum::Extension(ClientSessionExt(client)): axum::Extension<ClientSessionExt>,
    body: axum::body::Bytes,
) -> Result<axum::Json<serde_json::Value>, StatusCode> {
    use base64::prelude::*;
    let encapsulated = state
        .control_io
        .run(move || crate::kem::encapsulate(&body))
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        .map_err(|error| match error.kind() {
            std::io::ErrorKind::InvalidInput => StatusCode::BAD_REQUEST,
            _ => StatusCode::SERVICE_UNAVAILABLE,
        })?;
    let (public, valid_until, ticket) = {
        let eph = state
            .eph
            .read()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let ticket = secure::issue_http_ticket(&eph.current, &client, &encapsulated.material)
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        (
            BASE64_STANDARD.encode(eph.current.public),
            eph.current.valid_until,
            ticket,
        )
    };
    let mut bundle = capability_bundle();
    let object = bundle
        .as_object_mut()
        .expect("capability bundle is always an object");
    object.insert("wire_version".into(), serde_json::json!("0x03"));
    object.insert(
        "mlkem_ct".into(),
        serde_json::json!(BASE64_STANDARD.encode(encapsulated.ciphertext)),
    );
    object.insert(
        "mlkem_ticket".into(),
        serde_json::json!(BASE64_STANDARD.encode(ticket)),
    );
    object.insert("Es_pub".into(), serde_json::json!(public));
    object.insert(
        "server_incarnation".into(),
        serde_json::json!(state.root_incarnation),
    );
    object.insert(
        "rotation_timestamp".into(),
        serde_json::json!(valid_until.saturating_sub(crate::eph_rotation::ROTATION_PERIOD_SECONDS)),
    );
    object.insert("valid_until".into(), serde_json::json!(valid_until));
    object.insert(
        "rotation_period_seconds".into(),
        serde_json::json!(crate::eph_rotation::ROTATION_PERIOD_SECONDS),
    );
    object.insert(
        "grace_seconds".into(),
        serde_json::json!(crate::eph_rotation::GRACE_SECONDS),
    );
    Ok(axum::Json(bundle))
}

fn capability_bundle() -> serde_json::Value {
    serde_json::json!({
        // Never advertise a future fast path before this binary can serve it.
        // Keep v1 explicit for old consumers and the fresh-session downgrade;
        // v2 opts new clients into negotiated canonical fragmentation.
        "capabilities": SERVER_CAPABILITIES,
        "live_activity": true,
        "sync_status": true,
        "limits": {
            "http_wire_body_bytes": MAX_BODY_BYTES,
            "http_plaintext_response_bytes": MAX_BODY_BYTES,
            "transport_process_bytes": crate::transport_memory::PROCESS_MEMORY_BYTES,
            "root_response_bytes": crate::root_head::MAX_ROOT_HEAD_BYTES,
            "history_response_bytes": HTTP_HISTORY_RESPONSE_BYTES,
            "legacy_hash_check_request_bytes": LEGACY_HASH_CHECK_REQUEST_BYTES,
            "legacy_hash_check_response_bytes": LEGACY_HASH_CHECK_RESPONSE_BYTES,
            "legacy_hash_check_items": LEGACY_HASH_CHECK_ITEMS,
            "bulk_request_bytes": BULK_REQUEST_BYTES,
            "bulk_objects": BULK_OBJECTS,
            "ws_frame_bytes": WS_FRAME_BYTES,
            "ws_inflight_requests": 4,
            "ws_inflight_bytes": 32 * 1024 * 1024,
            "diff_page_bytes": DIFF_PAGE_BYTES,
            "diff_page_records": MAX_PAGE_RECORDS,
            "diff_path_bytes": MAX_PATH_BYTES,
            "root_commit_request_bytes": root_outcome::MAX_COMMIT_REQUEST_BYTES,
            "root_commit_root_bytes": root_outcome::MAX_ROOT_BYTES,
            "root_outcome_query_bytes": root_outcome::MAX_QUERY_BYTES,
            "root_cancel_request_bytes": root_outcome::MAX_CANCEL_REQUEST_BYTES,
            "root_outcome_receipt_bytes": crate::root_head::MAX_ROOT_RECEIPT_BYTES,
            "root_outcome_streams_per_vault": crate::root_head::MAX_ROOT_RECEIPT_DEVICES,
        },
        "root_outcome": {
            "protocol_version": root_outcome::PROTOCOL_VERSION,
            "retained_per_device": 1,
            "max_sequence": root_outcome::MAX_SEQUENCE,
        }
    })
}

pub(crate) const API_VERSION: u8 = 1;
pub(crate) const SERVER_CAPABILITIES: [&str; 7] = [
    "bulk-http-v1",
    "ws-data-v1",
    "ws-data-v2",
    "paged-diff-v1",
    "tree-v2",
    "root-outcome-v1",
    "root-cancel-v1",
];
const TREE_V2_CAPABILITY: &str = "tree-v2";
const MAX_CAPABILITY_REPORT_BYTES: usize = 8 * 1024;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CapabilityReport {
    protocol_version: u32,
    vault_id: String,
    capabilities: Vec<String>,
    #[serde(default)]
    client_version: Option<String>,
}

async fn post_capabilities(
    State(state): State<SharedState>,
    axum::Extension(device): axum::Extension<DeviceIdExt>,
    axum::Extension(session): axum::Extension<ClientSessionExt>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    if body.len() > MAX_CAPABILITY_REPORT_BYTES {
        return Err(ServerError::PayloadTooLarge(
            "capability report exceeds 8 KiB".into(),
        ));
    }
    let report = if body.is_empty() {
        None
    } else {
        let report: CapabilityReport = serde_json::from_slice(&body).map_err(|error| {
            ServerError::BadRequest(format!("invalid capability report: {error}"))
        })?;
        if report.protocol_version != 1 {
            return Err(ServerError::BadRequest(
                "unsupported capability-report protocol_version".into(),
            ));
        }
        Some(report)
    };

    let devices = state.devices.clone();
    let device_id = device.0;
    let session_id = session.0;
    let vault_id = report.as_ref().map(|report| report.vault_id.clone());
    let capabilities = report
        .as_ref()
        .map(|report| report.capabilities.clone())
        .unwrap_or_default();
    let reported_vault = vault_id.clone();
    let reported_version = report
        .as_ref()
        .and_then(|report| report.client_version.clone());
    let has_report = report.is_some();
    state
        .control_io
        .run(move || {
            devices.report_capabilities(
                &device_id,
                session_id,
                reported_vault.as_deref(),
                &capabilities,
            )?;
            if has_report {
                devices.note_live_version(
                    &device_id,
                    reported_version.as_deref(),
                    reported_vault.as_deref(),
                );
            }
            Ok::<_, std::io::Error>(())
        })
        .await
        .map_err(|error| ServerError::ServiceUnavailable(error.to_string()))?
        .map_err(|error| match error.kind() {
            std::io::ErrorKind::InvalidInput => ServerError::BadRequest(error.to_string()),
            _ => ServerError::Internal(format!("persist capability report: {error}")),
        })?;

    let current_version = if let Some(vault_id) = vault_id {
        let layout = state.layout.clone();
        let perf = state.perf.clone();
        state
            .control_io
            .run(move || {
                let store = crate::storage::VaultStore::with_perf(layout, perf);
                let Some(hash) = store.try_get_current_root(&vault_id)? else {
                    return Ok::<_, ServerError>(1);
                };
                let bytes = store
                    .try_get_root(&vault_id, &hash)?
                    .ok_or_else(|| ServerError::Internal("current root data missing".into()))?;
                let root = decode_stored_root(&bytes, "current")?;
                validate_root_identity(&root, &vault_id, &hash, "current")?;
                Ok(root.version())
            })
            .await
            .map_err(|error| ServerError::ServiceUnavailable(error.to_string()))??
    } else {
        1
    };
    let fleet = state.devices.fleet_capability(TREE_V2_CAPABILITY);
    let mut bundle = capability_bundle();
    bundle["activity_requested"] = serde_json::json!(state.devices.activity_requested());
    bundle["server_incarnation"] = serde_json::json!(state.root_incarnation);
    bundle["tree"] = serde_json::json!({
        "current_version": current_version,
        "fleet_ready": fleet.ready(),
        "ready_devices": fleet.ready_devices,
        "enrolled_devices": fleet.enrolled_devices,
        "activation": if current_version == 2 {
            "active"
        } else if fleet.ready() {
            "eligible"
        } else {
            "blocked"
        },
        "required_client_capability": TREE_V2_CAPABILITY,
    });
    Ok(axum::Json(bundle))
}

/// A sealed empty probe asks whether an administrator is watching; a bounded
/// report is retained only while there is a viewer. No persistent metadata.
async fn post_activity(
    State(state): State<SharedState>,
    axum::Extension(device): axum::Extension<DeviceIdExt>,
    method: Method,
    body: axum::body::Bytes,
) -> Result<StatusCode, ServerError> {
    if method != Method::POST {
        return Err(ServerError::BadRequest("activity requires POST".into()));
    }
    if body.len() > MAX_ACTIVITY_REPORT_BYTES {
        return Err(ServerError::PayloadTooLarge(
            "activity report exceeds 16 KiB".into(),
        ));
    }
    let requested = if body.is_empty() {
        state.devices.activity_requested()
    } else {
        let report: devices::ActivityReport = serde_json::from_slice(&body)
            .map_err(|_| ServerError::BadRequest("invalid activity report".into()))?;
        if !report.valid() {
            return Err(ServerError::BadRequest("invalid activity report".into()));
        }
        state.devices.note_activity_sample(&device.0, report)
    };
    Ok(if requested {
        StatusCode::ACCEPTED
    } else {
        StatusCode::NO_CONTENT
    })
}

// --- Semantic-method dispatchers ---
//
// These handlers are registered for `POST /api/v1/<path>` and read the
// semantic method from `X-Obsetync-Method` to delegate to the real handler.
// They let the authenticated middleware tunnel semantic verbs through the
// wire-POST route selected before middleware dispatch on iOS.

fn semantic_method(headers: &HeaderMap) -> Option<Method> {
    headers
        .get("X-Obsetync-Method")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<Method>().ok())
}

async fn consume_body(request: Request) -> Result<axum::body::Bytes, Response> {
    axum::body::to_bytes(request.into_body(), MAX_BODY_BYTES)
        .await
        .map_err(|_| (StatusCode::BAD_REQUEST, "body read failed").into_response())
}

fn method_not_allowed(path_desc: &str) -> Response {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        format!("invalid or missing X-Obsetync-Method for {}", path_desc),
    )
        .into_response()
}

async fn root_dispatcher(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    request: Request,
) -> Response {
    let device = request
        .extensions()
        .get::<DeviceIdExt>()
        .cloned()
        .unwrap_or_else(|| DeviceIdExt(String::new()));
    let session = request
        .extensions()
        .get::<ClientSessionExt>()
        .copied()
        .unwrap_or(ClientSessionExt([0; 32]));
    match semantic_method(request.headers()) {
        Some(ref m) if m == Method::GET => {
            match get_root(
                State(state),
                Path(vault_id),
                axum::Extension(device),
                axum::Extension(session),
            )
            .await
            {
                Ok(r) => r.into_response(),
                Err(e) => e.into_response(),
            }
        }
        Some(ref m) if m == Method::PUT => {
            let body = match consume_body(request).await {
                Ok(b) => b,
                Err(r) => return r,
            };
            match put_root(
                State(state),
                Path(vault_id),
                axum::Extension(device),
                axum::Extension(session),
                body,
            )
            .await
            {
                Ok(r) => r.into_response(),
                Err(e) => e.into_response(),
            }
        }
        _ => method_not_allowed("/api/v1/root"),
    }
}

async fn root_at_dispatcher(
    State(state): State<SharedState>,
    Path((vault_id, hash)): Path<(String, String)>,
    request: Request,
) -> Response {
    let device = request
        .extensions()
        .get::<DeviceIdExt>()
        .cloned()
        .unwrap_or_else(|| DeviceIdExt(String::new()));
    let session = request
        .extensions()
        .get::<ClientSessionExt>()
        .copied()
        .unwrap_or(ClientSessionExt([0; 32]));
    match semantic_method(request.headers()) {
        Some(ref method) if method == Method::GET => {
            match get_root_at(
                State(state),
                Path((vault_id, hash)),
                axum::Extension(device),
                axum::Extension(session),
            )
            .await
            {
                Ok(response) => response.into_response(),
                Err(error) => error.into_response(),
            }
        }
        _ => method_not_allowed("/api/v1/root/{vault_id}/{hash}"),
    }
}

async fn chunk_dispatcher(
    State(state): State<SharedState>,
    Path(hash): Path<String>,
    request: Request,
) -> Response {
    let device = request
        .extensions()
        .get::<DeviceIdExt>()
        .cloned()
        .unwrap_or_else(|| DeviceIdExt(String::new()));
    match semantic_method(request.headers()) {
        Some(ref m) if m == Method::GET => match get_chunk(State(state), Path(hash)).await {
            Ok(r) => r.into_response(),
            Err(e) => e.into_response(),
        },
        Some(ref m) if m == Method::PUT => {
            let body = match consume_body(request).await {
                Ok(b) => b,
                Err(r) => return r,
            };
            match put_chunk(State(state), axum::Extension(device), Path(hash), body).await {
                Ok(r) => r.into_response(),
                Err(e) => e.into_response(),
            }
        }
        _ => method_not_allowed("/api/v1/chunk"),
    }
}

async fn content_dispatcher(
    State(state): State<SharedState>,
    Path(hash): Path<String>,
    request: Request,
) -> Response {
    let device = request
        .extensions()
        .get::<DeviceIdExt>()
        .cloned()
        .unwrap_or_else(|| DeviceIdExt(String::new()));
    match semantic_method(request.headers()) {
        Some(ref m) if m == Method::GET => match get_content(State(state), Path(hash)).await {
            Ok(r) => r.into_response(),
            Err(e) => e.into_response(),
        },
        Some(ref m) if m == Method::PUT => {
            let body = match consume_body(request).await {
                Ok(b) => b,
                Err(r) => return r,
            };
            match put_content(State(state), axum::Extension(device), Path(hash), body).await {
                Ok(r) => r.into_response(),
                Err(e) => e.into_response(),
            }
        }
        _ => method_not_allowed("/api/v1/content"),
    }
}

async fn manifest_dispatcher(
    State(state): State<SharedState>,
    Path(hash): Path<String>,
    request: Request,
) -> Response {
    let device = request
        .extensions()
        .get::<DeviceIdExt>()
        .cloned()
        .unwrap_or_else(|| DeviceIdExt(String::new()));
    match semantic_method(request.headers()) {
        Some(ref m) if m == Method::GET => match get_manifest(State(state), Path(hash)).await {
            Ok(r) => r.into_response(),
            Err(e) => e.into_response(),
        },
        Some(ref m) if m == Method::PUT => {
            let body = match consume_body(request).await {
                Ok(b) => b,
                Err(r) => return r,
            };
            match put_manifest(State(state), axum::Extension(device), Path(hash), body).await {
                Ok(r) => r.into_response(),
                Err(e) => e.into_response(),
            }
        }
        _ => method_not_allowed("/api/v1/content/manifest"),
    }
}

async fn content_chunk_dispatcher(
    State(state): State<SharedState>,
    Path(hash): Path<String>,
    request: Request,
) -> Response {
    let device = request
        .extensions()
        .get::<DeviceIdExt>()
        .cloned()
        .unwrap_or_else(|| DeviceIdExt(String::new()));
    match semantic_method(request.headers()) {
        Some(ref m) if m == Method::GET => {
            match get_content_chunk(State(state), Path(hash)).await {
                Ok(r) => r.into_response(),
                Err(e) => e.into_response(),
            }
        }
        Some(ref m) if m == Method::PUT => {
            let body = match consume_body(request).await {
                Ok(b) => b,
                Err(r) => return r,
            };
            match put_content_chunk(State(state), axum::Extension(device), Path(hash), body).await {
                Ok(r) => r.into_response(),
                Err(e) => e.into_response(),
            }
        }
        _ => method_not_allowed("/api/v1/content/chunk"),
    }
}

// --- Health ---

async fn health() -> &'static str {
    "{\"ok\":true}"
}

// --- Root Management ---

fn decode_stored_root(
    bytes: &[u8],
    description: &str,
) -> Result<sync_core::versioned_root::VersionedRoot, ServerError> {
    sync_core::versioned_root::VersionedRoot::deserialize(bytes)
        .map_err(|error| ServerError::Internal(format!("corrupt {description} root: {error}")))
}

fn validate_root_identity(
    root: &sync_core::versioned_root::VersionedRoot,
    vault_id: &str,
    expected_hash: &FileHash,
    description: &str,
) -> Result<(), ServerError> {
    if root.vault_id() != vault_id || root.hash() != *expected_hash {
        return Err(ServerError::Internal(format!(
            "{description} root identity mismatch"
        )));
    }
    Ok(())
}

fn require_tree_access(
    state: &SharedState,
    device_id: &str,
    session_id: &[u8; 32],
    vault_id: &str,
    tree_version: u32,
) -> Result<(), ServerError> {
    if tree_version != sync_core::versioned_root::TREE_V2 {
        return Ok(());
    }
    if state
        .devices
        .session_supports(device_id, session_id, vault_id, TREE_V2_CAPABILITY)
    {
        return Ok(());
    }
    Err(ServerError::UpgradeRequired(
        "this vault uses Tree v2; update/reload the Obsetync plugin and retry — enrollment remains valid"
            .into(),
    ))
}

async fn get_root(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    axum::Extension(device): axum::Extension<DeviceIdExt>,
    axum::Extension(session): axum::Extension<ClientSessionExt>,
) -> Result<impl IntoResponse, ServerError> {
    let hash = state
        .vaults
        .try_get_current_root(&vault_id)?
        .ok_or_else(|| ServerError::NotFound(format!("vault '{}' not found", vault_id)))?;

    let data = state
        .vaults
        .try_get_root(&vault_id, &hash)?
        .ok_or_else(|| ServerError::Internal("current root data missing".into()))?;

    let root = decode_stored_root(&data, "current")?;
    validate_root_identity(&root, &vault_id, &hash, "current")?;
    require_tree_access(&state, &device.0, &session.0, &vault_id, root.version())?;

    Ok((StatusCode::OK, data))
}

/// Fetch one immutable root from history. Paged pulls use this instead of the
/// moving `current` pointer so cached-root persistence refers to the exact
/// snapshot whose pages were applied.
async fn get_root_at(
    State(state): State<SharedState>,
    Path((vault_id, hash_hex)): Path<(String, String)>,
    axum::Extension(device): axum::Extension<DeviceIdExt>,
    axum::Extension(session): axum::Extension<ClientSessionExt>,
) -> Result<impl IntoResponse, ServerError> {
    let hash = hex_to_hash(&hash_hex)
        .map_err(|_| ServerError::BadRequest("invalid historical root hash".into()))?;
    let data = state
        .vaults
        .try_get_root(&vault_id, &hash)?
        .ok_or_else(|| ServerError::NotFound("root not found in history".into()))?;
    let root = decode_stored_root(&data, "historical")?;
    validate_root_identity(&root, &vault_id, &hash, "historical")?;
    require_tree_access(&state, &device.0, &session.0, &vault_id, root.version())?;
    Ok((StatusCode::OK, data))
}

/// How many history entries `get_history` returns at most. Every root file
/// must be read to sort by creation time, so the read cost is the full
/// history regardless. Only the newest entries are retained.
const HISTORY_LIMIT: usize = 50;

/// GET /api/v1/history/{vault_id} — the vault's recent root history, newest
/// first, decoded from the stored RootNode metadata. This is what powers the
/// plugin's rollback UI: pick a point in time, roll the vault back to it.
async fn get_history(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    axum::Extension(device): axum::Extension<DeviceIdExt>,
    axum::Extension(session): axum::Extension<ClientSessionExt>,
) -> Result<impl IntoResponse, ServerError> {
    let writer = state.storage_writer.clone();
    writer
        .run_blocking(move |_| read_history(state, vault_id, device, session))
        .await
        .map_err(|error| ServerError::ServiceUnavailable(error.to_string()))?
}

fn read_history(
    state: SharedState,
    vault_id: String,
    device: DeviceIdExt,
    session: ClientSessionExt,
) -> Result<(StatusCode, String), ServerError> {
    if !state.vaults.vault_exists(&vault_id) {
        return Err(ServerError::NotFound(format!(
            "vault '{}' not found",
            vault_id
        )));
    }
    let current = state.vaults.try_get_current_root(&vault_id)?;
    let current_entry = if let Some(current_hash) = current {
        let current_data = state
            .vaults
            .try_get_root(&vault_id, &current_hash)?
            .ok_or_else(|| ServerError::Internal("current root data missing".into()))?;
        let root = decode_stored_root(&current_data, "current")?;
        validate_root_identity(&root, &vault_id, &current_hash, "current")?;
        require_tree_access(&state, &device.0, &session.0, &vault_id, root.version())?;
        crate::root_head::validate_device_id(root.device_id())
            .map_err(|_| ServerError::Internal("current root device identity invalid".into()))?;
        Some((
            (std::cmp::Reverse(root.created_ms()), current_hash),
            serde_json::json!({
                "root": hash_to_hex(&current_hash),
                "parent": root.parent_hash().map(|h| hash_to_hex(&h)),
                "created_ms": root.created_ms(), "device_id": root.device_id(),
                "total_files": root.total_files(), "tree_version": root.version(), "current": true,
            }),
        ))
    } else {
        None
    };

    let roots_dir = state.layout.vault_roots_dir(&vault_id);
    let mut entries = std::collections::BTreeMap::new();
    if let Ok(dir) = std::fs::read_dir(&roots_dir) {
        for e in dir.filter_map(|e| e.ok()) {
            let name = e.file_name().to_string_lossy().to_string();
            let Some(hash_hex) = name.strip_suffix(".bin") else {
                continue;
            };
            let Ok(stored_hash) = hex_to_hash(hash_hex) else {
                continue;
            };
            let Some(bytes) = state.vaults.get_root(&vault_id, &stored_hash) else {
                continue;
            };
            let Ok(root) = sync_core::versioned_root::VersionedRoot::deserialize(&bytes) else {
                continue; // skip corrupt entries rather than failing the listing
            };
            if root.vault_id() != vault_id
                || root.hash() != stored_hash
                || crate::root_head::validate_device_id(root.device_id()).is_err()
            {
                continue;
            }
            let key = (std::cmp::Reverse(root.created_ms()), stored_hash);
            if entries.len() == HISTORY_LIMIT
                && entries
                    .last_key_value()
                    .is_some_and(|(last, _)| key >= *last)
            {
                continue;
            }
            entries.insert(
                key,
                serde_json::json!({
                    "root": hash_to_hex(&stored_hash),
                    "parent": root.parent_hash().map(|h| hash_to_hex(&h)),
                    "created_ms": root.created_ms(),
                    "device_id": root.device_id(),
                    "total_files": root.total_files(),
                    "tree_version": root.version(),
                    "current": current == Some(stored_hash),
                }),
            );
            if entries.len() > HISTORY_LIMIT {
                entries.pop_last();
            }
        }
    }
    if let Some((key, entry)) = current_entry {
        entries.insert(key, entry);
    }
    let entries: Vec<_> = entries.into_values().collect();
    let body = serde_json::json!({ "roots": entries }).to_string();
    if body.len() > HTTP_HISTORY_RESPONSE_BYTES {
        return Err(ServerError::Internal(
            "history response exceeded bounded capacity".into(),
        ));
    }
    Ok((StatusCode::OK, body))
}

/// POST-tunnel dispatcher for /api/v1/history (see sync_router comment).
async fn history_dispatcher(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    request: Request,
) -> Response {
    let device = request
        .extensions()
        .get::<DeviceIdExt>()
        .cloned()
        .unwrap_or_else(|| DeviceIdExt(String::new()));
    let session = request
        .extensions()
        .get::<ClientSessionExt>()
        .copied()
        .unwrap_or(ClientSessionExt([0; 32]));
    match semantic_method(request.headers()) {
        Some(ref m) if m == Method::GET => {
            match get_history(
                State(state),
                Path(vault_id),
                axum::Extension(device),
                axum::Extension(session),
            )
            .await
            {
                Ok(r) => r.into_response(),
                Err(e) => e.into_response(),
            }
        }
        _ => (StatusCode::METHOD_NOT_ALLOWED, "unsupported method").into_response(),
    }
}

/// Mint one hybrid v3 ticket over the authenticated HTTP channel.
async fn post_ws_ticket(
    State(state): State<SharedState>,
    axum::Extension(device): axum::Extension<DeviceIdExt>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Request<'a> {
        client_eph_pub: &'a str,
        mlkem_pub: &'a str,
        purpose: &'a str,
    }

    fn decode_key<const N: usize>(value: &str) -> Result<[u8; N], ServerError> {
        use base64::prelude::*;
        let mut key = [0; N];
        if value.len() != N.div_ceil(3) * 4
            || BASE64_STANDARD.decode_slice(value, &mut key).ok() != Some(N)
        {
            return Err(ServerError::BadRequest(
                "invalid ws-ticket public key".into(),
            ));
        }
        Ok(key)
    }

    if body.len() > 2048 {
        return Err(ServerError::PayloadTooLarge(
            "ws-ticket exceeds 2 KiB".into(),
        ));
    }
    if !body.trim_ascii_start().starts_with(b"{") {
        return Err(ServerError::BadRequest("expected ws-ticket object".into()));
    }
    let request: Request = serde_json::from_slice(&body)
        .map_err(|_| ServerError::BadRequest("invalid v3 ws-ticket request".into()))?;
    let client_pub = decode_key(request.client_eph_pub)?;
    let mlkem_pub = decode_key(request.mlkem_pub)?;
    let purpose = match request.purpose {
        "realtime" => secure::WsPurpose::Realtime,
        "data" => secure::WsPurpose::Data,
        _ => return Err(ServerError::BadRequest("invalid ws-ticket purpose".into())),
    };
    let layout = state.layout.clone();
    let outcome = state
        .control_io
        .run(move || crate::ws_ticket::mint(&layout, &device.0, client_pub, &mlkem_pub, purpose))
        .await
        .map_err(|_| ServerError::ServiceUnavailable("ticket mint unavailable".into()))?
        .map_err(|error| match error.kind() {
            std::io::ErrorKind::InvalidInput | std::io::ErrorKind::InvalidData => {
                ServerError::BadRequest("invalid ws-ticket public key".into())
            }
            _ => ServerError::Internal("ticket mint failed".into()),
        })?;
    Ok(axum::Json(outcome))
}

/// POST /api/v1/crdt/{vault_id} — body is the note path (UTF-8). Returns the
/// note's raw durable update log (`[u32 len][blob]`… frames) so a device can
/// bootstrap the Yjs doc by applying each frame. Empty body on a fresh note.
async fn post_crdt_get(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    let layout = state.layout.clone();
    let log = state
        .storage_writer
        .run_blocking(move |_| {
            let note = std::str::from_utf8(&body)
                .map_err(|_| ServerError::BadRequest("note path not UTF-8".into()))?;
            crate::crdt::read_log(&layout, &vault_id, note, MAX_BODY_BYTES)
                .map_err(|e| ServerError::Internal(format!("crdt read: {}", e)))
        })
        .await
        .map_err(|e| ServerError::ServiceUnavailable(e.to_string()))??;
    Ok((StatusCode::OK, log))
}

// Legacy callers supply no base. Their snapshot is an idempotent Yjs update,
// so append it without discarding any previously accepted frames.
async fn post_crdt_compact(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    crdt_snapshot(state, vault_id, body, None).await
}

// Prefix the legacy request with [u32 LE byte count][32 byte BLAKE3 digest]
// of the framed log the client actually applied when constructing its snapshot.
async fn post_crdt_compact_prefix(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    let header = body
        .get(..36)
        .ok_or_else(|| ServerError::BadRequest("missing CRDT base".into()))?;
    let len = u32::from_le_bytes(header[..4].try_into().unwrap());
    if len == 0 || len as usize > MAX_BODY_BYTES {
        return Err(ServerError::BadRequest("invalid CRDT base length".into()));
    }
    let digest = blake3::Hash::from_bytes(header[4..].try_into().unwrap());
    crdt_snapshot(state, vault_id, body.slice(36..), Some((len, digest))).await
}

async fn crdt_snapshot(
    state: SharedState,
    vault_id: String,
    body: axum::body::Bytes,
    base: Option<(u32, blake3::Hash)>,
) -> Result<impl IntoResponse, ServerError> {
    if body.len() < 2 {
        return Err(ServerError::BadRequest("compact body too short".into()));
    }
    let path_len = u16::from_le_bytes([body[0], body[1]]) as usize;
    if body.len() < 2 + path_len {
        return Err(ServerError::BadRequest(
            "compact body: bad path length".into(),
        ));
    }
    let note = std::str::from_utf8(&body[2..2 + path_len])
        .map_err(|_| ServerError::BadRequest("note path not UTF-8".into()))?
        .to_owned();
    let layout = state.layout.clone();
    let snapshot = body.slice(2 + path_len..);
    if snapshot.len() > crate::crdt::MAX_UPDATE_BYTES || (base.is_some() && snapshot.is_empty()) {
        return Err(ServerError::BadRequest("invalid CRDT snapshot size".into()));
    }
    let accepted = state
        .storage_writer
        .run_blocking(move |_| match base {
            Some((len, digest)) => {
                crate::crdt::compact(&layout, &vault_id, &note, &snapshot, len, &digest)
            }
            None => crate::crdt::append(&layout, &vault_id, &note, &snapshot).map(|()| true),
        })
        .await
        .map_err(|e| ServerError::ServiceUnavailable(e.to_string()))?
        .map_err(|e| ServerError::Internal(format!("crdt compact: {}", e)))?;
    if !accepted {
        return Err(ServerError::Conflict(
            "CRDT base changed; read the log again".into(),
        ));
    }
    Ok((
        StatusCode::OK,
        serde_json::json!({ "ok": true }).to_string(),
    ))
}

/// POST /api/v1/rollback/{vault_id} requires both the target and the reviewed current root.
/// Moves `current` back to a root already in history. Deliberately BYPASSES
/// the stale-tree guard: a rollback is an explicit, human-initiated revert —
/// the exact operation the guard exists to stop when it happens silently.
/// Devices converge on their next pull (the diff is ancestry-agnostic).
async fn post_rollback(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    axum::Extension(device): axum::Extension<DeviceIdExt>,
    axum::Extension(session): axum::Extension<ClientSessionExt>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ConditionalRollback {
        root_hash: String,
        expected_current: String,
    }
    let request: ConditionalRollback = serde_json::from_slice(&body).map_err(|_| {
        ServerError::BadRequest("Rollback requires root_hash and expected_current. Update the plugin or use the admin review.".into())
    })?;
    let expected = hex_to_hash(&request.expected_current)
        .map_err(|_| ServerError::BadRequest("invalid expected current root".into()))?;
    let hash = hex_to_hash(&request.root_hash)
        .map_err(|_| ServerError::BadRequest("invalid root hash".into()))?;

    let vault_lock = state.vault_lock(&vault_id);
    let _vault_guard = vault_lock.lock().await;
    if state.vaults.try_get_current_root(&vault_id)? != Some(expected) {
        return Err(ServerError::Conflict(
            "current root changed; review rollback again".into(),
        ));
    }

    let target_data = state
        .vaults
        .try_get_root(&vault_id, &hash)?
        .ok_or_else(|| ServerError::NotFound("root not found in history".into()))?;
    let target_root = decode_stored_root(&target_data, "rollback target")?;
    validate_root_identity(&target_root, &vault_id, &hash, "rollback target")?;
    require_tree_access(
        &state,
        &device.0,
        &session.0,
        &vault_id,
        target_root.version(),
    )?;
    if target_root.version() == sync_core::versioned_root::TREE_V2 {
        let fleet = state.devices.fleet_capability(TREE_V2_CAPABILITY);
        if !fleet.ready() {
            return Err(ServerError::Conflict(format!(
                "Tree v2 rollback blocked: {}/{} enrolled devices reported support",
                fleet.ready_devices, fleet.enrolled_devices
            )));
        }
    }

    let current_data = state
        .vaults
        .try_get_root(&vault_id, &expected)?
        .ok_or_else(|| ServerError::Internal("current root data missing".into()))?;
    let current_root = decode_stored_root(&current_data, "current")?;
    validate_root_identity(&current_root, &vault_id, &expected, "current")?;
    require_tree_access(
        &state,
        &device.0,
        &session.0,
        &vault_id,
        current_root.version(),
    )?;

    validate_rollback_snapshot(&state, target_root).await?;

    state.vaults.set_current_root(&vault_id, &hash)?;
    state.notify_root_changed(&vault_id, &hash_to_hex(&hash));

    tracing::warn!(
        vault = %vault_id,
        root = %&hash_to_hex(&hash)[..16],
        "rollback via sync API — vault current moved backwards on request"
    );

    Ok((
        StatusCode::OK,
        serde_json::json!({ "ok": true, "root_hash": hash_to_hex(&hash) }).to_string(),
    ))
}

/// Validate the complete historical snapshot before publishing it. The caller
/// holds the vault lock through validation and publication.
pub(crate) async fn validate_rollback_snapshot(
    state: &SharedState,
    root: sync_core::versioned_root::VersionedRoot,
) -> Result<(), ServerError> {
    let expected_count = root.total_files();
    let entries = bridge::run_validate_versioned_root(state.storage_writer.clone(), root)
        .await
        .map_err(|error| ServerError::Conflict(format!("rollback snapshot invalid: {error}")))?;
    if entries.len() as u64 != expected_count {
        return Err(ServerError::Conflict(
            "rollback snapshot file count mismatch".into(),
        ));
    }
    let perf = state.perf.clone();
    state
        .storage_writer
        .run_blocking(move |writer| {
            for entry in entries {
                let invalid = || {
                    ServerError::Conflict(format!(
                        "rollback snapshot content invalid: {:?}",
                        entry.path
                    ))
                };
                if sync_core::fastcdc_chunker::should_chunk(entry.size_bytes) {
                    let bytes = writer
                        .read(StorageObjectKind::Manifest, &entry.hash)
                        .map_err(|_| invalid())?
                        .ok_or_else(invalid)?;
                    let manifest: WireContentManifest =
                        serde_json::from_slice(&bytes).map_err(|_| invalid())?;
                    if manifest.total_size != entry.size_bytes {
                        return Err(invalid());
                    }
                    validate_content_manifest(&writer, &perf, &entry.hash, &manifest)
                        .map_err(|_| invalid())?;
                } else {
                    let bytes = writer
                        .read(StorageObjectKind::Content, &entry.hash)
                        .map_err(|_| invalid())?
                        .ok_or_else(invalid)?;
                    if bytes.len() as u64 != entry.size_bytes || hash_bytes(&bytes) != entry.hash {
                        return Err(invalid());
                    }
                }
            }
            Ok(())
        })
        .await
        .map_err(|error| ServerError::ServiceUnavailable(error.to_string()))?
}

/// Run the stale-tree guard scan and, depending on OBSETYNC_GUARD, refuse
/// the commit (409), log a warning, or do nothing. Called before every
/// `set_current_root` in `put_root` — both fast-forward and merge commits.
async fn enforce_guard(
    state: &SharedState,
    target: crate::guard::GuardTarget,
    device_id: &str,
    current: sync_core::versioned_root::VersionedRoot,
    candidate: sync_core::versioned_root::VersionedRoot,
) -> Result<(), ServerError> {
    let cfg = crate::guard::config();
    if cfg.mode == crate::guard::GuardMode::Off {
        return Ok(());
    }
    let scan = crate::guard::scan_versioned(state.storage_writer.clone(), current, candidate)
        .await
        .map_err(|e| ServerError::Internal(format!("guard scan failed: {}", e)))?;
    if let Some(reason) = scan.triggered(cfg) {
        let vault_id = &target.vault;
        let branch = if target.merge_input.is_some() {
            "merge"
        } else {
            "ff"
        };
        tracing::warn!(
            vault = %vault_id,
            branch,
            reason,
            deletions = scan.deletions,
            content_changes = scan.content_changes,
            mtime_regressions = scan.mtime_regressions,
            current_total = scan.current_total,
            enforced = (cfg.mode == crate::guard::GuardMode::Enforce),
            "put_root: guard tripwire"
        );
        if cfg.mode == crate::guard::GuardMode::Enforce {
            if state.guard_reviews.allow_or_hold(device_id, &target, &scan) {
                tracing::warn!(
                    vault = %vault_id,
                    branch,
                    device = %&device_id[..device_id.len().min(12)],
                    reason,
                    deletions = scan.deletions,
                    "put_root: exact reviewed change approved once"
                );
                return Ok(());
            }
            return Err(ServerError::Conflict(scan.reject_body(reason)));
        }
    }
    Ok(())
}

async fn put_root(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    axum::Extension(device): axum::Extension<DeviceIdExt>,
    axum::Extension(session): axum::Extension<ClientSessionExt>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    let result = publish_root(&state, &vault_id, &device, &session, &body, None).await?;
    Ok((StatusCode::OK, result.to_string()))
}

async fn post_root_commit(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    axum::Extension(device): axum::Extension<DeviceIdExt>,
    axum::Extension(session): axum::Extension<ClientSessionExt>,
    method: Method,
    body: axum::body::Bytes,
) -> Result<Response, ServerError> {
    if method != Method::POST {
        return Ok(method_not_allowed("root-commit"));
    }
    let (commit, root_body) = root_outcome::decode_commit(&body, &vault_id, &device.0)?;
    let result = publish_root(
        &state,
        &vault_id,
        &device,
        &session,
        &root_body,
        Some(&commit),
    )
    .await?;
    Ok(axum::Json(result).into_response())
}

async fn post_root_outcome(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    axum::Extension(device): axum::Extension<DeviceIdExt>,
    method: Method,
    body: axum::body::Bytes,
) -> Result<Response, ServerError> {
    if method != Method::POST {
        return Ok(method_not_allowed("root-outcome"));
    }
    let query = root_outcome::decode_query(&body)?;
    let vault_lock = state.vault_lock(&vault_id);
    let _vault_guard = vault_lock.lock().await;
    let receipt = state.vaults.get_root_receipt(&vault_id, &device.0)?;
    let last_sequence = receipt.as_ref().map_or(0, |receipt| receipt.sequence);
    if let (Some(sequence), Some(receipt)) = (query.sequence, &receipt) {
        if sequence == receipt.sequence {
            if query.mutation_id.as_ref() != Some(&receipt.mutation_id)
                || query.request_hash.as_ref() != Some(&receipt.request_hash)
            {
                return Err(ServerError::Conflict(
                    "root mutation identity does not match stored request".into(),
                ));
            }
            return Ok(axum::Json(root_outcome::terminal_outcome(
                &state.root_incarnation,
                receipt,
            ))
            .into_response());
        }
    }
    let status = match query.sequence {
        None => "stream",
        Some(sequence) if sequence < last_sequence => "expired",
        Some(_) => "unknown",
    };
    Ok(axum::Json(serde_json::json!({
        "protocol_version": 1, "server_incarnation": state.root_incarnation,
        "status": status, "last_sequence": last_sequence,
        "current_root_hash": state.vaults.try_get_current_root(&vault_id)?.map(|hash| hash_to_hex(&hash)),
    })).into_response())
}

async fn post_root_cancel(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    axum::Extension(device): axum::Extension<DeviceIdExt>,
    method: Method,
    body: axum::body::Bytes,
) -> Result<Response, ServerError> {
    if method != Method::POST {
        return Ok(method_not_allowed("root-cancel"));
    }
    let cancellation = root_outcome::decode_cancel(&body, &vault_id, &device.0)?;
    let vault_lock = state.vault_lock(&vault_id);
    let _vault_guard = vault_lock.lock().await;
    let existing = state.vaults.get_root_receipt(&vault_id, &device.0)?;
    if let Some(terminal) =
        root_outcome::replay_or_admit(&cancellation, existing.as_ref(), &state.root_incarnation)?
    {
        return Ok(axum::Json(terminal).into_response());
    }
    let receipt = RootReceipt {
        sequence: cancellation.sequence,
        mutation_id: cancellation.mutation_id,
        request_hash: cancellation.request_hash,
        result: serde_json::json!({"cancelled":true}),
    };
    // Same native publication boundary and per-vault lock as commits. No root
    // candidate, history rewrite, deletion bypass or notification is involved.
    state
        .vaults
        .cancel_root_with_receipt(&vault_id, &device.0, receipt.clone())
        .map_err(root_publication_error)?;
    Ok(axum::Json(root_outcome::terminal_outcome(
        &state.root_incarnation,
        &receipt,
    ))
    .into_response())
}

/// The legacy and outcome routes share validation/merge/guard/publication.
/// The lock spans exact-replay lookup through the actual native commit; it
/// cannot be released by cancellation while a detached writer is still live.
async fn publish_root(
    state: &SharedState,
    vault_id: &str,
    device: &DeviceIdExt,
    session: &ClientSessionExt,
    body: &[u8],
    commit: Option<&RootCommit>,
) -> Result<serde_json::Value, ServerError> {
    // Serialize the read-modify-write on `current` per vault. Without this,
    // two concurrent pushes both observe the same current, both pass the
    // fast-forward check (or merge against a stale current), and the second
    // set_current_root silently drops the first push. Held across the guard
    // scan and merge awaits by design — pushes to ONE vault are serialized
    // (ms for fast-forwards, worst-case seconds for a huge merge), different
    // vaults never contend.
    let vault_lock = state.vault_lock(vault_id);
    let _vault_guard = vault_lock.lock().await;
    if let Some(commit) = commit {
        let receipt = state.vaults.get_root_receipt(vault_id, &device.0)?;
        if let Some(result) =
            root_outcome::replay_or_admit(commit, receipt.as_ref(), &state.root_incarnation)?
        {
            return Ok(result);
        }
    }
    // Read failures must not initialize an existing damaged vault as empty.
    let current_root_hash = state.vaults.try_get_current_root(vault_id)?;
    // Parent hash is prepended to the body as a 64-byte ASCII prefix (hex
    // or empty, space-padded) so it's covered by the AEAD envelope like
    // the rest of the request — keeping it out of an HTTP header means a
    // MITM can't swap it without failing the GCM tag.
    if body.len() < 64 {
        return Err(ServerError::BadRequest(
            "body too short for parent_root prefix".into(),
        ));
    }
    let parent_hex = std::str::from_utf8(&body[..64])
        .map_err(|_| ServerError::BadRequest("parent_root prefix not UTF-8".into()))?
        .trim()
        .to_owned();
    let root_bytes = &body[64..];
    if root_bytes.len() > crate::root_head::MAX_ROOT_HEAD_BYTES {
        return Err(ServerError::PayloadTooLarge(
            "root exceeds bounded root capacity".into(),
        ));
    }

    let mut incoming_root = sync_core::versioned_root::VersionedRoot::deserialize(root_bytes)
        .map_err(|e| ServerError::BadRequest(format!("invalid root: {}", e)))?;

    if incoming_root.vault_id() != vault_id {
        return Err(ServerError::BadRequest(
            "root vault_id does not match request path".into(),
        ));
    }

    // Root bytes and every referenced index/content object are untrusted
    // until this walk succeeds. Besides blocking traversal-shaped paths, the
    // count check prevents a false total_files field from weakening the
    // blast-radius guard. The walk reads compact index nodes, not file data.
    let entries =
        bridge::run_validate_versioned_root(state.storage_writer.clone(), incoming_root.clone())
            .await
            .map_err(|e| ServerError::BadRequest(format!("invalid root structure: {}", e)))?;
    let writer = state.storage_writer.clone();
    writer
        .run_blocking(move |writer| {
            for entry in entries {
                let present = if sync_core::fastcdc_chunker::should_chunk(entry.size_bytes) {
                    stored_manifest_is_usable(&writer, &entry.hash)
                } else {
                    writer.contains(StorageObjectKind::Content, &entry.hash)
                };
                if !present {
                    return Err(ServerError::BadRequest(format!(
                        "root references missing content for {:?}",
                        entry.path
                    )));
                }
            }
            Ok(())
        })
        .await
        .map_err(|error| ServerError::ServiceUnavailable(error.to_string()))??;

    let incoming_hash = incoming_root.hash();

    // History metadata is server-authored. It is not part of the semantic
    // root hash, so trusting client values would let a replay rewrite the
    // displayed author, timestamp, or parent of an existing state.
    match current_root_hash {
        None => {
            // Staged migration: a new vault always starts on the universally
            // supported v1 format. Tree v2 is activated explicitly only after
            // every enrolled device has reported support.
            if incoming_root.version() != sync_core::versioned_root::TREE_V1 {
                return Err(ServerError::Conflict(
                    "Tree v2 is not active for this vault; create it with Tree v1 first".into(),
                ));
            }
            incoming_root.set_history_metadata(unix_time_ms(), None, device.0.clone());
            let incoming_bytes = incoming_root
                .serialize()
                .map_err(|error| ServerError::Internal(format!("serialize root: {error}")))?;
            state
                .vaults
                .store_root(vault_id, &incoming_hash, &incoming_bytes)?;
            let result = commit_root_result(
                state,
                vault_id,
                &device.0,
                &incoming_hash,
                serde_json::json!({ "accepted": true, "root_hash": hash_to_hex(&incoming_hash) }),
                commit,
            )?;
            tracing::info!(
                vault = %vault_id,
                root  = %&hash_to_hex(&incoming_hash)[..16],
                bytes = incoming_bytes.len(),
                "put_root: first push accepted"
            );
            Ok(result)
        }
        Some(current_hash) => {
            let parent_hash = hex_to_hash(&parent_hex)
                .map_err(|_| ServerError::BadRequest("invalid X-Parent-Root header".into()))?;
            let current_data = state
                .vaults
                .try_get_root(vault_id, &current_hash)?
                .ok_or_else(|| ServerError::Internal("current root data missing".into()))?;
            let current_root = decode_stored_root(&current_data, "current")?;
            validate_root_identity(&current_root, vault_id, &current_hash, "current")?;
            require_tree_access(
                state,
                &device.0,
                &session.0,
                vault_id,
                current_root.version(),
            )?;
            if incoming_root.version() != current_root.version() {
                return if current_root.version() == sync_core::versioned_root::TREE_V2 {
                    Err(ServerError::UpgradeRequired(
                        "this vault uses Tree v2; update/reload the Obsetync plugin and retry — enrollment remains valid"
                            .into(),
                    ))
                } else {
                    Err(ServerError::Conflict(
                        "Tree v2 is not active for this vault".into(),
                    ))
                };
            }
            require_tree_access(
                state,
                &device.0,
                &session.0,
                vault_id,
                incoming_root.version(),
            )?;
            incoming_root.set_history_metadata(unix_time_ms(), Some(parent_hash), device.0.clone());
            let incoming_bytes = incoming_root
                .serialize()
                .map_err(|error| ServerError::Internal(format!("serialize root: {error}")))?;

            if current_hash == parent_hash {
                // Fast-forward — parent matches current. The parent claim is
                // self-asserted (a client with a stale tree but a fresh root
                // poller satisfies this check while reverting the vault —
                // incident 2026-07-13), so gate the commit on a content scan.
                let result = serde_json::json!({ "accepted": true, "root_hash": hash_to_hex(&incoming_hash) });
                validate_root_result(state, vault_id, &device.0, &incoming_hash, &result, commit)?;
                enforce_guard(
                    state,
                    crate::guard::GuardTarget {
                        vault: vault_id.to_owned(),
                        current: current_hash,
                        result: incoming_hash,
                        merge_input: None,
                    },
                    &device.0,
                    current_root,
                    incoming_root,
                )
                .await?;

                state
                    .vaults
                    .store_root(vault_id, &incoming_hash, &incoming_bytes)?;
                let result =
                    commit_root_result(state, vault_id, &device.0, &incoming_hash, result, commit)?;
                tracing::info!(
                    vault = %vault_id,
                    root  = %&hash_to_hex(&incoming_hash)[..16],
                    parent = %&hash_to_hex(&parent_hash)[..16],
                    bytes = incoming_bytes.len(),
                    "put_root: fast-forward accepted"
                );
                Ok(result)
            } else {
                // Diverged — need to merge.
                // Find the base (common ancestor).
                // For now, use the parent hash as the base.
                // TODO: walk parent chain to find true common ancestor.
                let base_data = state
                    .vaults
                    .try_get_root(vault_id, &parent_hash)?
                    .ok_or_else(|| {
                        ServerError::BadRequest(
                            "parent root not found in history — full rescan needed".into(),
                        )
                    })?;

                let base_root = decode_stored_root(&base_data, "base")?;
                validate_root_identity(&base_root, vault_id, &parent_hash, "base")?;

                // Run merge via the bridge (handles !Send). The packed store
                // supplies both tree nodes and small-file merge content.
                let incoming_count = incoming_root.total_files();
                let incoming_for_merge = incoming_root;
                let current_for_guard = current_root.clone();
                let mut merge_result = bridge::run_versioned_merge(
                    state.storage_writer.clone(),
                    base_root,
                    current_root,
                    incoming_for_merge,
                )
                .await
                .map_err(|e| ServerError::Internal(format!("merge failed: {}", e)))?;

                check_merge_rebuild_limit(
                    current_for_guard.total_files(),
                    incoming_count,
                    merge_result.new_root.total_files(),
                )?;

                let merged_hash = merge_result.new_root.hash();
                merge_result.new_root.set_history_metadata(
                    unix_time_ms(),
                    Some(current_hash),
                    "server",
                );
                let merged_bytes = merge_result
                    .new_root
                    .serialize()
                    .map_err(|error| ServerError::Internal(format!("serialize merge: {error}")))?;

                // A merge with a poisoned base (claimed parent newer than the
                // pusher's real tree epoch) silently reverts every file the
                // stale side "didn't change since base" — scan the outcome
                // against current before committing it.
                let conflicts: Vec<_> = merge_result.file_conflicts.iter().map(|c| {
                    serde_json::json!({ "path": c.path, "base_hash": hash_to_hex(&c.base_hash),
                        "side_a_hash": hash_to_hex(&c.side_a_hash), "side_b_hash": hash_to_hex(&c.side_b_hash) })
                }).collect();
                let result = serde_json::json!({ "merged": true, "root_hash": hash_to_hex(&merged_hash),
                    "conflicts": conflicts, "auto_resolved": merge_result.auto_resolved_count,
                    "text_merged": merge_result.text_merged_count });
                // A deterministic retention refusal must not consume a user's
                // one-time deletion bypass. IO failures after this check still
                // retain the existing guard/publication failure semantics.
                validate_root_result(state, vault_id, &device.0, &merged_hash, &result, commit)?;
                enforce_guard(
                    state,
                    crate::guard::GuardTarget {
                        vault: vault_id.to_owned(),
                        current: current_hash,
                        result: merged_hash,
                        merge_input: Some((parent_hash, incoming_hash)),
                    },
                    &device.0,
                    current_for_guard,
                    merge_result.new_root,
                )
                .await?;

                // Only accepted states enter history. Root nodes are kept in
                // per-vault history, not the global byte-addressed index:
                // their hash excludes history metadata by design.
                state
                    .vaults
                    .store_root(vault_id, &incoming_hash, &incoming_bytes)?;
                state
                    .vaults
                    .store_root(vault_id, &merged_hash, &merged_bytes)?;

                // Persist the complete result with current, before notifying
                // clients or acknowledging the request. No split receipt file.
                let result =
                    commit_root_result(state, vault_id, &device.0, &merged_hash, result, commit)?;

                tracing::info!(
                    vault = %vault_id,
                    root  = %&hash_to_hex(&merged_hash)[..16],
                    parent = %&hash_to_hex(&parent_hash)[..16],
                    current = %&hash_to_hex(&current_hash)[..16],
                    auto_resolved = merge_result.auto_resolved_count,
                    text_merged = merge_result.text_merged_count,
                    conflicts = conflicts.len(),
                    "put_root: merged divergent roots"
                );

                Ok(result)
            }
        }
    }
}

// Do not merge two client-readable heads into one the client cannot reopen.
// Existing larger vaults and explicitly submitted larger trees stay supported.
fn check_merge_rebuild_limit(current: u64, incoming: u64, merged: u64) -> Result<(), ServerError> {
    let limit = sync_core::MAX_REPLACEMENT_REBUILD_ENTRIES as u64;
    if current <= limit && incoming <= limit && merged > limit {
        return Err(ServerError::Conflict("merge_exceeds_rebuild_limit".into()));
    }
    Ok(())
}

fn commit_root_result(
    state: &SharedState,
    vault: &str,
    device: &str,
    root: &FileHash,
    result: serde_json::Value,
    commit: Option<&RootCommit>,
) -> Result<serde_json::Value, ServerError> {
    let response = if let Some(commit) = commit {
        let receipt = RootReceipt {
            sequence: commit.sequence,
            mutation_id: commit.mutation_id.clone(),
            request_hash: commit.request_hash.clone(),
            result,
        };
        state
            .vaults
            .set_current_root_with_receipt(vault, root, device, receipt.clone())
            .map_err(root_publication_error)?;
        root_outcome::terminal_outcome(&state.root_incarnation, &receipt)
    } else {
        state.vaults.set_current_root(vault, root)?;
        result
    };
    state.notify_root_changed(vault, &hash_to_hex(root));
    Ok(response)
}

fn root_publication_error(error: std::io::Error) -> ServerError {
    // EINVAL can also come from native sync/rename after publication. Only a
    // typed pre-publication validation refusal is a deterministic 413.
    if crate::storage::is_root_publication_refusal(&error) {
        ServerError::PayloadTooLarge(
            "root outcome retention limit reached; publication deferred".into(),
        )
    } else {
        ServerError::Io(error)
    }
}

fn validate_root_result(
    state: &SharedState,
    vault: &str,
    device: &str,
    root: &FileHash,
    result: &serde_json::Value,
    commit: Option<&RootCommit>,
) -> Result<(), ServerError> {
    if let Some(commit) = commit {
        let receipt = RootReceipt {
            sequence: commit.sequence,
            mutation_id: commit.mutation_id.clone(),
            request_hash: commit.request_hash.clone(),
            result: result.clone(),
        };
        state
            .vaults
            .validate_root_receipt(vault, root, device, &receipt)
            .map_err(root_publication_error)?;
    }
    Ok(())
}

fn unix_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

// --- Diff ---

fn load_snapshot_root(
    state: &SharedState,
    vault_id: &str,
    hash: &FileHash,
    description: &str,
) -> Result<sync_core::versioned_root::VersionedRoot, ServerError> {
    let data = state.vaults.try_get_root(vault_id, hash)?.ok_or_else(|| {
        ServerError::BadRequest(format!(
            "{description} root not found in history — full rescan needed"
        ))
    })?;
    let root = decode_stored_root(&data, description)?;
    validate_root_identity(&root, vault_id, hash, description)?;
    Ok(root)
}

fn empty_diff_root(
    vault_id: &str,
    version: u32,
) -> Result<sync_core::versioned_root::VersionedRoot, ServerError> {
    sync_core::versioned_root::empty_root(version, vault_id, "fresh-client")
        .map_err(|error| ServerError::Internal(format!("build empty diff root: {error}")))
}

/// Bounded binary delta page. The first request omits `to_root`; this handler
/// snapshots the current pointer and every continuation is pinned to that
/// immutable history root even if another device publishes meanwhile.
async fn post_diff_page(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    axum::Extension(device): axum::Extension<DeviceIdExt>,
    axum::Extension(session): axum::Extension<ClientSessionExt>,
    body: axum::body::Bytes,
) -> Result<Response, ServerError> {
    let started = std::time::Instant::now();
    let request = diff_page::decode_request(&body)
        .map_err(|error| ServerError::BadRequest(error.to_string()))?;
    let to_hash = match request.to_root {
        Some(hash) => hash,
        None => state
            .vaults
            .try_get_current_root(&vault_id)?
            .ok_or_else(|| ServerError::NotFound(format!("vault '{vault_id}' not found")))?,
    };

    let to_root = load_snapshot_root(&state, &vault_id, &to_hash, "target")?;
    require_tree_access(&state, &device.0, &session.0, &vault_id, to_root.version())?;
    let from_root = if request.from_root == [0; 32] {
        empty_diff_root(&vault_id, to_root.version())?
    } else {
        load_snapshot_root(&state, &vault_id, &request.from_root, "source")?
    };

    let mut diff_result =
        bridge::run_versioned_diff_with_stats(state.storage_writer.clone(), from_root, to_root)
            .await
            .map_err(|error| ServerError::Internal(format!("paged diff failed: {error}")))?;
    diff_page::sort_and_validate_deltas(&mut diff_result.deltas)
        .map_err(|error| ServerError::Internal(format!("invalid computed diff: {error}")))?;
    let encoded = diff_page::encode_page(request.from_root, to_hash, &diff_result.deltas, &request)
        .map_err(|error| ServerError::BadRequest(error.to_string()))?;

    state
        .perf
        .record_request_objects(encoded.record_count as u64);
    state.perf.record_diff(DiffSample {
        nodes_visited: diff_result.stats.nodes_visited,
        nodes_skipped: diff_result.stats.nodes_skipped,
        entries_materialized: diff_result.stats.entries_materialized,
        serialized_bytes: encoded.bytes.len() as u64,
        pages: 1,
        elapsed: started.elapsed(),
    });
    tracing::debug!(
        vault = %vault_id,
        from = %&hash_to_hex(&request.from_root)[..16],
        to = %&hash_to_hex(&to_hash)[..16],
        records = encoded.record_count,
        bytes = encoded.bytes.len(),
        more = encoded.has_more,
        "post_diff_page: encoded snapshot page"
    );

    Ok((
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            "application/vnd.obsetync.diff-page",
        )],
        encoded.bytes,
    )
        .into_response())
}

async fn post_diff(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    axum::Extension(device): axum::Extension<DeviceIdExt>,
    axum::Extension(session): axum::Extension<ClientSessionExt>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    let diff_started = std::time::Instant::now();
    // device_root hash rides in the first 64 bytes of the encrypted body
    // (ASCII hex, space-padded) so it's covered by the AEAD envelope
    // rather than being tamperable in an HTTP header.
    if body.len() < 64 {
        return Err(ServerError::BadRequest(
            "body too short for device_root prefix".into(),
        ));
    }
    let device_root_hex = std::str::from_utf8(&body[..64])
        .map_err(|_| ServerError::BadRequest("device_root prefix not UTF-8".into()))?
        .trim();

    let device_root_hash = hex_to_hash(device_root_hex)
        .map_err(|_| ServerError::BadRequest("invalid device_root hash".into()))?;

    let current_hash = state
        .vaults
        .try_get_current_root(&vault_id)?
        .ok_or_else(|| ServerError::NotFound(format!("vault '{}' not found", vault_id)))?;
    let to_root = load_snapshot_root(&state, &vault_id, &current_hash, "current")?;
    require_tree_access(&state, &device.0, &session.0, &vault_id, to_root.version())?;

    // Same root — no changes.
    if device_root_hash == current_hash {
        state.perf.record_diff(DiffSample {
            nodes_visited: 1,
            nodes_skipped: 1,
            entries_materialized: 0,
            serialized_bytes: 2,
            pages: 1,
            elapsed: diff_started.elapsed(),
        });
        tracing::debug!(
            vault = %vault_id,
            root  = %&hash_to_hex(&current_hash)[..16],
            "post_diff: device in sync (no delta)"
        );
        return Ok((StatusCode::NOT_MODIFIED, "[]".to_string()));
    }

    // A device_root of all zeros is the client signalling "fresh sync — I
    // have nothing locally, give me every file as an addition". This is how
    // first-time enrolled clients (iPhone via BRAT, new desktop install)
    // bootstrap without needing to know an existing server root.
    let from_root = if device_root_hash == [0u8; 32] {
        empty_diff_root(&vault_id, to_root.version())?
    } else {
        load_snapshot_root(&state, &vault_id, &device_root_hash, "device")?
    };

    // Compute deltas via bridge.
    let diff_result =
        bridge::run_versioned_diff_with_stats(state.storage_writer.clone(), from_root, to_root)
            .await
            .map_err(|e| ServerError::Internal(format!("diff failed: {}", e)))?;
    let compute_elapsed = diff_started.elapsed();
    let deltas = diff_result.deltas;

    tracing::info!(
        vault = %vault_id,
        from = %&hash_to_hex(&device_root_hash)[..16],
        to   = %&hash_to_hex(&current_hash)[..16],
        deltas = deltas.len(),
        "post_diff: computed delta"
    );

    // sync-core's `FileDelta.hash` is `[u8; 32]`, which serde encodes as a
    // JSON number array (`[172,42,...]`). The plugin expects hex strings
    // in its DTO. Convert at the wire boundary so the plugin can just
    // interpolate `delta.hash` into URLs like `/api/v1/content/{hash}`.
    let wire_deltas: Vec<WireDelta> = deltas.into_iter().map(WireDelta::from).collect();
    let json = serde_json::to_string(&wire_deltas)?;
    state.perf.record_request_objects(wire_deltas.len() as u64);
    state.perf.record_diff(DiffSample {
        nodes_visited: diff_result.stats.nodes_visited,
        nodes_skipped: diff_result.stats.nodes_skipped,
        entries_materialized: diff_result.stats.entries_materialized,
        serialized_bytes: json.len() as u64,
        pages: 1,
        elapsed: compute_elapsed,
    });
    Ok((StatusCode::OK, json))
}

#[derive(serde::Serialize)]
#[serde(tag = "action", rename_all = "snake_case")]
enum WireDelta {
    Added {
        path: String,
        hash: String,
        size: u64,
        /// Server-side mtime of the entry, so pulling clients can rebase
        /// their local Merkle tree to byte-identical leaf metadata (leaf
        /// hashes cover mtime). Older clients ignore the extra field.
        mtime_ms: u64,
    },
    Modified {
        path: String,
        hash: String,
        size: u64,
        mtime_ms: u64,
    },
    Deleted {
        path: String,
    },
    Renamed {
        path: String,
        old_path: String,
        hash: String,
        size: u64,
        mtime_ms: u64,
    },
}

impl From<sync_core::diff::FileDelta> for WireDelta {
    fn from(d: sync_core::diff::FileDelta) -> Self {
        use sync_core::diff::FileDelta as F;
        match d {
            F::Added {
                path,
                hash,
                size,
                mtime_ms,
            } => WireDelta::Added {
                path,
                hash: hash_to_hex(&hash),
                size,
                mtime_ms,
            },
            F::Modified {
                path,
                hash,
                size,
                mtime_ms,
            } => WireDelta::Modified {
                path,
                hash: hash_to_hex(&hash),
                size,
                mtime_ms,
            },
            F::Deleted { path, .. } => WireDelta::Deleted { path },
            F::Renamed {
                path,
                old_path,
                hash,
                size,
                mtime_ms,
            } => WireDelta::Renamed {
                path,
                old_path,
                hash: hash_to_hex(&hash),
                size,
                mtime_ms,
            },
        }
    }
}

// --- Index Chunks ---

async fn get_chunk(
    State(state): State<SharedState>,
    Path(hash_hex): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    let hash =
        hex_to_hash(&hash_hex).map_err(|_| ServerError::BadRequest("invalid hash".into()))?;
    let data = read_stored_object(&state, StorageObjectKind::IndexChunk, hash)
        .await?
        .ok_or_else(|| ServerError::NotFound(format!("chunk {} not found", hash_hex)))?;
    state.perf.record_request_objects(1);
    Ok((StatusCode::OK, data))
}

async fn put_chunk(
    State(state): State<SharedState>,
    axum::Extension(device): axum::Extension<DeviceIdExt>,
    Path(hash_hex): Path<String>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    let expected =
        hex_to_hash(&hash_hex).map_err(|_| ServerError::BadRequest("invalid hash".into()))?;
    let body_len = body.len();
    let admission =
        admit_object_request(&state, &device.0, StorageObjectKind::IndexChunk, body_len)?;
    let hash_started = std::time::Instant::now();
    let actual = hash_bytes(&body);
    state
        .perf
        .record_hash_verify(body.len() as u64, hash_started.elapsed());
    if expected != actual {
        return Err(ServerError::BadRequest(format!(
            "hash mismatch: expected {}, got {}",
            hash_hex,
            hash_to_hex(&actual)
        )));
    }
    let stored = body.to_vec();
    drop(body);
    store_one_object(
        &state,
        admission,
        StorageObjectKind::IndexChunk,
        expected,
        stored,
    )
    .await?;
    state.perf.record_request_objects(1);
    tracing::debug!(
        hash = %&hash_hex[..hash_hex.len().min(16)],
        bytes = body_len,
        "put_chunk: index chunk stored"
    );
    Ok(StatusCode::NO_CONTENT)
}

struct LegacyHashCheckBatch(Vec<FileHash>);

impl<'de> serde::Deserialize<'de> for LegacyHashCheckBatch {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct BatchVisitor;

        impl<'de> serde::de::Visitor<'de> for BatchVisitor {
            type Value = LegacyHashCheckBatch;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(
                    formatter,
                    "an array of at most {LEGACY_HASH_CHECK_ITEMS} canonical hashes"
                )
            }

            fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                let mut hashes = Vec::with_capacity(
                    sequence
                        .size_hint()
                        .unwrap_or_default()
                        .min(LEGACY_HASH_CHECK_ITEMS),
                );
                while let Some(value) = sequence.next_element::<&'de str>()? {
                    if hashes.len() == LEGACY_HASH_CHECK_ITEMS {
                        return Err(<A::Error as serde::de::Error>::custom(format!(
                            "hash check contains more than {LEGACY_HASH_CHECK_ITEMS} items"
                        )));
                    }
                    if value.len() != 64
                        || !value
                            .bytes()
                            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                    {
                        return Err(<A::Error as serde::de::Error>::custom(
                            "hash check items must be canonical lowercase 64-hex strings",
                        ));
                    }
                    hashes.push(hex_to_hash(value).map_err(|_| {
                        <A::Error as serde::de::Error>::custom("invalid canonical hash")
                    })?);
                }
                Ok(LegacyHashCheckBatch(hashes))
            }
        }

        deserializer.deserialize_seq(BatchVisitor)
    }
}

fn parse_legacy_hash_check(body: &[u8]) -> Result<Vec<FileHash>, ServerError> {
    if body.len() > LEGACY_HASH_CHECK_REQUEST_BYTES {
        return Err(ServerError::PayloadTooLarge(format!(
            "legacy hash check exceeds {LEGACY_HASH_CHECK_REQUEST_BYTES} bytes"
        )));
    }
    serde_json::from_slice::<LegacyHashCheckBatch>(body)
        .map(|batch| batch.0)
        .map_err(|error| {
            ServerError::BadRequest(format!("expected canonical JSON array of hashes: {error}"))
        })
}

async fn process_legacy_hash_check(
    state: &SharedState,
    body: axum::body::Bytes,
    kind: StorageObjectKind,
) -> Result<axum::Json<serde_json::Value>, ServerError> {
    let hashes = parse_legacy_hash_check(&body)?;
    state.perf.record_request_objects(hashes.len() as u64);
    let writer = state.storage_writer.clone();
    let needed = writer
        .run_blocking(move |writer| {
            hashes
                .into_iter()
                .filter(|hash| {
                    if kind == StorageObjectKind::Manifest {
                        !stored_manifest_is_usable(&writer, hash)
                    } else {
                        !writer.contains(kind, hash)
                    }
                })
                .map(|hash| hash_to_hex(&hash))
                .collect::<Vec<_>>()
        })
        .await
        .map_err(|error| ServerError::ServiceUnavailable(error.to_string()))?;
    Ok(axum::Json(serde_json::json!({ "needed": needed })))
}

async fn post_chunks_check(
    State(state): State<SharedState>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    process_legacy_hash_check(&state, body, StorageObjectKind::IndexChunk).await
}

// --- Content (small files) ---

async fn get_content(
    State(state): State<SharedState>,
    Path(hash_hex): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    let hash =
        hex_to_hash(&hash_hex).map_err(|_| ServerError::BadRequest("invalid hash".into()))?;
    let data = read_stored_object(&state, StorageObjectKind::Content, hash)
        .await?
        .ok_or_else(|| ServerError::NotFound(format!("content {} not found", hash_hex)))?;
    state.perf.record_request_objects(1);
    Ok((StatusCode::OK, data))
}

async fn put_content(
    State(state): State<SharedState>,
    axum::Extension(device): axum::Extension<DeviceIdExt>,
    Path(hash_hex): Path<String>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    let expected =
        hex_to_hash(&hash_hex).map_err(|_| ServerError::BadRequest("invalid hash".into()))?;
    let body_len = body.len();
    let admission = admit_object_request(&state, &device.0, StorageObjectKind::Content, body_len)?;
    let hash_started = std::time::Instant::now();
    let actual = hash_bytes(&body);
    state
        .perf
        .record_hash_verify(body.len() as u64, hash_started.elapsed());
    if expected != actual {
        return Err(ServerError::BadRequest("hash mismatch".into()));
    }
    let stored = body.to_vec();
    drop(body);
    store_one_object(
        &state,
        admission,
        StorageObjectKind::Content,
        expected,
        stored,
    )
    .await?;
    state.perf.record_request_objects(1);
    tracing::debug!(
        hash = %&hash_hex[..hash_hex.len().min(16)],
        bytes = body_len,
        "put_content: small-file blob stored"
    );
    Ok(StatusCode::NO_CONTENT)
}

async fn post_content_check(
    State(state): State<SharedState>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    process_legacy_hash_check(&state, body, StorageObjectKind::Content).await
}

// --- Content Manifests ---

const MAX_CONTENT_CHUNK_BYTES: u32 = 4 * 1024 * 1024;
const MAX_MANIFEST_CHUNKS: usize = 1_000_000;

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct WireContentManifest {
    file_hash: String,
    total_size: u64,
    chunks: Vec<WireContentChunkRef>,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct WireContentChunkRef {
    hash: String,
    offset: u64,
    size: u32,
}

/// Validate the manifest itself without reading chunk contents. This cheap
/// pass is used by GET/check so malformed JSON or a missing referenced object
/// becomes repairable without re-hashing every large file on every sync.
fn validate_content_manifest_structure(
    expected_file_hash: &FileHash,
    manifest: &WireContentManifest,
) -> Result<Vec<FileHash>, String> {
    let declared_hash =
        hex_to_hash(&manifest.file_hash).map_err(|_| "invalid manifest file_hash".to_string())?;
    if &declared_hash != expected_file_hash {
        return Err("manifest file_hash does not match request path".into());
    }
    if manifest.chunks.len() > MAX_MANIFEST_CHUNKS {
        return Err("manifest has too many chunks".into());
    }
    if manifest.total_size > 0 && manifest.chunks.is_empty() {
        return Err("non-empty manifest has no chunks".into());
    }

    let mut expected_offset = 0u64;
    let mut chunk_hashes = Vec::with_capacity(manifest.chunks.len());
    for (index, chunk) in manifest.chunks.iter().enumerate() {
        if chunk.offset != expected_offset
            || chunk.size == 0
            || chunk.size > MAX_CONTENT_CHUNK_BYTES
        {
            return Err(format!("invalid manifest chunk layout at index {index}"));
        }
        expected_offset = expected_offset
            .checked_add(u64::from(chunk.size))
            .ok_or_else(|| "manifest size overflow".to_string())?;
        if expected_offset > manifest.total_size {
            return Err("manifest chunks exceed total_size".into());
        }
        chunk_hashes.push(
            hex_to_hash(&chunk.hash).map_err(|_| format!("invalid chunk hash at index {index}"))?,
        );
    }
    if expected_offset != manifest.total_size {
        return Err("manifest chunks do not cover total_size".into());
    }
    if manifest.total_size == 0 && *expected_file_hash != hash_bytes(&[]) {
        return Err("empty manifest does not match file_hash".into());
    }
    Ok(chunk_hashes)
}

/// Validate both manifest structure and the content it names. Chunk PUTs
/// already verify their individual addresses; rechecking here also detects
/// disk corruption and proves the ordered concatenation hashes to the
/// manifest/file-tree hash without ever holding the whole file in memory.
fn validate_content_manifest(
    writer: &StorageWriter,
    perf: &crate::perf::ServerPerfCounters,
    expected_file_hash: &FileHash,
    manifest: &WireContentManifest,
) -> Result<(), ServerError> {
    validate_content_manifest_with_loader(expected_file_hash, manifest, perf, |chunk_hash| {
        writer
            .read(StorageObjectKind::ContentChunk, chunk_hash)
            .ok()
            .flatten()
            .map(std::borrow::Cow::Owned)
    })
}

/// Full manifest validation with a caller-supplied chunk source. Bulk upload
/// uses already hash-verified earlier records before their group is published;
/// legacy upload and reads resolve every chunk from the loose mirror.
fn validate_content_manifest_with_loader<'a>(
    expected_file_hash: &FileHash,
    manifest: &WireContentManifest,
    perf: &crate::perf::ServerPerfCounters,
    mut load_chunk: impl FnMut(&FileHash) -> Option<std::borrow::Cow<'a, [u8]>>,
) -> Result<(), ServerError> {
    let chunk_hashes = validate_content_manifest_structure(expected_file_hash, manifest)
        .map_err(ServerError::BadRequest)?;
    let mut full_hasher = blake3::Hasher::new();
    for (index, (chunk, chunk_hash)) in manifest.chunks.iter().zip(chunk_hashes.iter()).enumerate()
    {
        let bytes = load_chunk(chunk_hash).ok_or_else(|| {
            ServerError::BadRequest(format!("manifest chunk {} is missing", index))
        })?;
        let hash_started = std::time::Instant::now();
        let chunk_matches = hash_bytes(bytes.as_ref()) == *chunk_hash;
        perf.record_hash_check(bytes.len() as u64, hash_started.elapsed(), chunk_matches);
        if bytes.len() != chunk.size as usize || !chunk_matches {
            return Err(ServerError::BadRequest(format!(
                "manifest chunk {} failed size/hash validation",
                index
            )));
        }
        let full_hash_started = std::time::Instant::now();
        full_hasher.update(bytes.as_ref());
        perf.record_hash_verify(bytes.len() as u64, full_hash_started.elapsed());
    }

    if full_hasher.finalize().as_bytes() != expected_file_hash {
        return Err(ServerError::BadRequest(
            "manifest chunks do not hash to file_hash".into(),
        ));
    }
    Ok(())
}

async fn get_manifest(
    State(state): State<SharedState>,
    Path(hash_hex): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    let hash =
        hex_to_hash(&hash_hex).map_err(|_| ServerError::BadRequest("invalid hash".into()))?;
    let writer = state.storage_writer.clone();
    let manifest_label = hash_hex.clone();
    let data = writer
        .run_blocking(move |writer| {
            let data = read_stored_object_blocking(&writer, StorageObjectKind::Manifest, &hash)?
                .ok_or_else(|| {
                    ServerError::NotFound(format!("manifest {manifest_label} not found"))
                })?;
            let manifest: WireContentManifest = serde_json::from_slice(&data).map_err(|error| {
                ServerError::Internal(format!("corrupt manifest {manifest_label}: {error}"))
            })?;
            let chunk_hashes =
                validate_content_manifest_structure(&hash, &manifest).map_err(|error| {
                    ServerError::Internal(format!("corrupt manifest {manifest_label}: {error}"))
                })?;
            if chunk_hashes
                .iter()
                .any(|chunk| !writer.contains(StorageObjectKind::ContentChunk, chunk))
            {
                return Err(ServerError::Internal(format!(
                    "manifest {manifest_label} references a missing chunk"
                )));
            }
            Ok(data)
        })
        .await
        .map_err(|error| ServerError::ServiceUnavailable(error.to_string()))??;
    state.perf.record_request_objects(1);
    Ok((
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        data,
    ))
}

async fn put_manifest(
    State(state): State<SharedState>,
    axum::Extension(device): axum::Extension<DeviceIdExt>,
    Path(hash_hex): Path<String>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    let hash =
        hex_to_hash(&hash_hex).map_err(|_| ServerError::BadRequest("invalid hash".into()))?;
    let admission =
        admit_object_request(&state, &device.0, StorageObjectKind::Manifest, body.len())?;
    let writer = state.storage_writer.clone();
    let perf = state.perf.clone();
    let encoded = writer
        .run_blocking(move |writer| {
            let manifest: WireContentManifest = serde_json::from_slice(&body)?;
            validate_content_manifest(&writer, perf.as_ref(), &hash, &manifest)?;
            // Store a canonical representation only after every referenced
            // chunk is read and the complete content address is verified.
            serde_json::to_vec(&manifest).map_err(ServerError::from)
        })
        .await
        .map_err(|error| ServerError::ServiceUnavailable(error.to_string()))??;
    let encoded_len = encoded.len();
    store_one_object(
        &state,
        admission,
        StorageObjectKind::Manifest,
        hash,
        encoded,
    )
    .await?;
    state.perf.record_request_objects(1);
    tracing::debug!(
        hash = %&hash_hex[..hash_hex.len().min(16)],
        bytes = encoded_len,
        "put_manifest: large-file manifest stored"
    );
    Ok(StatusCode::NO_CONTENT)
}

// --- Content Sub-File Chunks ---

async fn get_content_chunk(
    State(state): State<SharedState>,
    Path(hash_hex): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    let hash =
        hex_to_hash(&hash_hex).map_err(|_| ServerError::BadRequest("invalid hash".into()))?;
    let data = read_stored_object(&state, StorageObjectKind::ContentChunk, hash)
        .await?
        .ok_or_else(|| ServerError::NotFound(format!("content chunk {} not found", hash_hex)))?;
    state.perf.record_request_objects(1);
    Ok((StatusCode::OK, data))
}

async fn put_content_chunk(
    State(state): State<SharedState>,
    axum::Extension(device): axum::Extension<DeviceIdExt>,
    Path(hash_hex): Path<String>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    let expected =
        hex_to_hash(&hash_hex).map_err(|_| ServerError::BadRequest("invalid hash".into()))?;
    let body_len = body.len();
    let admission =
        admit_object_request(&state, &device.0, StorageObjectKind::ContentChunk, body_len)?;
    let hash_started = std::time::Instant::now();
    let actual = hash_bytes(&body);
    state
        .perf
        .record_hash_verify(body.len() as u64, hash_started.elapsed());
    if expected != actual {
        return Err(ServerError::BadRequest("hash mismatch".into()));
    }
    let stored = body.to_vec();
    drop(body);
    store_one_object(
        &state,
        admission,
        StorageObjectKind::ContentChunk,
        expected,
        stored,
    )
    .await?;
    state.perf.record_request_objects(1);
    tracing::debug!(
        hash = %&hash_hex[..hash_hex.len().min(16)],
        bytes = body_len,
        "put_content_chunk: sub-file chunk stored"
    );
    Ok(StatusCode::NO_CONTENT)
}

async fn post_manifests_check(
    State(state): State<SharedState>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    process_legacy_hash_check(&state, body, StorageObjectKind::Manifest).await
}

fn stored_manifest_is_usable(writer: &StorageWriter, file_hash: &FileHash) -> bool {
    let Ok(Some(data)) = writer.read(StorageObjectKind::Manifest, file_hash) else {
        return false;
    };
    let Ok(manifest) = serde_json::from_slice::<WireContentManifest>(&data) else {
        return false;
    };
    validate_content_manifest_structure(file_hash, &manifest).is_ok_and(|chunk_hashes| {
        chunk_hashes
            .iter()
            .all(|chunk| writer.contains(StorageObjectKind::ContentChunk, chunk))
    })
}

async fn post_content_chunks_check(
    State(state): State<SharedState>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    process_legacy_hash_check(&state, body, StorageObjectKind::ContentChunk).await
}

// --- Bounded binary bulk HTTP v1 -----------------------------------------

fn storage_object_kind(kind: ObjectKind) -> StorageObjectKind {
    match kind {
        ObjectKind::Content => StorageObjectKind::Content,
        ObjectKind::ContentChunk => StorageObjectKind::ContentChunk,
        ObjectKind::IndexChunk => StorageObjectKind::IndexChunk,
        ObjectKind::Manifest => StorageObjectKind::Manifest,
    }
}

fn upload_status(result: &StoreResult) -> UploadStatus {
    match result {
        Ok(StoreOutcome::Stored) => UploadStatus::Stored,
        Ok(StoreOutcome::AlreadyPresent) => UploadStatus::AlreadyPresent,
        Err(StoreError::InvalidObject(_)) => UploadStatus::BadHash,
        Err(StoreError::Busy | StoreError::Closed | StoreError::Io(_)) => {
            UploadStatus::RetryableStorageError
        }
    }
}

fn bulk_object_is_usable(writer: &StorageWriter, kind: ObjectKind, hash: &FileHash) -> bool {
    match kind {
        ObjectKind::Manifest => stored_manifest_is_usable(writer, hash),
        _ => writer.contains(storage_object_kind(kind), hash),
    }
}

pub(crate) async fn process_bulk_check(
    state: &SharedState,
    body: axum::body::Bytes,
    max_request_bytes: usize,
) -> Result<Vec<u8>, ServerError> {
    if body.len() > max_request_bytes {
        return Err(ServerError::PayloadTooLarge(
            "bulk check exceeds advertised byte limit".into(),
        ));
    }
    let writer = state.storage_writer.clone();
    let (response, object_count) = writer
        .run_blocking(move |writer| {
            let request = bulk::decode_check_request(&body, BULK_OBJECTS)
                .map_err(|error| ServerError::BadRequest(error.to_string()))?;
            let needed: Vec<bool> = request
                .hashes
                .iter()
                .map(|hash| !bulk_object_is_usable(&writer, request.kind, hash))
                .collect();
            let response = bulk::encode_check_response(&needed)
                .map_err(|error| ServerError::Internal(error.to_string()))?;
            Ok::<_, ServerError>((response, request.hashes.len()))
        })
        .await
        .map_err(|error| ServerError::ServiceUnavailable(error.to_string()))??;
    state.perf.record_request_objects(object_count as u64);
    Ok(response)
}

async fn post_bulk_check(
    State(state): State<SharedState>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    let response = process_bulk_check(&state, body, BULK_REQUEST_BYTES).await?;
    Ok((
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
        response,
    ))
}

struct PreparedBulkPut {
    object_count: usize,
    statuses: Vec<Option<UploadStatus>>,
    writer_objects: Vec<DurableObject>,
    record_for_writer_object: Vec<usize>,
    manifest_dependencies: Vec<(usize, usize, Vec<usize>)>,
}

fn prepare_bulk_put(
    writer: &StorageWriter,
    perf: &ServerPerfCounters,
    body: &[u8],
    max_request_bytes: usize,
) -> Result<PreparedBulkPut, ServerError> {
    let pack =
        bulk::decode_upload_pack(body, BULK_OBJECTS, max_request_bytes).map_err(|error| {
            if body.len() > max_request_bytes {
                ServerError::PayloadTooLarge(error.to_string())
            } else {
                ServerError::BadRequest(error.to_string())
            }
        })?;
    let object_count = pack.records.len();

    let mut statuses = vec![None; object_count];
    let mut writer_objects = Vec::with_capacity(object_count);
    let mut record_for_writer_object = Vec::with_capacity(object_count);
    // Earlier valid chunk records can satisfy a later manifest before the
    // group is materialized. Values also carry the writer-result position so
    // a publication error propagates a retryable ACK to the dependent
    // manifest even though both records are already durable in the journal.
    let mut pending_chunks: std::collections::HashMap<FileHash, (&[u8], usize)> =
        std::collections::HashMap::new();
    let mut manifest_dependencies: Vec<(usize, usize, Vec<usize>)> = Vec::new();

    for (record_index, record) in pack.records.into_iter().enumerate() {
        let plain_len = record.plain_len as usize;
        if record.flags != 0 || plain_len != record.bytes.len() || plain_len > BULK_OBJECT_BYTES {
            statuses[record_index] = Some(UploadStatus::RejectedLimit);
            continue;
        }

        let (stored_bytes, referenced_chunks) = if record.kind == ObjectKind::Manifest {
            let manifest = match serde_json::from_slice::<WireContentManifest>(record.bytes) {
                Ok(manifest) => manifest,
                Err(_) => {
                    statuses[record_index] = Some(UploadStatus::BadHash);
                    continue;
                }
            };
            let referenced = match validate_content_manifest_structure(&record.hash, &manifest) {
                Ok(chunks) => chunks,
                Err(_) => {
                    statuses[record_index] = Some(UploadStatus::BadHash);
                    continue;
                }
            };
            if validate_content_manifest_with_loader(&record.hash, &manifest, perf, |chunk_hash| {
                if let Some((bytes, _)) = pending_chunks.get(chunk_hash) {
                    Some(std::borrow::Cow::Borrowed(*bytes))
                } else {
                    writer
                        .read(StorageObjectKind::ContentChunk, chunk_hash)
                        .ok()
                        .flatten()
                        .map(std::borrow::Cow::Owned)
                }
            })
            .is_err()
            {
                statuses[record_index] = Some(UploadStatus::BadHash);
                continue;
            }
            let encoded = match serde_json::to_vec(&manifest) {
                Ok(encoded) => encoded,
                Err(_) => {
                    statuses[record_index] = Some(UploadStatus::BadHash);
                    continue;
                }
            };
            (encoded, referenced)
        } else {
            let hash_started = std::time::Instant::now();
            let actual = hash_bytes(record.bytes);
            perf.record_hash_verify(record.bytes.len() as u64, hash_started.elapsed());
            if actual != record.hash {
                statuses[record_index] = Some(UploadStatus::BadHash);
                continue;
            }
            (record.bytes.to_vec(), Vec::new())
        };

        if bulk_object_is_usable(writer, record.kind, &record.hash) {
            statuses[record_index] = Some(UploadStatus::AlreadyPresent);
            continue;
        }

        let writer_index = writer_objects.len();
        if record.kind == ObjectKind::ContentChunk {
            pending_chunks.insert(record.hash, (record.bytes, writer_index));
        }
        if record.kind == ObjectKind::Manifest {
            let dependencies = referenced_chunks
                .iter()
                .filter_map(|hash| pending_chunks.get(hash).map(|(_, index)| *index))
                .collect();
            manifest_dependencies.push((writer_index, record_index, dependencies));
        }
        record_for_writer_object.push(record_index);
        writer_objects.push(DurableObject {
            kind: storage_object_kind(record.kind),
            hash: record.hash,
            bytes: stored_bytes,
        });
    }

    Ok(PreparedBulkPut {
        object_count,
        statuses,
        writer_objects,
        record_for_writer_object,
        manifest_dependencies,
    })
}

pub(crate) async fn process_bulk_put(
    state: &SharedState,
    owner: &str,
    body: axum::body::Bytes,
    max_request_bytes: usize,
) -> Result<Vec<u8>, ServerError> {
    if body.len() > max_request_bytes {
        return Err(ServerError::PayloadTooLarge(
            "bulk upload pack exceeds byte limit".into(),
        ));
    }
    let admission = admit_object_request(state, owner, StorageObjectKind::Content, body.len())?;
    let writer = state.storage_writer.clone();
    let perf = state.perf.clone();
    let prepared = writer
        .run_blocking(move |writer| {
            prepare_bulk_put(&writer, perf.as_ref(), &body, max_request_bytes)
        })
        .await
        .map_err(|error| ServerError::ServiceUnavailable(error.to_string()))??;
    state
        .perf
        .record_request_objects(prepared.object_count as u64);
    let PreparedBulkPut {
        mut statuses,
        writer_objects,
        record_for_writer_object,
        manifest_dependencies,
        ..
    } = prepared;

    let writer_results: Vec<StoreResult> = if writer_objects.is_empty() {
        drop(admission);
        Vec::new()
    } else {
        match state
            .storage_writer
            .store_admitted(admission, writer_objects)
            .await
        {
            Ok(results) => results,
            Err(error) => vec![Err(error); record_for_writer_object.len()],
        }
    };
    if writer_results.len() != record_for_writer_object.len() {
        return Err(ServerError::Internal(
            "storage writer returned the wrong result count".into(),
        ));
    }
    for (writer_index, result) in writer_results.iter().enumerate() {
        statuses[record_for_writer_object[writer_index]] = Some(upload_status(result));
    }
    for (manifest_writer_index, manifest_record_index, dependencies) in manifest_dependencies {
        if writer_results[manifest_writer_index].is_ok()
            && dependencies
                .iter()
                .any(|dependency| writer_results[*dependency].is_err())
        {
            statuses[manifest_record_index] = Some(UploadStatus::RetryableStorageError);
        }
    }
    let statuses: Vec<UploadStatus> = statuses
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| ServerError::Internal("bulk writer left an ACK unset".into()))?;

    bulk::encode_upload_ack(&statuses).map_err(|error| ServerError::Internal(error.to_string()))
}

async fn post_bulk_put(
    State(state): State<SharedState>,
    axum::Extension(device): axum::Extension<DeviceIdExt>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    let response = process_bulk_put(&state, &device.0, body, BULK_REQUEST_BYTES).await?;
    Ok((
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
        response,
    ))
}

/// Load and validate one stored object for a bulk download. Missing objects
/// are represented by `Ok(None)`; corrupt objects fail closed exactly like
/// their legacy single-object GET endpoint.
fn read_bulk_object(
    writer: &StorageWriter,
    kind: ObjectKind,
    hash: &FileHash,
) -> Result<Option<Vec<u8>>, ServerError> {
    let Some(bytes) = read_stored_object_blocking(writer, storage_object_kind(kind), hash)? else {
        return Ok(None);
    };
    if kind == ObjectKind::Manifest {
        let manifest: WireContentManifest = serde_json::from_slice(&bytes)
            .map_err(|error| ServerError::Internal(format!("corrupt manifest: {error}")))?;
        let chunks = validate_content_manifest_structure(hash, &manifest)
            .map_err(|error| ServerError::Internal(format!("corrupt manifest: {error}")))?;
        if chunks
            .iter()
            .any(|chunk| !writer.contains(StorageObjectKind::ContentChunk, chunk))
        {
            return Err(ServerError::Internal(
                "manifest references a missing content chunk".into(),
            ));
        }
        return Ok(Some(bytes));
    }

    Ok(Some(bytes))
}

pub(crate) async fn process_bulk_get(
    state: &SharedState,
    body: axum::body::Bytes,
    max_request_bytes: usize,
    max_response_bytes: usize,
) -> Result<Vec<u8>, ServerError> {
    if body.len() > max_request_bytes {
        return Err(ServerError::PayloadTooLarge(
            "bulk get request exceeds advertised byte limit".into(),
        ));
    }
    let writer = state.storage_writer.clone();
    let (response, inspected) = writer
        .run_blocking(move |writer| {
            let request = bulk::decode_get_request(&body, BULK_OBJECTS)
                .map_err(|error| ServerError::BadRequest(error.to_string()))?;
            let response_budget = request.max_response_bytes as usize;
            if response_budget == 0 || response_budget > max_response_bytes {
                return Err(ServerError::PayloadTooLarge(
                    "bulk get response budget exceeds advertised limit".into(),
                ));
            }
            let bitmap_len = bulk::bitmap_bytes(request.hashes.len())
                .map_err(|error| ServerError::BadRequest(error.to_string()))?;
            let fixed_bytes = DOWNLOAD_HEADER_BYTES
                .checked_add(bitmap_len)
                .and_then(|value| value.checked_add(PACK_HEADER_BYTES))
                .ok_or_else(|| {
                    ServerError::BadRequest("bulk get response length overflow".into())
                })?;
            if fixed_bytes > response_budget {
                return Err(ServerError::PayloadTooLarge(
                    "bulk get response budget is below protocol overhead".into(),
                ));
            }

            let start = request.cursor as usize;
            let mut next_cursor = start;
            let mut encoded_bytes = fixed_bytes;
            let mut owned_records: Vec<(FileHash, Vec<u8>)> = Vec::new();
            for hash in request.hashes.iter().skip(start) {
                let Some(bytes) = read_bulk_object(&writer, request.kind, hash)? else {
                    // Missing is deliberately distinct from "not inspected yet": at
                    // completion the client detects any requested hash absent from
                    // the returned record set and raises the same failure as GET 404.
                    next_cursor += 1;
                    continue;
                };
                if bytes.len() > BULK_OBJECT_BYTES {
                    return Err(ServerError::PayloadTooLarge(
                        "object exceeds bulk-v1 per-object limit; use single GET".into(),
                    ));
                }
                let record_bytes = RECORD_HEADER_BYTES
                    .checked_add(bytes.len())
                    .ok_or_else(|| ServerError::BadRequest("bulk record length overflow".into()))?;
                if encoded_bytes
                    .checked_add(record_bytes)
                    .is_none_or(|total| total > response_budget)
                {
                    if next_cursor == start {
                        return Err(ServerError::PayloadTooLarge(
                            "bulk get response budget cannot fit the next object".into(),
                        ));
                    }
                    break;
                }
                encoded_bytes += record_bytes;
                owned_records.push((*hash, bytes));
                next_cursor += 1;
            }

            let mut remaining = vec![0u8; bitmap_len];
            for index in next_cursor..request.hashes.len() {
                bulk::bitmap_set(&mut remaining, index);
            }
            let records: Vec<UploadRecord<'_>> = owned_records
                .iter()
                .map(|(hash, bytes)| UploadRecord {
                    kind: request.kind,
                    flags: 0,
                    hash: *hash,
                    plain_len: bytes.len() as u32,
                    bytes,
                })
                .collect();
            let response = bulk::encode_download_response(
                request.hashes.len(),
                next_cursor,
                &remaining,
                &records,
            )
            .map_err(|error| ServerError::Internal(error.to_string()))?;
            debug_assert!(response.len() <= response_budget);
            Ok::<_, ServerError>((response, next_cursor - start))
        })
        .await
        .map_err(|error| ServerError::ServiceUnavailable(error.to_string()))??;
    state.perf.record_request_objects(inspected as u64);
    Ok(response)
}

async fn post_bulk_get(
    State(state): State<SharedState>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ServerError> {
    let response = process_bulk_get(&state, body, BULK_REQUEST_BYTES, BULK_REQUEST_BYTES).await?;
    Ok((
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
        response,
    ))
}

// ---------------------------------------------------------------------------
// Integration tests — exercise the FULL stack: sync_router + middleware +
// dispatchers + hyper response serialization. Catches the class of bugs
// where handler return values (like 204 No Content) get mangled before
// reaching the client.
// ---------------------------------------------------------------------------

#[cfg(test)]
mod integration_tests {
    include!("api_root_outcome_tests.rs");

    #[tokio::test]
    async fn ws_ticket_requires_canonical_hybrid_keys_and_an_explicit_lane() {
        use base64::prelude::*;
        let env = setup();
        let path = "/api/v1/ws-ticket";
        let pair = libcrux_ml_kem::mlkem768::generate_key_pair([13; 64]);
        let x = BASE64_STANDARD.encode([9; 32]);
        let pk = BASE64_STANDARD.encode(pair.pk());
        let request = serde_json::json!({"client_eph_pub":x, "mlkem_pub":pk, "purpose":"realtime"});

        assert_eq!(send_semantic(&env, "POST", path, b"").await.0, 400);
        assert_eq!(
            send_semantic(&env, "POST", path, &[b' '; 2049]).await.0,
            413
        );
        for invalid in [
            serde_json::json!([x, pk, "data"]),
            serde_json::json!({"client_eph_pub":x}),
            serde_json::json!({"client_eph_pub":x, "mlkem_pub":pk}),
            serde_json::json!({"client_eph_pub":x, "mlkem_pub":pk, "purpose":{"data":null}}),
            serde_json::json!({"client_eph_pub":x, "mlkem_pub":pk, "purpose":"legacy"}),
            serde_json::json!({"client_eph_pub":x, "mlkem_pub":pk, "purpose":"data","v":2}),
            serde_json::json!({"client_eph_pub":x.trim_end_matches('='), "mlkem_pub":pk, "purpose":"data"}),
            // Same decoded length with a non-zero base64 padding bit.
            serde_json::json!({"client_eph_pub":x.replace("k=", "l="), "mlkem_pub":pk, "purpose":"data"}),
            serde_json::json!({"client_eph_pub":x, "mlkem_pub":pk.trim_end_matches('='), "purpose":"data"}),
            serde_json::json!({"client_eph_pub":BASE64_STANDARD.encode([0;32]), "mlkem_pub":pk, "purpose":"data"}),
            serde_json::json!({"client_eph_pub":x, "mlkem_pub":BASE64_STANDARD.encode([0xff;1184]), "purpose":"data"}),
        ] {
            let (status, _) =
                send_semantic(&env, "POST", path, &serde_json::to_vec(&invalid).unwrap()).await;
            assert_eq!(status, 400);
        }
        let (status, response) =
            send_semantic(&env, "POST", path, &serde_json::to_vec(&request).unwrap()).await;
        assert_eq!(status, 200);
        let json: serde_json::Value = serde_json::from_slice(&response).unwrap();
        assert_eq!(json.as_object().unwrap().len(), 4);
        assert_eq!(json["ticket"].as_str().unwrap().len(), 64);
        assert!(json["expires_at"].is_u64());
        for (name, expected) in [("server_eph_pub", 32), ("mlkem_ct", 1088)] {
            assert_eq!(
                BASE64_STANDARD
                    .decode(json[name].as_str().unwrap())
                    .unwrap()
                    .len(),
                expected
            );
        }
    }

    #[test]
    fn native_invalid_input_is_not_misclassified_as_retention_refusal() {
        let error = std::io::Error::new(std::io::ErrorKind::InvalidInput, "native sync failed");
        assert!(matches!(root_publication_error(error), ServerError::Io(_)));
    }
    use super::*;
    use crate::box_key;
    use crate::config::ServerConfig;
    use crate::devices;
    use crate::secure::{
        decrypt_response_for_tests, encrypt_request_for_tests, DecryptedRequest,
        RESPONSE_HEADER_LEN, TAG_LEN, WIRE_VERSION,
    };
    use crate::state::AppState;
    use crate::storage::StorageLayout;
    use axum::http::Request as HttpRequest;
    use http_body_util::BodyExt;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    use sync_core::hash::{hash_bytes, hash_to_hex};
    use tempfile::TempDir;
    use tower::util::ServiceExt;
    use x25519_dalek::{PublicKey, StaticSecret};

    const TEST_BEARER_LEN: usize = 64;

    struct Env {
        _tmp: TempDir,
        state: SharedState,
        server_pub: PublicKey,
        client_priv: StaticSecret,
        bearer: String,
        sequence: AtomicU64,
    }

    #[test]
    fn merge_rebuild_limit_allows_the_boundary_and_already_large_heads() {
        let n = sync_core::MAX_REPLACEMENT_REBUILD_ENTRIES as u64;
        assert!(check_merge_rebuild_limit(n, n, n).is_ok());
        assert!(check_merge_rebuild_limit(n, n, n + 1).is_err());
        assert!(check_merge_rebuild_limit(n + 1, n, n + 2).is_ok());
        assert!(check_merge_rebuild_limit(n, n + 1, n + 2).is_ok());
    }

    #[tokio::test]
    async fn merge_rebuild_limit_is_sealed_conflict_on_both_routes() {
        use sync_core::chunk::FileEntry;
        use sync_core::versioned_root::build_root;
        let env = setup();
        let vault = "rebuild-limit-wire";
        let bytes = b"shared synthetic content";
        let hash = hash_bytes(bytes);
        assert_eq!(
            send_semantic(
                &env,
                "PUT",
                &format!("/api/v1/content/{}", hash_to_hex(&hash)),
                bytes
            )
            .await
            .0,
            204
        );
        let rows = |range: std::ops::Range<usize>| {
            range
                .map(|i| FileEntry::new(format!("{i:08}.md"), hash, 1, bytes.len() as u64))
                .collect()
        };
        let base = build_root(&env.state.storage_writer, vec![], 1, vault, "test")
            .await
            .unwrap();
        let limit = sync_core::MAX_REPLACEMENT_REBUILD_ENTRIES;
        let current = build_root(
            &env.state.storage_writer,
            rows(0..limit / 2),
            1,
            vault,
            "test",
        )
        .await
        .unwrap();
        let incoming = build_root(
            &env.state.storage_writer,
            rows(limit / 2..limit + 1),
            1,
            vault,
            "test",
        )
        .await
        .unwrap();
        for root in [&base, &current] {
            env.state
                .vaults
                .store_root(vault, &root.hash(), &root.serialize().unwrap())
                .unwrap();
        }
        env.state
            .vaults
            .set_current_root(vault, &current.hash())
            .unwrap();
        let device = env.state.devices.list().pop().unwrap().device_id;
        let approval = approve_fixture_change(&env.state, vault, &device);
        let before = std::fs::read(env.state.layout.vault_current_path(vault)).unwrap();
        let history = std::fs::read_dir(env.state.layout.vault_roots_dir(vault))
            .unwrap()
            .count();
        let mut notifications = env.state.subscribe_roots(vault);
        let mut body = hash_to_hex(&base.hash()).into_bytes();
        body.extend_from_slice(&incoming.serialize().unwrap());
        let (status, response) =
            send_semantic(&env, "PUT", &format!("/api/v1/root/{vault}"), &body).await;
        assert_eq!(status, 409);
        assert_eq!(response, b"merge_exceeds_rebuild_limit");
        let request = outcome_commit_body(&env, &incoming, 1, &hash_to_hex(&base.hash()));
        let (status, response) = outcome_post(&env, "root-commit", vault, &request).await;
        assert_eq!(status, 409);
        assert_eq!(response, b"merge_exceeds_rebuild_limit");
        assert_eq!(
            std::fs::read(env.state.layout.vault_current_path(vault)).unwrap(),
            before
        );
        assert_eq!(
            std::fs::read_dir(env.state.layout.vault_roots_dir(vault))
                .unwrap()
                .count(),
            history
        );
        assert!(env.state.vaults.get_root(vault, &incoming.hash()).is_none());
        assert!(env
            .state
            .vaults
            .get_root_receipt(vault, &device)
            .unwrap()
            .is_none());
        assert!(matches!(
            notifications.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
        let pending = env.state.guard_reviews.pending(&device).unwrap();
        assert!(pending.approved);
        assert_eq!(pending.id, approval);
        let cancel = outcome_cancel_body(&env, vault, &request);
        assert_eq!(
            outcome_success(&env, "root-cancel", vault, &cancel).await["status"],
            "cancelled"
        );
        assert_eq!(
            env.state.vaults.try_get_current_root(vault).unwrap(),
            Some(current.hash())
        );
    }

    fn setup() -> Env {
        setup_with_transport_capacity(crate::transport_memory::PROCESS_MEMORY_BYTES)
    }

    fn setup_with_transport_capacity(transport_capacity: usize) -> Env {
        let tmp = TempDir::new().unwrap();
        let layout = StorageLayout::new(tmp.path());
        layout.init_directories().unwrap();
        let (_server_priv, server_pub) = box_key::init_box_keypair(&layout).unwrap();

        // Enroll a fake device so the middleware's bearer check passes.
        let bearer: String = (0..TEST_BEARER_LEN)
            .map(|i| std::char::from_digit((i % 16) as u32, 16).unwrap())
            .collect();
        let device_id: String = "c0ffee".repeat(5) + "deadbeef";
        devices::register_device(&layout, &device_id, "test-device", &bearer).unwrap();

        let config = ServerConfig::new(tmp.path().to_path_buf());
        let mut app_state = AppState::new(config);
        app_state.transport_memory =
            crate::transport_memory::TransportMemoryBudget::with_capacity(transport_capacity);
        let state = Arc::new(app_state);

        use rand::TryRngCore;
        let mut seed = [0u8; 32];
        rand::rngs::OsRng.try_fill_bytes(&mut seed).unwrap();
        let client_priv = StaticSecret::from(seed);

        Env {
            _tmp: tmp,
            state,
            server_pub,
            client_priv,
            bearer,
            sequence: AtomicU64::new(1),
        }
    }

    fn seal(
        env: &Env,
        semantic_method: &str,
        path: &str,
        inner_body: &[u8],
    ) -> (Vec<u8>, DecryptedRequest) {
        seal_as(env, &env.client_priv, semantic_method, path, inner_body)
    }

    fn seal_as(
        env: &Env,
        client_private: &StaticSecret,
        semantic_method: &str,
        path: &str,
        inner_body: &[u8],
    ) -> (Vec<u8>, DecryptedRequest) {
        let wire_body = {
            let eph = env.state.eph.read().unwrap();
            encrypt_request_for_tests(
                client_private,
                &env.server_pub,
                Some(&eph.current),
                &env.bearer,
                env.sequence.fetch_add(1, Ordering::Relaxed),
                semantic_method,
                path,
                inner_body,
            )
        };
        let server_private = StaticSecret::from(env.state.server_priv_bytes);
        let opened = {
            let eph = env.state.eph.read().unwrap();
            secure::decrypt_request(&wire_body, &server_private, &eph, semantic_method, path)
                .unwrap()
        };
        (wire_body, opened)
    }

    async fn dispatch_wire(
        env: &Env,
        semantic_method: &str,
        path: &str,
        wire_body: Vec<u8>,
    ) -> (StatusCode, Vec<u8>) {
        let wire_len = wire_body.len();
        let req = HttpRequest::builder()
            .method("POST")
            .uri(path)
            .header("X-Obsetync-Method", semantic_method)
            .header("Content-Type", "application/octet-stream")
            .header(axum::http::header::CONTENT_LENGTH, wire_len)
            .body(Body::from(wire_body))
            .unwrap();

        let router = sync_router(env.state.clone());
        let resp = router.oneshot(req).await.unwrap();
        let status = resp.status();
        let body = resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec();
        (status, body)
    }

    async fn send(
        env: &Env,
        semantic_method: &str,
        path: &str,
        inner_body: &[u8],
    ) -> (StatusCode, Vec<u8>) {
        let (wire_body, _) = seal(env, semantic_method, path, inner_body);
        dispatch_wire(env, semantic_method, path, wire_body).await
    }

    async fn send_semantic(
        env: &Env,
        semantic_method: &str,
        path: &str,
        inner_body: &[u8],
    ) -> (u16, Vec<u8>) {
        let (wire_body, opened_request) = seal(env, semantic_method, path, inner_body);
        let (wire_status, wire_response) =
            dispatch_wire(env, semantic_method, path, wire_body).await;
        assert_eq!(wire_status, StatusCode::OK);
        decrypt_response_for_tests(
            &wire_response,
            &opened_request.key_material,
            opened_request.mode,
            semantic_method,
            path,
            &opened_request.nonce_req,
        )
    }

    async fn send_semantic_as(
        env: &Env,
        client_private: &StaticSecret,
        semantic_method: &str,
        path: &str,
        inner_body: &[u8],
    ) -> (u16, Vec<u8>) {
        let (wire_body, opened_request) =
            seal_as(env, client_private, semantic_method, path, inner_body);
        let (wire_status, wire_response) =
            dispatch_wire(env, semantic_method, path, wire_body).await;
        assert_eq!(wire_status, StatusCode::OK);
        decrypt_response_for_tests(
            &wire_response,
            &opened_request.key_material,
            opened_request.mode,
            semantic_method,
            path,
            &opened_request.nonce_req,
        )
    }

    async fn admission_probe(
        State(state): State<SharedState>,
        body: axum::body::Bytes,
    ) -> StatusCode {
        assert_eq!(body.as_ref(), b"probe");
        let snapshot = state.perf.snapshot();
        assert_eq!(snapshot.http_receive.inflight, 1);
        assert!(snapshot.http_receive.inflight_bytes > 0);
        assert!(
            state.transport_memory.available_bytes() < state.transport_memory.capacity_bytes(),
            "HTTP handler ran after receive admission was released"
        );
        StatusCode::NO_CONTENT
    }

    #[test]
    fn http_receive_workset_covers_three_simultaneous_envelope_buffers() {
        assert_eq!(http_receive_reservation_bytes(1024), Some(3072));
        assert_eq!(
            http_receive_reservation_bytes(1),
            Some(secure::MIN_REQUEST_LEN * HTTP_RECEIVE_BUFFER_COPIES)
        );
        assert_eq!(
            http_response_reservation_bytes(1024),
            Some(1024 * 2 + secure::RESPONSE_HEADER_LEN + secure::TAG_LEN + 2)
        );
        assert_eq!(
            http_transport_reservation_bytes(1024, 4096),
            http_response_reservation_bytes(4096)
        );
    }

    #[test]
    fn route_response_caps_preserve_root_and_ws_headroom() {
        assert_eq!(
            http_response_plaintext_bound(&Method::GET, "/api/v1/root/vault"),
            crate::root_head::MAX_ROOT_HEAD_BYTES
        );
        assert_eq!(
            http_response_plaintext_bound(
                &Method::GET,
                "/api/v1/root/vault/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            ),
            crate::root_head::MAX_ROOT_HEAD_BYTES
        );
        assert_eq!(
            http_response_plaintext_bound(&Method::GET, "/api/v1/history/vault"),
            HTTP_HISTORY_RESPONSE_BYTES
        );
        assert_eq!(
            http_response_plaintext_bound(&Method::POST, "/api/v1/server-eph"),
            HTTP_CONTROL_RESPONSE_BYTES
        );
        for path in [
            "/api/v1/chunk/hash",
            "/api/v1/content/hash",
            "/api/v1/content/manifest/hash",
            "/api/v1/content/chunk/hash",
        ] {
            assert_eq!(
                http_response_plaintext_bound(&Method::GET, path),
                MAX_BODY_BYTES
            );
        }
        for path in [
            "/api/v1/chunks/check",
            "/api/v1/content/check",
            "/api/v1/content/manifests/check",
            "/api/v1/content/chunks/check",
        ] {
            assert_eq!(
                http_response_plaintext_bound(&Method::POST, path),
                LEGACY_HASH_CHECK_RESPONSE_BYTES
            );
        }

        let budget = crate::transport_memory::TransportMemoryBudget::process_default();
        let root_get = http_transport_reservation_bytes(
            secure::MIN_REQUEST_LEN,
            crate::root_head::MAX_ROOT_HEAD_BYTES,
        )
        .unwrap();
        let ws_receive =
            crate::ws_data::receive_reservation_bytes(crate::ws_data::MAX_PAYLOAD_BYTES).unwrap();
        let _first_root = budget.try_reserve(root_get).unwrap();
        let _second_root = budget.try_reserve(root_get).unwrap();
        let _ws = budget.try_reserve(ws_receive).unwrap();
        assert!(budget.available_bytes() > 0);
    }

    #[test]
    fn vault_named_compact_gets_the_log_read_budget() {
        assert_eq!(
            http_response_plaintext_bound(&Method::POST, "/api/v1/crdt/compact"),
            MAX_BODY_BYTES
        );
        assert_eq!(
            http_response_plaintext_bound(&Method::POST, "/api/v1/crdt/compact/compact"),
            HTTP_CONTROL_RESPONSE_BYTES
        );
    }

    #[test]
    fn history_response_bound_covers_fifty_one_maximum_entries() {
        let entry = serde_json::json!({
            "root": "a".repeat(64),
            "parent": "b".repeat(64),
            "created_ms": u64::MAX,
            "device_id": "d".repeat(128),
            "total_files": u64::MAX,
            "tree_version": u32::MAX,
            "current": false,
        });
        let body = serde_json::json!({ "roots": vec![entry; HISTORY_LIMIT + 1] }).to_string();
        assert!(body.len() <= HTTP_HISTORY_RESPONSE_BYTES);
    }

    #[test]
    fn legacy_hash_check_parser_bounds_bytes_items_and_string_shape() {
        let hashes = (0..LEGACY_HASH_CHECK_ITEMS)
            .map(|index| hash_to_hex(&hash_bytes(&index.to_le_bytes())))
            .collect::<Vec<_>>();
        let body = serde_json::to_vec(&hashes).unwrap();
        assert!(body.len() > HTTP_CONTROL_RESPONSE_BYTES);
        assert!(body.len() <= LEGACY_HASH_CHECK_REQUEST_BYTES);
        assert_eq!(parse_legacy_hash_check(&body).unwrap().len(), hashes.len());

        let mut too_many = hashes.clone();
        too_many.push(hash_to_hex(&hash_bytes(b"one-too-many")));
        assert!(matches!(
            parse_legacy_hash_check(&serde_json::to_vec(&too_many).unwrap()),
            Err(ServerError::BadRequest(_))
        ));
        assert!(matches!(
            parse_legacy_hash_check(br#"["a"]"#),
            Err(ServerError::BadRequest(_))
        ));
        assert!(matches!(
            parse_legacy_hash_check(format!(r#"["{}"]"#, "A".repeat(64)).as_bytes()),
            Err(ServerError::BadRequest(_))
        ));
        assert!(matches!(
            parse_legacy_hash_check(&vec![b' '; LEGACY_HASH_CHECK_REQUEST_BYTES + 1]),
            Err(ServerError::PayloadTooLarge(_))
        ));
    }

    #[tokio::test]
    async fn all_legacy_hash_checks_return_one_thousand_missing_hashes() {
        let env = setup();
        let hashes = (0..LEGACY_HASH_CHECK_ITEMS)
            .map(|index| hash_to_hex(&hash_bytes(&index.to_le_bytes())))
            .collect::<Vec<_>>();
        let request = serde_json::to_vec(&hashes).unwrap();
        let expected = serde_json::to_value(&hashes).unwrap();
        for path in [
            "/api/v1/chunks/check",
            "/api/v1/content/check",
            "/api/v1/content/manifests/check",
            "/api/v1/content/chunks/check",
        ] {
            let (status, body) = send_semantic(&env, "POST", path, &request).await;
            assert_eq!(status, StatusCode::OK.as_u16(), "{path}");
            assert!(body.len() > HTTP_CONTROL_RESPONSE_BYTES, "{path}");
            assert!(body.len() <= LEGACY_HASH_CHECK_RESPONSE_BYTES, "{path}");
            let response: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(response["needed"], expected, "{path}");
        }
    }

    #[test]
    fn http_receive_busy_response_is_retryable_and_not_cached() {
        let response = receive_busy_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response.headers().get(axum::http::header::RETRY_AFTER),
            Some(&axum::http::HeaderValue::from_static("1"))
        );
        assert_eq!(
            response.headers().get(axum::http::header::CACHE_CONTROL),
            Some(&axum::http::HeaderValue::from_static("no-store"))
        );
        assert_eq!(
            response.headers().get("x-obsetync-backpressure"),
            Some(&axum::http::HeaderValue::from_static("receive-memory"))
        );
    }

    #[tokio::test]
    async fn http_receive_owner_lives_through_inner_handler_and_then_releases() {
        let env = setup();
        let path = "/api/v1/admission-probe";
        let (wire_body, opened_request) = seal(&env, "POST", path, b"probe");
        let wire_len = wire_body.len();
        let expected_reservation = http_transport_reservation_bytes(
            wire_len,
            http_response_plaintext_bound(&Method::POST, path),
        )
        .unwrap();
        let request = HttpRequest::builder()
            .method("POST")
            .uri(path)
            .header("X-Obsetync-Method", "POST")
            .header("Content-Type", "application/octet-stream")
            .header(axum::http::header::CONTENT_LENGTH, wire_len)
            .body(Body::from(wire_body))
            .unwrap();
        let router = Router::new()
            .route(path, post(admission_probe))
            .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
            .layer(axum::middleware::from_fn_with_state(
                env.state.clone(),
                secure_envelope,
            ))
            .with_state(env.state.clone());

        let response = router.oneshot(request).await.unwrap();
        let handed_off = env.state.perf.snapshot().http_receive;
        assert_eq!(handed_off.completed, 0);
        assert_eq!(handed_off.inflight, 1);
        assert_eq!(handed_off.inflight_bytes, expected_reservation as u64);
        let wire_response = response.into_body().collect().await.unwrap().to_bytes();
        let (semantic_status, _) = decrypt_response_for_tests(
            &wire_response,
            &opened_request.key_material,
            opened_request.mode,
            "POST",
            path,
            &opened_request.nonce_req,
        );
        assert_eq!(semantic_status, StatusCode::NO_CONTENT.as_u16());
        assert_eq!(
            env.state.transport_memory.available_bytes(),
            env.state.transport_memory.capacity_bytes()
        );
        let receive = env.state.perf.snapshot().http_receive;
        assert_eq!(receive.admitted, 1);
        assert_eq!(receive.completed, 1);
        assert_eq!(receive.inflight, 0);
        assert_eq!(receive.inflight_bytes, 0);
        assert_eq!(receive.peak_bytes, expected_reservation as u64);
    }

    #[tokio::test]
    async fn tiny_bulk_get_reserves_max_response_before_receive_and_recovers() {
        let env = setup();
        let capacity = env.state.transport_memory.capacity_bytes();
        let path = "/api/v1/bulk/get";
        let request_body = bulk::encode_get_request(
            ObjectKind::Content,
            &[hash_bytes(b"missing")],
            0,
            BULK_REQUEST_BYTES as u32,
        )
        .unwrap();
        let (wire_body, _) = seal(&env, "POST", path, &request_body);
        let request_only = http_receive_reservation_bytes(wire_body.len()).unwrap();
        let reservation = http_transport_reservation_bytes(
            wire_body.len(),
            http_response_plaintext_bound(&Method::POST, path),
        )
        .unwrap();
        assert!(reservation > request_only);
        let blocker = env
            .state
            .transport_memory
            .try_reserve(capacity - reservation + 1)
            .unwrap();
        assert!(env.state.transport_memory.available_bytes() >= request_only);

        let (wire_status, wire_response) = dispatch_wire(&env, "POST", path, wire_body).await;
        assert_eq!(wire_status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(wire_response.is_empty());
        let rejected = env.state.perf.snapshot().http_receive;
        assert_eq!(rejected.admitted, 0);
        assert_eq!(rejected.busy, 1);
        assert_eq!(rejected.inflight, 0);

        drop(blocker);
        assert_eq!(env.state.transport_memory.available_bytes(), capacity);
        let (semantic_status, _) = send_semantic(&env, "POST", path, &request_body).await;
        assert_eq!(semantic_status, StatusCode::OK.as_u16());
        let recovered = env.state.perf.snapshot().http_receive;
        assert_eq!(recovered.admitted, 1);
        assert_eq!(recovered.completed, 1);
        assert_eq!(recovered.inflight_bytes, 0);
        assert_eq!(env.state.transport_memory.available_bytes(), capacity);
    }

    #[tokio::test]
    async fn declared_oversize_is_rejected_without_consuming_admission() {
        let env = setup();
        let request = HttpRequest::builder()
            .method("POST")
            .uri("/api/v1/capabilities")
            .header("X-Obsetync-Method", "POST")
            .header(axum::http::header::CONTENT_LENGTH, MAX_BODY_BYTES + 1)
            .body(Body::empty())
            .unwrap();
        let response = sync_router(env.state.clone())
            .oneshot(request)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.into_body().collect().await.unwrap().to_bytes(),
            axum::body::Bytes::from(vec![0; 256])
        );
        let receive = env.state.perf.snapshot().http_receive;
        assert_eq!(receive.oversized, 1);
        assert_eq!(receive.admitted, 0);
        assert_eq!(
            env.state.transport_memory.available_bytes(),
            env.state.transport_memory.capacity_bytes()
        );
    }

    #[tokio::test]
    async fn body_larger_than_declared_bound_stops_at_admitted_limit_and_releases() {
        let env = setup();
        let path = "/api/v1/capabilities";
        let declared_bound = 8;
        let stream = futures_util::stream::iter([
            Ok::<_, std::convert::Infallible>(axum::body::Bytes::from_static(b"12345678")),
            Ok(axum::body::Bytes::from_static(b"9")),
        ]);
        let request = HttpRequest::builder()
            .method("POST")
            .uri(path)
            .header("X-Obsetync-Method", "POST")
            .header(axum::http::header::CONTENT_LENGTH, declared_bound)
            .body(Body::from_stream(stream))
            .unwrap();

        let response = sync_router(env.state.clone())
            .oneshot(request)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let active = env.state.perf.snapshot().http_receive;
        assert_eq!(active.admitted, 1);
        assert_eq!(active.completed, 0);
        assert_eq!(active.inflight, 1);
        assert_eq!(active.bounded_receive_failures, 1);
        assert_eq!(
            active.inflight_bytes,
            http_transport_reservation_bytes(
                declared_bound,
                http_response_plaintext_bound(&Method::POST, path),
            )
            .unwrap() as u64
        );

        assert_eq!(
            response.into_body().collect().await.unwrap().to_bytes(),
            axum::body::Bytes::from(vec![0; 256])
        );
        let released = env.state.perf.snapshot().http_receive;
        assert_eq!(released.completed, 1);
        assert_eq!(released.inflight, 0);
        assert_eq!(released.inflight_bytes, 0);
        assert_eq!(
            env.state.transport_memory.available_bytes(),
            env.state.transport_memory.capacity_bytes()
        );
    }

    #[tokio::test]
    async fn unknown_length_uses_full_bounded_receive_scope() {
        let env = setup();
        let path = "/api/v1/capabilities";
        let (wire_body, opened_request) = seal(&env, "POST", path, b"");
        let stream = futures_util::stream::once(async move {
            Ok::<_, std::convert::Infallible>(axum::body::Bytes::from(wire_body))
        });
        let request = HttpRequest::builder()
            .method("POST")
            .uri(path)
            .header("X-Obsetync-Method", "POST")
            .body(Body::from_stream(stream))
            .unwrap();
        let response = sync_router(env.state.clone())
            .oneshot(request)
            .await
            .unwrap();
        let wire_response = response.into_body().collect().await.unwrap().to_bytes();
        let (semantic_status, _) = decrypt_response_for_tests(
            &wire_response,
            &opened_request.key_material,
            opened_request.mode,
            "POST",
            path,
            &opened_request.nonce_req,
        );
        assert_eq!(semantic_status, StatusCode::OK.as_u16());
        let receive = env.state.perf.snapshot().http_receive;
        assert_eq!(receive.unknown_length, 1);
        assert_eq!(receive.admitted, 1);
        assert_eq!(receive.completed, 1);
        assert_eq!(
            receive.peak_bytes,
            http_receive_reservation_bytes(MAX_BODY_BYTES).unwrap() as u64
        );
    }

    #[tokio::test]
    async fn cancelled_handler_releases_http_receive_owner() {
        let env = setup();
        let path = "/api/v1/cancelled-admission-probe";
        let (wire_body, _) = seal(&env, "POST", path, b"probe");
        let wire_len = wire_body.len();
        let request = HttpRequest::builder()
            .method("POST")
            .uri(path)
            .header("X-Obsetync-Method", "POST")
            .header(axum::http::header::CONTENT_LENGTH, wire_len)
            .body(Body::from(wire_body))
            .unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        let never_finish = Arc::new(tokio::sync::Notify::new());
        let handler = {
            let entered = entered.clone();
            let never_finish = never_finish.clone();
            move |body: axum::body::Bytes| {
                let entered = entered.clone();
                let never_finish = never_finish.clone();
                async move {
                    assert_eq!(body.as_ref(), b"probe");
                    entered.notify_one();
                    never_finish.notified().await;
                    StatusCode::NO_CONTENT
                }
            }
        };
        let router = Router::new()
            .route(path, post(handler))
            .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
            .layer(axum::middleware::from_fn_with_state(
                env.state.clone(),
                secure_envelope,
            ))
            .with_state(env.state.clone());
        let task = tokio::spawn(async move { router.oneshot(request).await });

        entered.notified().await;
        let active = env.state.perf.snapshot().http_receive;
        assert_eq!(active.inflight, 1);
        assert!(active.inflight_bytes > 0);
        assert!(
            env.state.transport_memory.available_bytes()
                < env.state.transport_memory.capacity_bytes()
        );
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        tokio::task::yield_now().await;

        let released = env.state.perf.snapshot().http_receive;
        assert_eq!(released.completed, 1);
        assert_eq!(released.inflight, 0);
        assert_eq!(released.inflight_bytes, 0);
        assert_eq!(
            env.state.transport_memory.available_bytes(),
            env.state.transport_memory.capacity_bytes()
        );
    }

    /// Regression guard for the 204-strip bug. The semantic 204 now lives
    /// inside ciphertext while the actual wire response is HTTP 200, so hyper
    /// cannot discard the encrypted envelope as a no-content response.
    #[tokio::test]
    async fn put_chunk_response_carries_aead_envelope() {
        let env = setup();

        let payload = b"hello, chunk world".to_vec();
        let hash = hash_bytes(&payload);
        let path = format!("/api/v1/chunk/{}", hash_to_hex(&hash));

        let (status, body) = send(&env, "PUT", &path, &payload).await;

        assert_eq!(
            status,
            StatusCode::OK,
            "PUT chunk must return 200 (204 would strip body)"
        );
        assert!(
            body.len() >= RESPONSE_HEADER_LEN + TAG_LEN,
            "response body must carry AEAD envelope (got {} bytes, need ≥ {})",
            body.len(),
            RESPONSE_HEADER_LEN + TAG_LEN
        );
        assert_eq!(body[0], WIRE_VERSION, "envelope wire version byte");

        let perf = env.state.perf.snapshot();
        assert_eq!(perf.requests.total, 1);
        assert_eq!(perf.requests.errors, 0);
        assert_eq!(perf.requests.objects, 1);
        assert_eq!(perf.requests.plaintext_bytes_in, payload.len() as u64);
        assert_eq!(perf.requests.plaintext_bytes_out, 0);
        assert!(perf.requests.wire_bytes_in > perf.requests.plaintext_bytes_in);
        assert!(perf.requests.wire_bytes_out > 0);
        assert!(perf.requests.envelope_open_ns > 0);
        assert!(perf.requests.token_replay_ns > 0);
        assert!(perf.requests.handler_ns > 0);
        assert!(perf.requests.response_seal_ns > 0);
        assert_eq!(perf.storage.loose_writes, 0);
        assert_eq!(perf.storage.pack_appends, 1);
        assert_eq!(perf.storage.fdatasyncs, 1);
    }

    /// Wire-POST + `X-Obsetync-Method: PUT` used to hit MethodRouter's 405
    /// fallback before the middleware could rewrite the method. The explicit
    /// POST dispatcher on each per-method route now handles this.
    #[tokio::test]
    async fn wire_post_dispatches_to_semantic_put_via_header() {
        let env = setup();

        let payload = b"x".repeat(512);
        let hash = hash_bytes(&payload);
        let path = format!("/api/v1/chunk/{}", hash_to_hex(&hash));

        let (status, _) = send(&env, "PUT", &path, &payload).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "wire POST + X-Obsetync-Method: PUT must route to put_chunk, not 405"
        );
    }

    #[tokio::test]
    async fn content_chunk_above_axum_default_body_limit_is_accepted() {
        let env = setup();
        // FastCDC permits chunks up to 4 MiB. Axum's Bytes extractor defaults
        // to 2 MiB, so the decrypted inner request must explicitly inherit the
        // transport's larger bounded limit.
        let payload = vec![0x5a; 3 * 1024 * 1024];
        let hash = hash_bytes(&payload);
        let path = format!("/api/v1/content/chunk/{}", hash_to_hex(&hash));
        let (wire_body, opened_request) = seal(&env, "PUT", &path, &payload);

        let (wire_status, wire_response) = dispatch_wire(&env, "PUT", &path, wire_body).await;
        let (semantic_status, _) = decrypt_response_for_tests(
            &wire_response,
            &opened_request.key_material,
            opened_request.mode,
            "PUT",
            &path,
            &opened_request.nonce_req,
        );

        assert_eq!(wire_status, StatusCode::OK);
        assert_eq!(semantic_status, StatusCode::NO_CONTENT.as_u16());
        assert!(env
            .state
            .storage_writer
            .contains(StorageObjectKind::ContentChunk, &hash));
        assert!(!env.state.layout.content_chunk_path(&hash).exists());
    }

    #[tokio::test]
    async fn history_includes_old_current_without_dropping_recent_or_duplicating_current() {
        let env = setup();
        let vault = "history-old-current";
        let mut hashes = Vec::new();
        for index in 0..52u8 {
            let root = sync_core::chunk::RootNode {
                vault_id: vault.into(),
                created_ms: u64::from(index),
                version: 1,
                children: vec![("notes".into(), hash_bytes(&[index]))],
                total_files: 1,
                parent_hash: None,
                device_id: "device".into(),
            };
            let hash = root.hash();
            env.state
                .vaults
                .store_root(vault, &hash, &root.serialize())
                .unwrap();
            hashes.push(hash);
        }
        let path = format!("/api/v1/history/{vault}");
        for (current_index, expected_count) in [(0usize, 51usize), (51, 50)] {
            env.state
                .vaults
                .set_current_root(vault, &hashes[current_index])
                .unwrap();
            let (status, body) = send_semantic(&env, "GET", &path, &[]).await;
            assert_eq!(status, 200);
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            let roots = body["roots"].as_array().unwrap();
            assert_eq!(roots.len(), expected_count);
            let ids: Vec<_> = roots.iter().map(|r| r["root"].as_str().unwrap()).collect();
            let unique: std::collections::HashSet<_> = ids.iter().copied().collect();
            assert_eq!(unique.len(), ids.len());
            assert_eq!(roots.iter().filter(|r| r["current"] == true).count(), 1);
            assert!(ids.contains(&hash_to_hex(&hashes[51]).as_str()));
            assert!(ids.contains(&hash_to_hex(&hashes[current_index]).as_str()));
            assert!(roots
                .windows(2)
                .all(|pair| pair[0]["created_ms"].as_u64() >= pair[1]["created_ms"].as_u64()));
        }
    }

    #[tokio::test]
    async fn recent_history_has_a_stable_cutoff_for_tied_timestamps() {
        let env = setup();
        let vault = "history-cutoff";
        let mut expected = Vec::new();
        for index in 0..70u8 {
            let root = sync_core::chunk::RootNode {
                vault_id: vault.into(),
                created_ms: u64::from(index % 7 == 0),
                version: 1,
                children: vec![("notes".into(), hash_bytes(&[index]))],
                total_files: 1,
                parent_hash: None,
                device_id: "device".into(),
            };
            let hash = root.hash();
            env.state
                .vaults
                .store_root(vault, &hash, &root.serialize())
                .unwrap();
            expected.push((std::cmp::Reverse(root.created_ms), hash_to_hex(&hash)));
        }
        expected.sort();
        let (status, body) =
            send_semantic(&env, "GET", &format!("/api/v1/history/{vault}"), &[]).await;
        assert_eq!(status, StatusCode::OK.as_u16());
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let roots = body["roots"].as_array().unwrap();
        assert_eq!(roots.len(), HISTORY_LIMIT);
        for (entry, (_, expected_hash)) in roots.iter().zip(expected) {
            assert_eq!(entry["root"], expected_hash);
        }
    }

    #[tokio::test]
    async fn root_read_reports_storage_errors_separately_from_absence() {
        let env = setup();
        let vault = "root-read";
        let hash = hash_bytes(b"root");
        let current = format!("/api/v1/root/{vault}");
        let historical = format!("/api/v1/root/{vault}/{}", hash_to_hex(&hash));
        for path in [&current, &historical] {
            assert_eq!(send_semantic(&env, "GET", path, &[]).await.0, 404);
        }
        env.state.vaults.set_current_root(vault, &hash).unwrap();
        assert_eq!(send_semantic(&env, "GET", &current, &[]).await.0, 500);
        let file = env.state.layout.vault_root_path(vault, &hash);
        std::fs::create_dir_all(file).unwrap();
        for path in [&current, &historical] {
            assert_eq!(send_semantic(&env, "GET", path, &[]).await.0, 500);
        }
    }

    #[tokio::test]
    async fn accepted_root_uses_server_history_metadata_not_global_index_cas() {
        let env = setup();
        let vault = "root-metadata";
        let submitted = sync_core::chunk::RootNode {
            vault_id: vault.into(),
            created_ms: 1,
            version: 1,
            children: vec![],
            total_files: 0,
            parent_hash: Some(hash_bytes(b"forged-parent")),
            device_id: "forged-device".into(),
        };
        let root_hash = submitted.hash();
        let mut payload = "0".repeat(64).into_bytes();
        payload.extend_from_slice(&submitted.serialize());
        let path = format!("/api/v1/root/{vault}");
        let (wire_body, opened_request) = seal(&env, "PUT", &path, &payload);

        let (wire_status, wire_response) = dispatch_wire(&env, "PUT", &path, wire_body).await;
        let (semantic_status, _) = decrypt_response_for_tests(
            &wire_response,
            &opened_request.key_material,
            opened_request.mode,
            "PUT",
            &path,
            &opened_request.nonce_req,
        );
        assert_eq!(wire_status, StatusCode::OK);
        assert_eq!(semantic_status, StatusCode::OK.as_u16());

        let stored = sync_core::chunk::RootNode::deserialize(
            &env.state.vaults.get_root(vault, &root_hash).unwrap(),
        )
        .unwrap();
        assert_eq!(stored.device_id, "c0ffeec0ffeec0ffeec0ffeec0ffeedeadbeef");
        assert!(stored.created_ms > 1);
        assert_eq!(stored.parent_hash, None);
        assert!(
            !env.state.layout.index_path(&root_hash).exists(),
            "semantic root bytes must not pollute the global byte-addressed index",
        );
    }

    #[tokio::test]
    async fn sealed_enrollment_rejects_invalid_device_names_without_consuming_code() {
        let env = setup();
        let info = crate::enrollment::create_enrollment(&env.state.layout, "Fixture").unwrap();
        for name in [" ", " Fixture", "Fixture ", "Fixture\n", "\u{feff}"] {
            let body = serde_json::json!({"code":info.code,"device_name":name}).to_string();
            let (status, _) =
                send_semantic(&env, "POST", secure::ENROLLMENT_PATH, body.as_bytes()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST.as_u16(), "{name:?}");
            assert!(env.state.layout.enrollment_path(&info.code).exists());
        }
    }

    #[tokio::test]
    async fn sealed_enrollment_is_named_single_use_bounded_and_not_cached() {
        let env = setup();
        let info = crate::enrollment::create_enrollment(&env.state.layout, "Fixture").unwrap();
        let path = secure::ENROLLMENT_PATH;
        let body = serde_json::json!({"code":info.code,"device_name":"Fixture"}).to_string();
        let wrong = serde_json::json!({"code":info.code,"device_name":"wrong"}).to_string();
        let (status, _) = send_semantic(&env, "POST", path, wrong.as_bytes()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST.as_u16());
        let (status, _) = send_semantic(&env, "POST", path, &[b'x'; 1025]).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE.as_u16());
        let (wire, opened) = seal(&env, "POST", path, body.as_bytes());
        assert!(!wire
            .windows(info.code.len())
            .any(|part| part == info.code.as_bytes()));
        for (request_bytes, sealed) in [(body.as_bytes().to_vec(), false), (wire, true)] {
            let request = HttpRequest::builder()
                .method("POST")
                .uri(path)
                .header("X-Obsetync-Method", "POST")
                .header(
                    "content-type",
                    if sealed {
                        "application/octet-stream"
                    } else {
                        "application/json"
                    },
                )
                .body(Body::from(request_bytes))
                .unwrap();
            let response = sync_router(env.state.clone())
                .oneshot(request)
                .await
                .unwrap();
            assert_eq!(response.headers()["cache-control"], "no-store");
            assert_eq!(response.headers()["referrer-policy"], "no-referrer");
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            if !sealed {
                assert_eq!(bytes.len(), 256);
                assert!(env.state.layout.enrollment_path(&info.code).exists());
                continue;
            }
            let (status, plain) = decrypt_response_for_tests(
                &bytes,
                &opened.key_material,
                opened.mode,
                "POST",
                path,
                &opened.nonce_req,
            );
            assert_eq!(status, StatusCode::OK.as_u16());
            let bundle: serde_json::Value = serde_json::from_slice(&plain).unwrap();
            assert_eq!(bundle["device_id"], info.device_id);
            assert_eq!(bundle["wire_version"], "0x03");
            assert_eq!(bundle["server_box_pub"], env.state.server_box_pub);
            let token = bundle["bearer_token"].as_str().unwrap();
            assert!(!bytes
                .windows(token.len())
                .any(|part| part == token.as_bytes()));
        }
        let (status, _) = send_semantic(&env, "POST", path, body.as_bytes()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST.as_u16());
        let old = HttpRequest::builder()
            .uri(format!("/admin/enrollment/{}", info.code))
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            crate::admin::admin_router(env.state.clone())
                .oneshot(old)
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );
        for _ in 0..117 {
            assert_eq!(
                send_semantic(&env, "POST", path, b"{}").await.0,
                StatusCode::BAD_REQUEST.as_u16()
            );
        }
        assert_eq!(
            send_semantic(&env, "POST", path, b"{}").await.0,
            StatusCode::TOO_MANY_REQUESTS.as_u16()
        );
    }

    #[tokio::test]
    async fn rollback_snapshot_checks_index_small_and_chunked_content() {
        let env = setup();
        let other = setup();
        let vault = "rollback-pieces";
        let small = b"valid small";
        let small_hash = hash_bytes(small);
        let small_entry =
            sync_core::chunk::FileEntry::new("small.md".into(), small_hash, 1, small.len() as u64);
        let foreign = sync_core::tree::build_tree(
            &other.state.storage_writer,
            vec![small_entry.clone()],
            vault,
            "fixture",
        )
        .await
        .unwrap();
        assert!(validate_rollback_snapshot(
            &env.state,
            sync_core::versioned_root::VersionedRoot::V1(foreign)
        )
        .await
        .is_err());
        let small_root = sync_core::tree::build_tree(
            &env.state.storage_writer,
            vec![small_entry],
            vault,
            "fixture",
        )
        .await
        .unwrap();
        let loose = env.state.layout.content_blob_path(&small_hash);
        std::fs::create_dir_all(loose.parent().unwrap()).unwrap();
        std::fs::write(&loose, b"corrupt content").unwrap();
        assert!(validate_rollback_snapshot(
            &env.state,
            sync_core::versioned_root::VersionedRoot::V1(small_root.clone())
        )
        .await
        .is_err());
        std::fs::write(&loose, small).unwrap();
        assert!(validate_rollback_snapshot(
            &env.state,
            sync_core::versioned_root::VersionedRoot::V1(small_root)
        )
        .await
        .is_ok());

        let content = vec![7; sync_core::fastcdc_chunker::FILE_CHUNK_THRESHOLD as usize];
        let file_hash = hash_bytes(&content);
        let large_entry = sync_core::chunk::FileEntry::new(
            "large.bin".into(),
            file_hash,
            1,
            content.len() as u64,
        );
        let large = sync_core::tree::build_tree(
            &env.state.storage_writer,
            vec![large_entry],
            vault,
            "fixture",
        )
        .await
        .unwrap();
        let manifest_path = env.state.layout.content_manifest_path(&file_hash);
        std::fs::create_dir_all(manifest_path.parent().unwrap()).unwrap();
        std::fs::write(&manifest_path, b"{broken").unwrap();
        assert!(validate_rollback_snapshot(
            &env.state,
            sync_core::versioned_root::VersionedRoot::V1(large.clone())
        )
        .await
        .is_err());
        let manifest = serde_json::json!({"file_hash":hash_to_hex(&file_hash), "total_size":content.len(),
            "chunks":[{"hash":hash_to_hex(&file_hash),"offset":0,"size":content.len()}]});
        std::fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        assert!(validate_rollback_snapshot(
            &env.state,
            sync_core::versioned_root::VersionedRoot::V1(large.clone())
        )
        .await
        .is_err());
        let chunk_path = format!("/api/v1/content/chunk/{}", hash_to_hex(&file_hash));
        assert_eq!(
            send_semantic(&env, "PUT", &chunk_path, &content).await.0,
            204
        );
        assert!(validate_rollback_snapshot(
            &env.state,
            sync_core::versioned_root::VersionedRoot::V1(large)
        )
        .await
        .is_ok());
    }

    #[tokio::test]
    async fn historical_copy_rejects_binary_and_oversized_text() {
        let env = setup();
        let vault = "historical-copy";
        let binary = [0xff, 0xfe];
        let binary_hash = hash_bytes(&binary);
        assert_eq!(
            send_semantic(
                &env,
                "PUT",
                &format!("/api/v1/content/{}", hash_to_hex(&binary_hash)),
                &binary
            )
            .await
            .0,
            204
        );
        let large_hash = hash_bytes(b"not downloaded");
        let entries = vec![
            sync_core::chunk::FileEntry::new(
                "binary.md".into(),
                binary_hash,
                1,
                binary.len() as u64,
            ),
            sync_core::chunk::FileEntry::new("large.txt".into(), large_hash, 1, 65_537),
        ];
        let root =
            sync_core::tree::build_tree(&env.state.storage_writer, entries, vault, "fixture")
                .await
                .unwrap();
        env.state
            .vaults
            .store_root(vault, &root.hash(), &root.serialize())
            .unwrap();
        for hash in [binary_hash, large_hash] {
            let uri = format!(
                "/admin/vaults/{vault}/copy/{}/{}",
                hash_to_hex(&root.hash()),
                hash_to_hex(&hash)
            );
            let request = HttpRequest::builder().uri(uri).body(Body::empty()).unwrap();
            assert_ne!(
                crate::admin::admin_router(env.state.clone())
                    .oneshot(request)
                    .await
                    .unwrap()
                    .status(),
                StatusCode::OK
            );
        }
        assert_eq!(env.state.vaults.try_get_current_root(vault).unwrap(), None);
    }

    #[tokio::test]
    async fn rollback_requires_complete_content_and_expected_current_for_both_routes() {
        let env = setup();
        let vault = "rollback-validation";
        let content = b"missing until uploaded";
        let hash = hash_bytes(content);
        let entry =
            sync_core::chunk::FileEntry::new("note<&.md".into(), hash, 1, content.len() as u64);
        let target =
            sync_core::tree::build_tree(&env.state.storage_writer, vec![entry], vault, "fixture")
                .await
                .unwrap();
        let other_content = b"current version";
        let other_hash = hash_bytes(other_content);
        assert_eq!(
            send_semantic(
                &env,
                "PUT",
                &format!("/api/v1/content/{}", hash_to_hex(&other_hash)),
                other_content
            )
            .await
            .0,
            204
        );
        let current_entry = sync_core::chunk::FileEntry::new(
            "current.md".into(),
            other_hash,
            2,
            other_content.len() as u64,
        );
        let current = sync_core::tree::build_tree(
            &env.state.storage_writer,
            vec![current_entry],
            vault,
            "fixture",
        )
        .await
        .unwrap();
        for root in [&target, &current] {
            env.state
                .vaults
                .store_root(vault, &root.hash(), &root.serialize())
                .unwrap();
        }
        env.state
            .vaults
            .set_current_root(vault, &current.hash())
            .unwrap();
        let target_hex = hash_to_hex(&target.hash());
        let current_hex = hash_to_hex(&current.hash());
        let path = format!("/api/v1/rollback/{vault}");
        let conditional = serde_json::to_vec(
            &serde_json::json!({"root_hash":target_hex,"expected_current":current_hex}),
        )
        .unwrap();
        let mut notifications = env.state.subscribe_roots(vault);
        assert_eq!(
            send_semantic(&env, "POST", &path, &conditional).await.0,
            409
        );
        assert_eq!(
            send_semantic(&env, "POST", &path, target_hex.as_bytes())
                .await
                .0,
            400
        );
        let request = HttpRequest::builder()
            .uri(format!("/admin/vaults/{vault}/rollback/{target_hex}"))
            .body(Body::empty())
            .unwrap();
        assert_ne!(
            crate::admin::admin_router(env.state.clone())
                .oneshot(request)
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let form =
            format!("root_hash={target_hex}&expected_current={current_hex}&acknowledged=yes");
        let request = HttpRequest::builder()
            .method("POST")
            .uri(format!("/admin/vaults/{vault}/rollback"))
            .header("content-type", "application/x-www-form-urlencoded")
            .body(Body::from(form.clone()))
            .unwrap();
        assert_ne!(
            crate::admin::admin_router(env.state.clone())
                .oneshot(request)
                .await
                .unwrap()
                .status(),
            StatusCode::SEE_OTHER
        );
        assert_eq!(
            env.state.vaults.try_get_current_root(vault).unwrap(),
            Some(current.hash())
        );
        assert!(notifications.try_recv().is_err());
        let content_path = format!("/api/v1/content/{}", hash_to_hex(&hash));
        assert_eq!(
            send_semantic(&env, "PUT", &content_path, content).await.0,
            204
        );
        let copy_uri = format!(
            "/admin/vaults/{vault}/copy/{target_hex}/{}",
            hash_to_hex(&hash)
        );
        let request = HttpRequest::builder()
            .uri(&copy_uri)
            .body(Body::empty())
            .unwrap();
        let response = crate::admin::admin_router(env.state.clone())
            .oneshot(request)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()["content-disposition"],
            "attachment; filename=\"restored-note.md\""
        );
        assert_eq!(response.headers()["cache-control"], "no-store");
        assert_eq!(
            response
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .as_ref(),
            content
        );
        let unrelated = HttpRequest::builder()
            .uri(format!(
                "/admin/vaults/{vault}/copy/{current_hex}/{}",
                hash_to_hex(&hash)
            ))
            .body(Body::empty())
            .unwrap();
        assert_ne!(
            crate::admin::admin_router(env.state.clone())
                .oneshot(unrelated)
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let request = HttpRequest::builder()
            .uri(format!("/admin/vaults/{vault}/rollback/{target_hex}"))
            .body(Body::empty())
            .unwrap();
        let response = crate::admin::admin_router(env.state.clone())
            .oneshot(request)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let page = String::from_utf8(
            response
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap();
        assert!(page.contains("1 added · 0 changed · 1 deleted"));
        assert!(page.contains("note&lt;&amp;.md"));
        assert!(page.contains("current.md"));
        assert!(page.contains(&format!(
            "name=\"expected_current\" value=\"{current_hex}\""
        )));
        assert!(page.contains("name=\"acknowledged\""));
        assert_eq!(
            env.state.vaults.try_get_current_root(vault).unwrap(),
            Some(current.hash())
        );
        let unacknowledged = format!("root_hash={target_hex}&expected_current={current_hex}");
        let request = HttpRequest::builder()
            .method("POST")
            .uri(format!("/admin/vaults/{vault}/rollback"))
            .header("content-type", "application/x-www-form-urlencoded")
            .body(Body::from(unacknowledged))
            .unwrap();
        assert_ne!(
            crate::admin::admin_router(env.state.clone())
                .oneshot(request)
                .await
                .unwrap()
                .status(),
            StatusCode::SEE_OTHER
        );
        assert_eq!(
            env.state.vaults.try_get_current_root(vault).unwrap(),
            Some(current.hash())
        );
        assert!(notifications.try_recv().is_err());
        // The condition is checked after admission to the same vault lock as publication.
        let lock = env.state.vault_lock(vault);
        let held = lock.lock().await;
        let request = send_semantic(&env, "POST", &path, &conditional);
        tokio::pin!(request);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut request)
                .await
                .is_err()
        );
        env.state
            .vaults
            .set_current_root(vault, &target.hash())
            .unwrap();
        drop(held);
        assert_eq!(request.await.0, 409);
        env.state
            .vaults
            .set_current_root(vault, &current.hash())
            .unwrap();
        assert_eq!(
            send_semantic(&env, "POST", &path, &conditional).await.0,
            200
        );
        assert_eq!(
            env.state.vaults.try_get_current_root(vault).unwrap(),
            Some(target.hash())
        );
        assert!(notifications.try_recv().is_ok());
        assert_eq!(
            send_semantic(&env, "POST", &path, &conditional).await.0,
            409
        );
        let request = HttpRequest::builder()
            .method("POST")
            .uri(format!("/admin/vaults/{vault}/rollback"))
            .header("content-type", "application/x-www-form-urlencoded")
            .body(Body::from(form))
            .unwrap();
        assert_ne!(
            crate::admin::admin_router(env.state.clone())
                .oneshot(request)
                .await
                .unwrap()
                .status(),
            StatusCode::SEE_OTHER
        );
        assert_eq!(
            env.state.vaults.try_get_current_root(vault).unwrap(),
            Some(target.hash())
        );
        assert!(notifications.try_recv().is_err());
        let valid_form =
            format!("root_hash={current_hex}&expected_current={target_hex}&acknowledged=yes");
        let request = HttpRequest::builder()
            .method("POST")
            .uri(format!("/admin/vaults/{vault}/rollback"))
            .header("content-type", "application/x-www-form-urlencoded")
            .body(Body::from(valid_form))
            .unwrap();
        assert_eq!(
            crate::admin::admin_router(env.state.clone())
                .oneshot(request)
                .await
                .unwrap()
                .status(),
            StatusCode::SEE_OTHER
        );
        assert_eq!(
            env.state.vaults.try_get_current_root(vault).unwrap(),
            Some(current.hash())
        );
    }

    #[tokio::test]
    async fn nonempty_root_validation_reads_index_and_content_from_pack_segments() {
        let env = setup();
        let vault = "packed-root";
        let content = b"packed root content".to_vec();
        let content_hash = hash_bytes(&content);
        let content_path = format!("/api/v1/content/{}", hash_to_hex(&content_hash));
        assert_eq!(
            send(&env, "PUT", &content_path, &content).await.0,
            StatusCode::OK
        );
        let entry = sync_core::chunk::FileEntry::new(
            "note.md".into(),
            content_hash,
            1_800_000_000_000,
            content.len() as u64,
        );
        let root = sync_core::tree::build_tree(
            &env.state.storage_writer,
            vec![entry],
            vault,
            "packed-test",
        )
        .await
        .unwrap();
        let mut payload = "0".repeat(64).into_bytes();
        payload.extend_from_slice(&root.serialize());
        let path = format!("/api/v1/root/{vault}");
        let (status, _) = send_semantic(&env, "PUT", &path, &payload).await;

        assert_eq!(status, StatusCode::OK.as_u16());
        assert_eq!(env.state.vaults.get_current_root(vault), Some(root.hash()));
        assert!(!env.state.layout.content_blob_path(&content_hash).exists());
        assert!(env
            .state
            .storage_writer
            .contains(StorageObjectKind::Content, &content_hash));
    }

    #[tokio::test]
    async fn wire_post_dispatches_to_semantic_get() {
        let env = setup();

        // Pre-populate a chunk so the GET has something to return.
        let payload = b"preloaded".to_vec();
        let hash = hash_bytes(&payload);
        let path = format!("/api/v1/chunk/{}", hash_to_hex(&hash));
        let (put_status, _) = send(&env, "PUT", &path, &payload).await;
        assert_eq!(put_status, StatusCode::OK);

        let (status, body) = send(&env, "GET", &path, &[]).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "wire POST + semantic GET must route to get_chunk"
        );
        assert!(body.len() >= RESPONSE_HEADER_LEN + TAG_LEN);
    }

    #[tokio::test]
    async fn manifest_is_accepted_only_after_full_content_validation() {
        let env = setup();
        let first = b"verified ".to_vec();
        let second = b"chunks".to_vec();
        let all = [first.as_slice(), second.as_slice()].concat();
        let first_hash = hash_bytes(&first);
        let second_hash = hash_bytes(&second);
        let file_hash = hash_bytes(&all);

        for (hash, bytes) in [(first_hash, first), (second_hash, second)] {
            let path = format!("/api/v1/content/chunk/{}", hash_to_hex(&hash));
            let (status, _) = send(&env, "PUT", &path, &bytes).await;
            assert_eq!(status, StatusCode::OK);
        }

        let body = serde_json::to_vec(&serde_json::json!({
            "file_hash": hash_to_hex(&file_hash),
            "total_size": all.len(),
            "chunks": [
                { "hash": hash_to_hex(&first_hash), "offset": 0, "size": 9 },
                { "hash": hash_to_hex(&second_hash), "offset": 9, "size": 6 }
            ]
        }))
        .unwrap();
        let path = format!("/api/v1/content/manifest/{}", hash_to_hex(&file_hash));
        let (status, _) = send(&env, "PUT", &path, &body).await;
        assert_eq!(status, StatusCode::OK);
        assert!(env
            .state
            .storage_writer
            .contains(StorageObjectKind::Manifest, &file_hash));
        assert!(!env.state.layout.content_manifest_path(&file_hash).exists());
    }

    #[tokio::test]
    async fn manifest_with_a_hole_is_rejected() {
        let env = setup();
        let bytes = b"chunk".to_vec();
        let chunk_hash = hash_bytes(&bytes);
        let file_hash = hash_bytes(&bytes);
        let chunk_path = format!("/api/v1/content/chunk/{}", hash_to_hex(&chunk_hash));
        assert_eq!(
            send(&env, "PUT", &chunk_path, &bytes).await.0,
            StatusCode::OK
        );

        let body = serde_json::to_vec(&serde_json::json!({
            "file_hash": hash_to_hex(&file_hash),
            "total_size": bytes.len() + 1,
            "chunks": [{
                "hash": hash_to_hex(&chunk_hash),
                "offset": 1,
                "size": bytes.len()
            }]
        }))
        .unwrap();
        let path = format!("/api/v1/content/manifest/{}", hash_to_hex(&file_hash));
        let (status, _) = send(&env, "PUT", &path, &body).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "semantic errors stay inside the envelope"
        );
        assert!(!env.state.layout.content_manifest_path(&file_hash).exists());
    }

    #[tokio::test]
    async fn manifest_check_requests_reupload_for_corrupt_json() {
        let env = setup();
        let file_hash = hash_bytes(b"large file identity");
        let manifest_path = env.state.layout.content_manifest_path(&file_hash);
        std::fs::create_dir_all(manifest_path.parent().unwrap()).unwrap();
        std::fs::write(&manifest_path, b"{not-json").unwrap();

        let path = "/api/v1/content/manifests/check";
        let request_body = serde_json::to_vec(&vec![hash_to_hex(&file_hash)]).unwrap();
        let (wire_body, opened_request) = seal(&env, "POST", path, &request_body);
        let (wire_status, wire_response) = dispatch_wire(&env, "POST", path, wire_body).await;
        let (semantic_status, body) = decrypt_response_for_tests(
            &wire_response,
            &opened_request.key_material,
            opened_request.mode,
            "POST",
            path,
            &opened_request.nonce_req,
        );

        assert_eq!(wire_status, StatusCode::OK);
        assert_eq!(semantic_status, StatusCode::OK.as_u16());
        let response: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(response["needed"][0], hash_to_hex(&file_hash));
    }

    #[tokio::test]
    async fn capability_bundle_advertises_bounded_fast_paths() {
        let env = setup();
        let (status, body) = send_semantic(&env, "POST", "/api/v1/capabilities", &[]).await;
        assert_eq!(status, StatusCode::OK.as_u16());
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["live_activity"], true);
        assert_eq!(value["sync_status"], true);
        assert_eq!(
            value["capabilities"],
            serde_json::json!([
                "bulk-http-v1",
                "ws-data-v1",
                "ws-data-v2",
                "paged-diff-v1",
                "tree-v2",
                "root-outcome-v1",
                "root-cancel-v1"
            ])
        );
        assert_eq!(value["limits"]["bulk_request_bytes"], BULK_REQUEST_BYTES);
        assert_eq!(value["limits"]["bulk_objects"], BULK_OBJECTS);
        assert_eq!(value["limits"]["http_wire_body_bytes"], MAX_BODY_BYTES);
        assert_eq!(
            value["limits"]["http_plaintext_response_bytes"],
            MAX_BODY_BYTES
        );
        assert_eq!(
            value["limits"]["transport_process_bytes"],
            crate::transport_memory::PROCESS_MEMORY_BYTES
        );
        assert_eq!(
            value["limits"]["root_response_bytes"],
            crate::root_head::MAX_ROOT_HEAD_BYTES
        );
        assert_eq!(
            value["limits"]["history_response_bytes"],
            HTTP_HISTORY_RESPONSE_BYTES
        );
        assert_eq!(
            value["limits"]["legacy_hash_check_request_bytes"],
            LEGACY_HASH_CHECK_REQUEST_BYTES
        );
        assert_eq!(
            value["limits"]["legacy_hash_check_response_bytes"],
            LEGACY_HASH_CHECK_RESPONSE_BYTES
        );
        assert_eq!(
            value["limits"]["legacy_hash_check_items"],
            LEGACY_HASH_CHECK_ITEMS
        );
        assert_eq!(value["limits"]["ws_frame_bytes"], WS_FRAME_BYTES);
        assert_eq!(value["limits"]["ws_inflight_requests"], 4);
        assert_eq!(value["limits"]["ws_inflight_bytes"], 32 * 1024 * 1024);
        let capabilities = value["capabilities"].as_array().unwrap();
        assert!(capabilities.iter().any(|value| value == "ws-data-v1"));
        assert!(capabilities.iter().any(|value| value == "ws-data-v2"));
        assert_eq!(value["limits"]["diff_page_bytes"], DIFF_PAGE_BYTES);
        assert_eq!(value["limits"]["diff_page_records"], MAX_PAGE_RECORDS);
        assert_eq!(value["limits"]["diff_path_bytes"], MAX_PATH_BYTES);
        assert_eq!(value["server_incarnation"], env.state.root_incarnation);
        assert_eq!(
            value["limits"]["root_commit_request_bytes"],
            root_outcome::MAX_COMMIT_REQUEST_BYTES
        );
        assert_eq!(
            value["limits"]["root_commit_root_bytes"],
            root_outcome::MAX_ROOT_BYTES
        );
    }

    #[tokio::test]
    async fn live_object_counters_ignore_root_checks() {
        let env = setup();
        let report = serde_json::to_vec(&serde_json::json!({"protocol_version":1,
            "vault_id":"live-vault", "capabilities":["tree-v2"]}))
        .unwrap();
        assert_eq!(
            send_semantic(&env, "POST", "/api/v1/capabilities", &report)
                .await
                .0,
            200
        );
        let data = b"synthetic object";
        let path = format!("/api/v1/content/{}", hash_to_hex(&hash_bytes(data)));
        assert!((200..300).contains(&send_semantic(&env, "PUT", &path, data).await.0));
        let (status, received) = send_semantic(&env, "GET", &path, &[]).await;
        assert_eq!(status, 200);
        assert_eq!(received, data);
        let _ = send_semantic(&env, "GET", "/api/v1/root/live-vault", &[]).await;
        let live = env.state.devices.live_snapshot().remove(0);
        assert_eq!(live.activity, "pull");
        assert_eq!(live.channel, Some("http"));
        assert_eq!(live.vault.as_deref(), Some("live-vault"));
        assert_eq!(live.pull_bytes, data.len() as u64);
        assert_eq!(live.push_bytes, data.len() as u64);
    }

    #[tokio::test]
    async fn client_sync_status_uses_the_viewer_only_activity_route() {
        let env = setup();
        let mut report = serde_json::json!({
            "vault_id":"live-vault", "operation":"status", "paths":[], "completed":0, "total":null, "bytes":0,
            "sync":{
                "state":"verify", "completed":2, "total":5, "phase":"pull_echo",
                "workers":{"busy":0,"ready":0,"limit":0,"queued":0},
                "read_limit":1, "network_limit":2, "apply_limit":1, "eta_ms":900
            }
        });
        let body = serde_json::to_vec(&report).unwrap();
        assert_eq!(
            send_semantic(&env, "POST", ACTIVITY_PATH, &body).await.0,
            204
        );
        let changes = env.state.devices.live_changes();
        let snapshot = || serde_json::to_value(&env.state.devices.live_snapshot()[0]).unwrap();
        assert!(snapshot()["sync"].is_null());
        assert_eq!(
            send_semantic(&env, "POST", ACTIVITY_PATH, &body).await.0,
            202
        );
        let device = snapshot();
        assert_eq!(device["sync"]["state"], "verify");
        assert_eq!(device["sync"]["phase"], "pull_echo");
        assert_eq!(device["sync"]["eta_ms"], 900);
        assert!(device["sync"]["at_ms"].as_u64().unwrap() > 0);
        assert!(device["sample"].is_null());
        for field in [
            "last_activity_ms",
            "last_transfer_ms",
            "pull_bytes",
            "push_bytes",
        ] {
            assert_eq!(device[field], 0);
        }
        report["sync"]["workers"]["error"] = serde_json::json!("untrusted");
        let invalid = serde_json::to_vec(&report).unwrap();
        assert_eq!(
            send_semantic(&env, "POST", ACTIVITY_PATH, &invalid).await.0,
            400
        );
        assert_eq!(snapshot()["sync"], device["sync"]);
        drop(changes);
        assert!(snapshot()["sync"].is_null());
    }

    #[tokio::test]
    async fn live_activity_requires_a_viewer_and_bounded_valid_reports() {
        let env = setup();
        let report = serde_json::json!({"vault_id":"live-vault", "operation":"pull",
            "paths":["notes/example.md"], "completed":1, "total":2, "bytes":42});
        let body = serde_json::to_vec(&report).unwrap();
        assert_eq!(send_semantic(&env, "POST", ACTIVITY_PATH, &[]).await.0, 204);
        assert_eq!(
            send_semantic(&env, "POST", ACTIVITY_PATH, &body).await.0,
            204
        );
        assert!(env.state.devices.live_snapshot()[0].sample.is_none());

        let changes = env.state.devices.live_changes();
        assert_eq!(send_semantic(&env, "POST", ACTIVITY_PATH, &[]).await.0, 202);
        for invalid in [
            serde_json::json!({"vault_id":"live-vault", "operation":"pull", "paths":["/private.txt"], "completed":1, "total":2, "bytes":42}),
            serde_json::json!({"vault_id":"live-vault", "operation":"pull", "paths":["one","two","three","four","five","six"], "completed":1, "total":2, "bytes":42}),
            serde_json::json!({"vault_id":"live-vault", "operation":"pull", "paths":["notes\nexample.md"], "completed":3, "total":2, "bytes":42}),
        ] {
            assert_eq!(
                send_semantic(
                    &env,
                    "POST",
                    ACTIVITY_PATH,
                    &serde_json::to_vec(&invalid).unwrap()
                )
                .await
                .0,
                400
            );
        }
        assert!(env.state.devices.live_snapshot()[0].sample.is_none());
        assert_eq!(
            send_semantic(&env, "POST", ACTIVITY_PATH, &body).await.0,
            202
        );
        let device = serde_json::to_value(&env.state.devices.live_snapshot()[0]).unwrap();
        assert_eq!(device["sample"]["paths"][0], "notes/example.md");
        assert_eq!(device["sample"]["vault_id"], "live-vault");
        assert_eq!(device["sample"]["completed"], 1);
        assert_eq!(device["activity"], "idle");
        assert_eq!(device["pull_bytes"], 0);
        let oversized = vec![b'x'; MAX_ACTIVITY_REPORT_BYTES + 1];
        assert_eq!(
            send(&env, "POST", ACTIVITY_PATH, &oversized).await.1,
            vec![0; 256]
        );

        let capabilities = serde_json::to_vec(&serde_json::json!({"protocol_version":1,
            "vault_id":"live-vault", "capabilities":["tree-v2"], "client_version":"2.0.1"}))
        .unwrap();
        let (wire, _) = seal(&env, "POST", "/api/v1/capabilities", &capabilities);
        let request = HttpRequest::builder()
            .method("POST")
            .uri("/api/v1/capabilities")
            .header("X-Obsetync-Method", "POST")
            .body(Body::from(wire))
            .unwrap();
        let response = sync_router(env.state.clone())
            .oneshot(request)
            .await
            .unwrap();
        assert_eq!(response.headers().get("X-Obsetync-Activity").unwrap(), "1");
        drop(response);
        assert_eq!(
            env.state.devices.live_snapshot()[0]
                .client_version
                .as_deref(),
            Some("2.0.1")
        );
        drop(changes);
        assert!(env.state.devices.live_snapshot()[0].sample.is_none());
        assert_eq!(
            send_semantic(&env, "POST", ACTIVITY_PATH, &body).await.0,
            204
        );
        let (wire, _) = seal(&env, "POST", "/api/v1/capabilities", &capabilities);
        let request = HttpRequest::builder()
            .method("POST")
            .uri("/api/v1/capabilities")
            .header("X-Obsetync-Method", "POST")
            .body(Body::from(wire))
            .unwrap();
        let response = sync_router(env.state.clone())
            .oneshot(request)
            .await
            .unwrap();
        assert!(response.headers().get("X-Obsetync-Activity").is_none());
    }

    #[tokio::test]
    async fn personalized_capability_report_binds_the_live_crypto_session() {
        let env = setup();
        let report = serde_json::to_vec(&serde_json::json!({
            "protocol_version": 1,
            "vault_id": "cap-vault",
            "capabilities": ["tree-v2"],
        }))
        .unwrap();
        let (status, body) = send_semantic(&env, "POST", "/api/v1/capabilities", &report).await;
        assert_eq!(status, StatusCode::OK.as_u16());
        let bundle: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(bundle["tree"]["current_version"], 1);
        assert_eq!(bundle["tree"]["activation"], "eligible");
        assert_eq!(bundle["tree"]["fleet_ready"], true);
        assert_eq!(bundle["tree"]["ready_devices"], 1);
        assert_eq!(bundle["tree"]["enrolled_devices"], 1);

        let device = env.state.devices.list().pop().unwrap();
        let session = PublicKey::from(&env.client_priv).to_bytes();
        assert!(env.state.devices.session_supports(
            &device.device_id,
            &session,
            "cap-vault",
            "tree-v2",
        ));
        assert_eq!(device.capabilities, vec!["tree-v2"]);

        let malformed = serde_json::to_vec(&serde_json::json!({
            "protocol_version": 99,
            "vault_id": "cap-vault",
            "capabilities": ["tree-v2"],
        }))
        .unwrap();
        assert_eq!(
            send_semantic(&env, "POST", "/api/v1/capabilities", &malformed)
                .await
                .0,
            StatusCode::BAD_REQUEST.as_u16(),
        );
    }

    #[tokio::test]
    async fn tree_v2_mixed_fleet_upgrades_and_downgrades_without_reenrollment() {
        let env = setup();
        let vault = "mixed-tree";
        let capability_path = "/api/v1/capabilities";
        let report = serde_json::to_vec(&serde_json::json!({
            "protocol_version": 1,
            "vault_id": vault,
            "capabilities": ["tree-v2"],
        }))
        .unwrap();
        assert_eq!(
            send_semantic(&env, "POST", capability_path, &report)
                .await
                .0,
            StatusCode::OK.as_u16(),
        );

        let content = b"mixed-version content".to_vec();
        let content_hash = hash_bytes(&content);
        let content_path = format!("/api/v1/content/{}", hash_to_hex(&content_hash));
        assert_eq!(
            send_semantic(&env, "PUT", &content_path, &content).await.0,
            StatusCode::NO_CONTENT.as_u16(),
        );
        let entry = sync_core::chunk::FileEntry::new(
            "note.md".into(),
            content_hash,
            1_900_000_000_000,
            content.len() as u64,
        );
        let v1 = sync_core::versioned_root::build_root(
            &env.state.storage_writer,
            vec![entry],
            sync_core::versioned_root::TREE_V1,
            vault,
            "new-client",
        )
        .await
        .unwrap();
        let v1_hash = v1.hash();
        let mut first_push = "0".repeat(64).into_bytes();
        first_push.extend_from_slice(&v1.serialize().unwrap());
        let root_path = format!("/api/v1/root/{vault}");
        assert_eq!(
            send_semantic(&env, "PUT", &root_path, &first_push).await.0,
            StatusCode::OK.as_u16(),
        );

        // Simulate the admin activation transaction after the fleet gate.
        let mut v2 = bridge::run_project_root_version(
            env.state.storage_writer.clone(),
            v1.clone(),
            sync_core::versioned_root::TREE_V2,
            "admin-tree-migration".into(),
        )
        .await
        .unwrap();
        v2.set_history_metadata(1_900_000_000_100, Some(v1_hash), "admin-tree-migration");
        let v2_hash = v2.hash();
        let v2_bytes = v2.serialize().unwrap();
        env.state
            .vaults
            .store_root(vault, &v2_hash, &v2_bytes)
            .unwrap();
        env.state.vaults.set_current_root(vault, &v2_hash).unwrap();

        let (new_status, new_root) = send_semantic(&env, "GET", &root_path, &[]).await;
        assert_eq!(new_status, StatusCode::OK.as_u16());
        assert!(new_root.starts_with(b"OVR2"));
        let diff_path = format!("/api/v1/diff/{vault}");
        let (diff_status, diff_body) =
            send_semantic(&env, "POST", &diff_path, hash_to_hex(&v1_hash).as_bytes()).await;
        assert_eq!(diff_status, StatusCode::OK.as_u16());
        assert_eq!(diff_body, b"[]");

        // Same enrolled bearer, different (downgraded/reloaded) client
        // process: it cannot inherit the first process' v2 declaration.
        let old_client = StaticSecret::from([19; 32]);
        let (old_status, old_body) =
            send_semantic_as(&env, &old_client, "GET", &root_path, &[]).await;
        assert_eq!(old_status, StatusCode::UPGRADE_REQUIRED.as_u16());
        let old_message = String::from_utf8(old_body).unwrap();
        assert!(old_message.contains("enrollment remains valid"));
        assert!(!old_message.to_ascii_lowercase().contains("re-enroll"));

        // A legacy empty report is a durable downgrade signal and blocks any
        // future v2 activation/rollback, yet leaves authentication untouched.
        assert_eq!(
            send_semantic_as(&env, &old_client, "POST", capability_path, &[])
                .await
                .0,
            StatusCode::OK.as_u16(),
        );
        assert!(!env.state.devices.fleet_capability("tree-v2").ready());

        // Explicit server-generated v1 projection restores compatibility;
        // the exact same bearer and client channel succeeds — no reset or
        // enrollment operation occurred anywhere in this test.
        let mut downgraded = bridge::run_project_root_version(
            env.state.storage_writer.clone(),
            v2,
            sync_core::versioned_root::TREE_V1,
            "admin-tree-migration".into(),
        )
        .await
        .unwrap();
        downgraded.set_history_metadata(1_900_000_000_200, Some(v2_hash), "admin-tree-migration");
        let downgraded_hash = downgraded.hash();
        let downgraded_bytes = downgraded.serialize().unwrap();
        env.state
            .vaults
            .store_root(vault, &downgraded_hash, &downgraded_bytes)
            .unwrap();
        env.state
            .vaults
            .set_current_root(vault, &downgraded_hash)
            .unwrap();
        let (restored_status, restored_root) =
            send_semantic_as(&env, &old_client, "GET", &root_path, &[]).await;
        assert_eq!(restored_status, StatusCode::OK.as_u16());
        assert!(!restored_root.starts_with(b"OVR2"));

        let history_path = format!("/api/v1/history/{vault}");
        let (history_status, history_body) =
            send_semantic_as(&env, &old_client, "GET", &history_path, &[]).await;
        assert_eq!(history_status, StatusCode::OK.as_u16());
        let history: serde_json::Value = serde_json::from_slice(&history_body).unwrap();
        assert!(history["roots"]
            .as_array()
            .unwrap()
            .iter()
            .any(|root| root["tree_version"] == 2));

        let rollback_path = format!("/api/v1/rollback/{vault}");
        let (rollback_status, rollback_body) = send_semantic_as(
            &env,
            &old_client,
            "POST",
            &rollback_path,
            &serde_json::to_vec(&serde_json::json!({
                "root_hash": hash_to_hex(&v2_hash),
                "expected_current": hash_to_hex(&downgraded_hash),
            }))
            .unwrap(),
        )
        .await;
        assert_eq!(rollback_status, StatusCode::UPGRADE_REQUIRED.as_u16());
        assert!(String::from_utf8(rollback_body)
            .unwrap()
            .contains("enrollment remains valid"));
    }

    fn paged_diff_request(
        from_root: FileHash,
        to_root: Option<FileHash>,
        cursor: &[u8],
        max_records: u32,
        max_bytes: u32,
    ) -> Vec<u8> {
        let mut body = Vec::with_capacity(diff_page::REQUEST_HEADER_BYTES + cursor.len());
        body.extend_from_slice(diff_page::REQUEST_MAGIC);
        body.extend_from_slice(&from_root);
        body.extend_from_slice(&to_root.unwrap_or([0; 32]));
        body.extend_from_slice(&max_records.to_le_bytes());
        body.extend_from_slice(&max_bytes.to_le_bytes());
        body.extend_from_slice(&(cursor.len() as u16).to_le_bytes());
        body.extend_from_slice(cursor);
        body
    }

    #[tokio::test]
    async fn paged_diff_stays_on_fixed_root_after_current_moves() {
        let env = setup();
        let vault = "paged-snapshot";
        let mut entries: Vec<_> = (0..2_000)
            .map(|index| {
                let contents = format!("contents-{index}");
                sync_core::chunk::FileEntry::new(
                    format!("notes/{index:05}.md"),
                    hash_bytes(contents.as_bytes()),
                    1_800_000_000_000 + index,
                    contents.len() as u64,
                )
            })
            .collect();
        let snapshot = sync_core::tree::build_tree(
            &env.state.storage_writer,
            entries.clone(),
            vault,
            "snapshot-device",
        )
        .await
        .unwrap();
        let snapshot_hash = snapshot.hash();
        env.state
            .vaults
            .store_root(vault, &snapshot_hash, &snapshot.serialize())
            .unwrap();
        env.state
            .vaults
            .set_current_root(vault, &snapshot_hash)
            .unwrap();

        entries.push(sync_core::chunk::FileEntry::new(
            "published-later.md".into(),
            hash_bytes(b"later"),
            1_900_000_000_000,
            5,
        ));
        let later =
            sync_core::tree::build_tree(&env.state.storage_writer, entries, vault, "later-device")
                .await
                .unwrap();
        let later_hash = later.hash();
        env.state
            .vaults
            .store_root(vault, &later_hash, &later.serialize())
            .unwrap();

        let path = format!("/api/v1/diff-page/{vault}");
        let first_request =
            paged_diff_request([0; 32], None, &[], 200, diff_page::MIN_PAGE_BYTES as u32);
        let (first_status, first) = send_semantic(&env, "POST", &path, &first_request).await;
        assert_eq!(first_status, StatusCode::OK.as_u16());
        assert!(first.len() <= diff_page::MIN_PAGE_BYTES);
        assert_eq!(&first[..4], diff_page::PAGE_MAGIC);
        assert_eq!(&first[36..68], snapshot_hash.as_slice());
        let mut total = u32::from_le_bytes(first[68..72].try_into().unwrap()) as usize;
        let first_cursor_len = u16::from_le_bytes(first[72..74].try_into().unwrap()) as usize;
        assert!(first_cursor_len > 0);
        let mut cursor = first[74..74 + first_cursor_len].to_vec();

        // A concurrent publication changes current, but continuation requests
        // remain pinned to the immutable target selected above.
        env.state
            .vaults
            .set_current_root(vault, &later_hash)
            .unwrap();
        for _ in 0..20 {
            let request = paged_diff_request(
                [0; 32],
                Some(snapshot_hash),
                &cursor,
                200,
                diff_page::MIN_PAGE_BYTES as u32,
            );
            let (status, page) = send_semantic(&env, "POST", &path, &request).await;
            assert_eq!(status, StatusCode::OK.as_u16());
            assert!(page.len() <= diff_page::MIN_PAGE_BYTES);
            assert_eq!(&page[36..68], snapshot_hash.as_slice());
            total += u32::from_le_bytes(page[68..72].try_into().unwrap()) as usize;
            let cursor_len = u16::from_le_bytes(page[72..74].try_into().unwrap()) as usize;
            if cursor_len == 0 {
                cursor.clear();
                break;
            }
            cursor = page[74..74 + cursor_len].to_vec();
        }
        assert!(cursor.is_empty(), "paged diff did not terminate");
        assert_eq!(total, 2_000);
        assert_eq!(env.state.vaults.get_current_root(vault), Some(later_hash));

        let root_path = format!("/api/v1/root/{vault}/{}", hash_to_hex(&snapshot_hash));
        let (root_status, root_bytes) = send_semantic(&env, "GET", &root_path, &[]).await;
        assert_eq!(root_status, StatusCode::OK.as_u16());
        assert_eq!(root_bytes, snapshot.serialize());
    }

    #[tokio::test]
    async fn paged_diff_rejects_cursor_root_substitution_before_tree_work() {
        let env = setup();
        let mut cursor = vec![0u8; 74 + 4];
        cursor[..4].copy_from_slice(b"OBC1");
        cursor[4] = 1;
        cursor[5..37].copy_from_slice(&[1; 32]);
        cursor[37..69].copy_from_slice(&[2; 32]);
        cursor[69] = 1;
        cursor[70..72].copy_from_slice(&4u16.to_le_bytes());
        cursor[72..74].copy_from_slice(&0u16.to_le_bytes());
        cursor[74..].copy_from_slice(b"a.md");
        let request = paged_diff_request(
            [1; 32],
            Some([3; 32]),
            &cursor,
            10,
            diff_page::MIN_PAGE_BYTES as u32,
        );
        let (status, _) =
            send_semantic(&env, "POST", "/api/v1/diff-page/substituted", &request).await;
        assert_eq!(status, StatusCode::BAD_REQUEST.as_u16());
    }

    #[tokio::test]
    async fn bulk_put_check_and_get_preserve_order_mixed_ack_and_hash_integrity() {
        let env = setup();
        let first = b"first bulk object";
        let second = b"second bulk object";
        let first_hash = hash_bytes(first);
        let second_hash = hash_bytes(second);
        let declared_bad_hash = hash_bytes(b"not the supplied bytes");
        let records = [
            UploadRecord {
                kind: ObjectKind::Content,
                flags: 0,
                hash: first_hash,
                plain_len: first.len() as u32,
                bytes: first,
            },
            UploadRecord {
                kind: ObjectKind::Content,
                flags: 0,
                hash: first_hash,
                plain_len: first.len() as u32,
                bytes: first,
            },
            UploadRecord {
                kind: ObjectKind::Content,
                flags: 0,
                hash: declared_bad_hash,
                plain_len: second.len() as u32,
                bytes: second,
            },
            UploadRecord {
                kind: ObjectKind::Content,
                flags: 0,
                hash: second_hash,
                plain_len: second.len() as u32,
                bytes: second,
            },
            UploadRecord {
                kind: ObjectKind::Content,
                flags: 1,
                hash: second_hash,
                plain_len: second.len() as u32,
                bytes: second,
            },
        ];
        let pack = bulk::encode_upload_pack(&records).unwrap();
        let (put_status, ack) = send_semantic(&env, "POST", "/api/v1/bulk/put", &pack).await;
        assert_eq!(put_status, StatusCode::OK.as_u16());
        assert_eq!(&ack[..4], bulk::PACK_ACK_MAGIC);
        assert_eq!(&ack[8..], &[0, 1, 2, 0, 3]);
        assert!(env
            .state
            .storage_writer
            .contains(StorageObjectKind::Content, &first_hash));
        assert!(env
            .state
            .storage_writer
            .contains(StorageObjectKind::Content, &second_hash));
        assert!(!env
            .state
            .storage_writer
            .contains(StorageObjectKind::Content, &declared_bad_hash));
        assert!(!env.state.layout.content_blob_path(&first_hash).exists());
        assert!(!env.state.layout.content_blob_path(&second_hash).exists());
        let storage = env.state.perf.snapshot().storage;
        assert_eq!(storage.pack_appends, 2);
        assert_eq!(storage.fdatasyncs, 1);
        assert_eq!(storage.loose_writes, 0);

        let missing_hash = hash_bytes(b"missing");
        let check = bulk::encode_check_request(
            ObjectKind::Content,
            &[first_hash, missing_hash, second_hash],
        )
        .unwrap();
        let (check_status, check_ack) =
            send_semantic(&env, "POST", "/api/v1/bulk/check", &check).await;
        assert_eq!(check_status, StatusCode::OK.as_u16());
        assert_eq!(&check_ack[..4], bulk::CHECK_ACK_MAGIC);
        assert_eq!(check_ack[8], 0b0000_0010);

        let get = bulk::encode_get_request(
            ObjectKind::Content,
            &[second_hash, first_hash],
            0,
            BULK_REQUEST_BYTES as u32,
        )
        .unwrap();
        let (get_status, download) = send_semantic(&env, "POST", "/api/v1/bulk/get", &get).await;
        assert_eq!(get_status, StatusCode::OK.as_u16());
        assert_eq!(&download[..4], bulk::DOWNLOAD_MAGIC);
        assert_eq!(u32::from_le_bytes(download[8..12].try_into().unwrap()), 2);
        let bitmap_len = bulk::bitmap_bytes(2).unwrap();
        assert_eq!(download[12], 0);
        let returned = bulk::decode_upload_pack(
            &download[DOWNLOAD_HEADER_BYTES + bitmap_len..],
            BULK_OBJECTS,
            BULK_REQUEST_BYTES,
        )
        .unwrap();
        assert_eq!(returned.records.len(), 2);
        assert_eq!(returned.records[0].hash, second_hash);
        assert_eq!(returned.records[0].bytes, second);
        assert_eq!(returned.records[1].hash, first_hash);
        assert_eq!(returned.records[1].bytes, first);
    }

    #[tokio::test]
    async fn bulk_put_accepts_an_advertised_pack_above_axums_default_body_limit() {
        let env = setup();
        let payloads = [
            vec![0x11; 768 * 1024],
            vec![0x22; 768 * 1024],
            vec![0x33; 768 * 1024],
        ];
        let hashes = payloads.each_ref().map(|payload| hash_bytes(payload));
        let records = payloads
            .iter()
            .zip(hashes)
            .map(|(payload, hash)| UploadRecord {
                kind: ObjectKind::Content,
                flags: 0,
                hash,
                plain_len: payload.len() as u32,
                bytes: payload,
            })
            .collect::<Vec<_>>();
        let pack = bulk::encode_upload_pack(&records).unwrap();
        assert!(pack.len() > 2 * 1024 * 1024);
        assert!(pack.len() < BULK_REQUEST_BYTES);

        let (status, ack) = send_semantic(&env, "POST", "/api/v1/bulk/put", &pack).await;

        assert_eq!(status, StatusCode::OK.as_u16());
        assert_eq!(&ack[..4], bulk::PACK_ACK_MAGIC);
        assert_eq!(&ack[8..], &[0, 0, 0]);
    }

    #[tokio::test]
    async fn bulk_download_pages_at_byte_budget_without_repeating_records() {
        let env = setup();
        let first = vec![1u8; 64];
        let second = vec![2u8; 64];
        let hashes = [hash_bytes(&first), hash_bytes(&second)];
        let records = [
            UploadRecord {
                kind: ObjectKind::Content,
                flags: 0,
                hash: hashes[0],
                plain_len: first.len() as u32,
                bytes: &first,
            },
            UploadRecord {
                kind: ObjectKind::Content,
                flags: 0,
                hash: hashes[1],
                plain_len: second.len() as u32,
                bytes: &second,
            },
        ];
        let pack = bulk::encode_upload_pack(&records).unwrap();
        assert_eq!(
            send_semantic(&env, "POST", "/api/v1/bulk/put", &pack)
                .await
                .0,
            StatusCode::OK.as_u16()
        );

        let bitmap_len = bulk::bitmap_bytes(hashes.len()).unwrap();
        let one_record_budget = DOWNLOAD_HEADER_BYTES
            + bitmap_len
            + PACK_HEADER_BYTES
            + RECORD_HEADER_BYTES
            + first.len();
        let first_request =
            bulk::encode_get_request(ObjectKind::Content, &hashes, 0, one_record_budget as u32)
                .unwrap();
        let (_, first_page) = send_semantic(&env, "POST", "/api/v1/bulk/get", &first_request).await;
        assert_eq!(u32::from_le_bytes(first_page[8..12].try_into().unwrap()), 1);
        assert_eq!(first_page[12], 0b0000_0010);
        let first_pack = bulk::decode_upload_pack(
            &first_page[DOWNLOAD_HEADER_BYTES + bitmap_len..],
            BULK_OBJECTS,
            BULK_REQUEST_BYTES,
        )
        .unwrap();
        assert_eq!(first_pack.records.len(), 1);
        assert_eq!(first_pack.records[0].hash, hashes[0]);

        let second_request =
            bulk::encode_get_request(ObjectKind::Content, &hashes, 1, one_record_budget as u32)
                .unwrap();
        let (_, second_page) =
            send_semantic(&env, "POST", "/api/v1/bulk/get", &second_request).await;
        assert_eq!(
            u32::from_le_bytes(second_page[8..12].try_into().unwrap()),
            2
        );
        assert_eq!(second_page[12], 0);
        let second_pack = bulk::decode_upload_pack(
            &second_page[DOWNLOAD_HEADER_BYTES + bitmap_len..],
            BULK_OBJECTS,
            BULK_REQUEST_BYTES,
        )
        .unwrap();
        assert_eq!(second_pack.records.len(), 1);
        assert_eq!(second_pack.records[0].hash, hashes[1]);
    }

    #[tokio::test]
    async fn bulk_pack_can_store_chunks_then_validate_manifest_in_one_request() {
        let env = setup();
        let chunk = b"bulk manifest content";
        let chunk_hash = hash_bytes(chunk);
        let file_hash = chunk_hash;
        let manifest = serde_json::to_vec(&serde_json::json!({
            "file_hash": hash_to_hex(&file_hash),
            "total_size": chunk.len(),
            "chunks": [{
                "hash": hash_to_hex(&chunk_hash),
                "offset": 0,
                "size": chunk.len(),
            }],
        }))
        .unwrap();
        let records = [
            UploadRecord {
                kind: ObjectKind::ContentChunk,
                flags: 0,
                hash: chunk_hash,
                plain_len: chunk.len() as u32,
                bytes: chunk,
            },
            UploadRecord {
                kind: ObjectKind::Manifest,
                flags: 0,
                hash: file_hash,
                plain_len: manifest.len() as u32,
                bytes: &manifest,
            },
        ];
        let pack = bulk::encode_upload_pack(&records).unwrap();
        let (status, ack) = send_semantic(&env, "POST", "/api/v1/bulk/put", &pack).await;
        assert_eq!(status, StatusCode::OK.as_u16());
        assert_eq!(&ack[8..], &[0, 0]);
        assert!(env
            .state
            .storage_writer
            .contains(StorageObjectKind::ContentChunk, &chunk_hash));
        assert!(env
            .state
            .storage_writer
            .contains(StorageObjectKind::Manifest, &file_hash));
        assert!(!env.state.layout.content_chunk_path(&chunk_hash).exists());
        assert!(!env.state.layout.content_manifest_path(&file_hash).exists());
        let storage = env.state.perf.snapshot().storage;
        assert_eq!(storage.pack_appends, 2);
        assert_eq!(storage.fdatasyncs, 1);
        assert_eq!(storage.loose_writes, 0);
    }

    #[tokio::test]
    async fn bulk_pack_retry_is_idempotent_without_another_segment_append() {
        let env = setup();
        let first = b"first idempotent packed object".to_vec();
        let first_hash = hash_bytes(&first);
        let second = b"second idempotent packed object".to_vec();
        let second_hash = hash_bytes(&second);

        let records = [
            UploadRecord {
                kind: ObjectKind::Content,
                flags: 0,
                hash: first_hash,
                plain_len: first.len() as u32,
                bytes: &first,
            },
            UploadRecord {
                kind: ObjectKind::Content,
                flags: 0,
                hash: second_hash,
                plain_len: second.len() as u32,
                bytes: &second,
            },
        ];
        let pack = bulk::encode_upload_pack(&records).unwrap();
        let (status, first_ack) = send_semantic(&env, "POST", "/api/v1/bulk/put", &pack).await;
        assert_eq!(status, StatusCode::OK.as_u16());
        assert_eq!(&first_ack[8..], &[0, 0]);
        let after_first = env.state.perf.snapshot().storage;
        assert_eq!(after_first.pack_appends, 2);
        assert_eq!(after_first.fdatasyncs, 1);

        let (_, retry_ack) = send_semantic(&env, "POST", "/api/v1/bulk/put", &pack).await;
        assert_eq!(&retry_ack[8..], &[1, 1]);
        let after_retry = env.state.perf.snapshot().storage;
        assert_eq!(after_retry.pack_appends, 2);
        assert_eq!(after_retry.fdatasyncs, 1);
        assert_eq!(
            env.state
                .storage_writer
                .read(StorageObjectKind::Content, &first_hash)
                .unwrap(),
            Some(first)
        );
        assert_eq!(
            env.state
                .storage_writer
                .read(StorageObjectKind::Content, &second_hash)
                .unwrap(),
            Some(second)
        );
    }

    #[tokio::test]
    async fn bulk_manifest_and_chunk_retry_are_group_idempotent() {
        let env = setup();
        let chunk = b"manifest waits for durable chunk";
        let chunk_hash = hash_bytes(chunk);
        let file_hash = chunk_hash;
        let manifest = serde_json::to_vec(&serde_json::json!({
            "file_hash": hash_to_hex(&file_hash),
            "total_size": chunk.len(),
            "chunks": [{
                "hash": hash_to_hex(&chunk_hash),
                "offset": 0,
                "size": chunk.len(),
            }],
        }))
        .unwrap();
        let records = [
            UploadRecord {
                kind: ObjectKind::ContentChunk,
                flags: 0,
                hash: chunk_hash,
                plain_len: chunk.len() as u32,
                bytes: chunk,
            },
            UploadRecord {
                kind: ObjectKind::Manifest,
                flags: 0,
                hash: file_hash,
                plain_len: manifest.len() as u32,
                bytes: &manifest,
            },
        ];
        let pack = bulk::encode_upload_pack(&records).unwrap();
        let (_, first_ack) = send_semantic(&env, "POST", "/api/v1/bulk/put", &pack).await;
        assert_eq!(&first_ack[8..], &[0, 0]);
        assert!(stored_manifest_is_usable(
            &env.state.storage_writer,
            &file_hash
        ));

        let (_, retry_ack) = send_semantic(&env, "POST", "/api/v1/bulk/put", &pack).await;
        assert_eq!(&retry_ack[8..], &[1, 1]);
        assert_eq!(env.state.perf.snapshot().storage.fdatasyncs, 1);
        assert!(env
            .state
            .storage_writer
            .contains(StorageObjectKind::ContentChunk, &chunk_hash));
        assert!(stored_manifest_is_usable(
            &env.state.storage_writer,
            &file_hash
        ));
    }

    #[tokio::test]
    async fn durable_revoke_immediately_closes_http_authorization() {
        let env = setup();
        let path = "/api/v1/root/revoked-vault";
        let (wire_body, opened_request) = seal(&env, "GET", path, &[]);
        let device_id = env.state.devices.list().pop().unwrap().device_id;

        env.state.devices.revoke(&device_id).unwrap();
        assert!(env
            .state
            .layout
            .device_dir(&device_id)
            .join("revoked")
            .exists());

        let (wire_status, wire_response) = dispatch_wire(&env, "GET", path, wire_body).await;
        assert_eq!(wire_status, StatusCode::OK);
        let (semantic_status, body) = decrypt_response_for_tests(
            &wire_response,
            &opened_request.key_material,
            opened_request.mode,
            "GET",
            path,
            &opened_request.nonce_req,
        );
        assert_eq!(semantic_status, StatusCode::FORBIDDEN.as_u16());
        assert_eq!(body, br#"{"error":"revoked"}"#);
    }

    /// An envelope encrypted against the wrong server pubkey must 401 (AEAD
    /// decrypt failure), not panic and not leak routing info.
    #[tokio::test]
    async fn wrong_server_key_is_unauthorized() {
        let env = setup();
        use rand::TryRngCore;
        let mut seed = [0u8; 32];
        rand::rngs::OsRng.try_fill_bytes(&mut seed).unwrap();
        let other_priv = StaticSecret::from(seed);
        let other_pub = PublicKey::from(&other_priv);

        let wire_body = encrypt_request_for_tests(
            &env.client_priv,
            &other_pub,
            Some(&env.state.eph.read().unwrap().current),
            &env.bearer,
            env.sequence.fetch_add(1, Ordering::Relaxed),
            "PUT",
            "/api/v1/chunk/aa",
            b"hi",
        );
        let req = HttpRequest::builder()
            .method("POST")
            .uri("/api/v1/chunk/aa")
            .header("X-Obsetync-Method", "PUT")
            .body(Body::from(wire_body))
            .unwrap();

        let router = sync_router(env.state.clone());
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body.len(), 256);
        assert!(body.iter().all(|byte| *byte == 0));
    }

    #[tokio::test]
    async fn exact_same_endpoint_replay_is_rejected_inside_the_envelope() {
        let env = setup();
        let path = "/api/v1/root/replay-vault";
        let (wire_body, opened_request) = seal(&env, "GET", path, &[]);

        let (first_wire_status, first_wire_body) =
            dispatch_wire(&env, "GET", path, wire_body.clone()).await;
        let (first_status, _) = decrypt_response_for_tests(
            &first_wire_body,
            &opened_request.key_material,
            opened_request.mode,
            "GET",
            path,
            &opened_request.nonce_req,
        );
        assert_eq!(first_wire_status, StatusCode::OK);
        assert_eq!(first_status, StatusCode::NOT_FOUND.as_u16());

        let (replay_wire_status, replay_wire_body) =
            dispatch_wire(&env, "GET", path, wire_body).await;
        let (replay_status, replay_body) = decrypt_response_for_tests(
            &replay_wire_body,
            &opened_request.key_material,
            opened_request.mode,
            "GET",
            path,
            &opened_request.nonce_req,
        );
        assert_eq!(replay_wire_status, StatusCode::OK);
        assert_eq!(replay_status, StatusCode::UNAUTHORIZED.as_u16());
        let replay_json: serde_json::Value = serde_json::from_slice(&replay_body).unwrap();
        assert_eq!(replay_json["error"], "replay");
        assert_eq!(replay_json["last_seen_seq"], 4096);
    }

    #[tokio::test]
    async fn bootstrap_is_credential_free_and_bypasses_replay_state() {
        let env = setup();
        let path = secure::BOOTSTRAP_PATH;
        let wire_body = encrypt_request_for_tests(
            &env.client_priv,
            &env.server_pub,
            None,
            &env.bearer,
            999,
            "POST",
            path,
            libcrux_ml_kem::mlkem768::generate_key_pair([13; 64]).pk(),
        );
        let server_private = StaticSecret::from(env.state.server_priv_bytes);
        let opened_request = {
            let eph = env.state.eph.read().unwrap();
            secure::decrypt_request(&wire_body, &server_private, &eph, "POST", path).unwrap()
        };
        assert!(opened_request.bearer_token.is_empty());
        assert_eq!(opened_request.sequence, 0);

        let (wire_status, wire_response) = dispatch_wire(&env, "POST", path, wire_body).await;
        let (semantic_status, body) = decrypt_response_for_tests(
            &wire_response,
            &opened_request.key_material,
            opened_request.mode,
            "POST",
            path,
            &opened_request.nonce_req,
        );
        assert_eq!(wire_status, StatusCode::OK);
        assert_eq!(semantic_status, StatusCode::OK.as_u16());
        let bundle: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(bundle["wire_version"], "0x03");
        use base64::prelude::*;
        for (field, size) in [
            ("mlkem_ct", 1088),
            ("mlkem_ticket", secure::HTTP_TICKET_LEN),
        ] {
            assert_eq!(
                BASE64_STANDARD
                    .decode(bundle[field].as_str().unwrap())
                    .unwrap()
                    .len(),
                size
            );
        }
        assert!(bundle["Es_pub"]
            .as_str()
            .is_some_and(|value| !value.is_empty()));
        assert!(bundle["valid_until"].as_u64().is_some());
        assert_eq!(
            bundle["capabilities"],
            serde_json::json!([
                "bulk-http-v1",
                "ws-data-v1",
                "ws-data-v2",
                "paged-diff-v1",
                "tree-v2",
                "root-outcome-v1",
                "root-cancel-v1"
            ])
        );
        assert_eq!(bundle["limits"]["bulk_request_bytes"], BULK_REQUEST_BYTES);
        let capabilities = bundle["capabilities"].as_array().unwrap();
        assert!(capabilities.iter().any(|value| value == "ws-data-v1"));
        assert!(capabilities.iter().any(|value| value == "ws-data-v2"));
        assert_eq!(bundle["server_incarnation"], env.state.root_incarnation);
    }

    /// /health stays plaintext — must survive without the envelope machinery.
    #[tokio::test]
    async fn health_is_public_and_plaintext() {
        let env = setup();
        let router = sync_router(env.state.clone());
        let req = HttpRequest::builder()
            .method("GET")
            .uri("/health")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec();
        let text = std::str::from_utf8(&body).unwrap();
        assert!(text.contains("\"ok\":true"));
    }
}
