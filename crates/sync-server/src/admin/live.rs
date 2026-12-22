//! Pull-driven admin SSE. No producer task, per-viewer queue or polling loop.
//! The HTTP body owns the watch receiver and admission permit.

use crate::{build_identity, devices::LiveDevice, state::SharedState};
use axum::{
    body::{Body, Bytes},
    extract::State,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, MethodRouter},
};
use futures_util::stream;
use std::{
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    sync::{watch, OwnedSemaphorePermit, Semaphore},
    time::{sleep_until, timeout, Instant},
};

const MAX_VIEWERS: usize = 8;
const UPDATE_GAP: Duration = Duration::from_secs(1);
const KEEP_ALIVE: Duration = Duration::from_secs(20);

#[derive(serde::Serialize)]
struct Snapshot {
    now_ms: u64,
    uptime_ms: u64,
    version: &'static str,
    commit: &'static str,
    wire: u8,
    devices: Vec<LiveDevice>,
}

struct Frame {
    revision: u64,
    created: Instant,
    bytes: Bytes,
}

struct Feed {
    state: SharedState,
    slots: Arc<Semaphore>,
    latest: tokio::sync::Mutex<Option<Frame>>,
}

impl Drop for Feed {
    fn drop(&mut self) {
        self.state.devices.refresh_live_demand();
        self.state.devices.prune_live_samples();
    }
}

pub(super) fn route() -> MethodRouter<SharedState> {
    // Drop even the last serialized device list when the final viewer leaves.
    let active = Arc::new(Mutex::new(Weak::<Feed>::new()));
    get(move |State(state): State<SharedState>| async move {
        let mut current = active.lock().expect("admin live feed poisoned");
        let feed = current.upgrade().unwrap_or_else(|| {
            let feed = Arc::new(Feed {
                state,
                slots: Arc::new(Semaphore::new(MAX_VIEWERS)),
                latest: tokio::sync::Mutex::new(None),
            });
            *current = Arc::downgrade(&feed);
            feed
        });
        drop(current);
        feed.subscribe()
    })
}

impl Feed {
    fn subscribe(self: Arc<Self>) -> Response {
        let Ok(permit) = self.slots.clone().try_acquire_owned() else {
            return (
                StatusCode::TOO_MANY_REQUESTS,
                [
                    (header::RETRY_AFTER, "5"),
                    (header::CACHE_CONTROL, "no-store"),
                ],
            )
                .into_response();
        };
        let changes = self.state.devices.live_changes();
        self.state.devices.refresh_live_demand();
        let viewer = Viewer {
            changes,
            feed: self,
            last_update: None,
            _permit: permit,
        };
        (
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-store"),
                (header::HeaderName::from_static("x-accel-buffering"), "no"),
            ],
            Body::from_stream(stream::unfold(viewer, Viewer::next)),
        )
            .into_response()
    }

    async fn frame(&self, changes: &mut watch::Receiver<u64>) -> serde_json::Result<Bytes> {
        // Only viewers share this mutex. Release the watch borrow before
        // touching the registry so a publisher never waits for serialization.
        let mut latest = self.latest.lock().await;
        let revision = *changes.borrow_and_update();
        if let Some(frame) = latest.as_ref() {
            if frame.revision == revision && frame.created.elapsed() < UPDATE_GAP {
                return Ok(frame.bytes.clone());
            }
        }
        let build = build_identity::current();
        let data = Snapshot {
            now_ms: super::admin_unix_time_ms(),
            uptime_ms: self.state.started_at.elapsed().as_millis() as u64,
            version: build.semver,
            commit: build.git_commit,
            wire: build.protocol.secure_transport_wire,
            devices: self.state.devices.live_snapshot(),
        };
        // Compact JSON escapes line breaks inside device names. Write directly
        // into one SSE message buffer and share immutable bytes across viewers.
        let mut output =
            Vec::with_capacity(latest.as_ref().map_or(1024, |frame| frame.bytes.len()));
        output.extend_from_slice(b"data: ");
        serde_json::to_writer(&mut output, &data)?;
        output.extend_from_slice(b"\n\n");
        let bytes = Bytes::from(output);
        *latest = Some(Frame {
            revision,
            created: Instant::now(),
            bytes: bytes.clone(),
        });
        Ok(bytes)
    }
}

struct Viewer {
    // Drop the subscription before the final feed owner clears recent paths.
    changes: watch::Receiver<u64>,
    feed: Arc<Feed>,
    last_update: Option<Instant>,
    _permit: OwnedSemaphorePermit,
}

impl Viewer {
    async fn next(mut self) -> Option<(serde_json::Result<Bytes>, Self)> {
        if let Some(last) = self.last_update {
            match timeout(KEEP_ALIVE, self.changes.changed()).await {
                Ok(Ok(())) => {
                    // Start a timer only for an actual burst of changes.
                    let deadline = last + UPDATE_GAP;
                    if Instant::now() < deadline {
                        sleep_until(deadline).await;
                    }
                }
                Ok(Err(_)) => return None,
                // Comments keep a quiet proxy connection alive without
                // rebuilding JSON or triggering a browser message event.
                Err(_) => {
                    // Reuse the keepalive to discard a quiet feed's stale data once.
                    let mut latest = self.feed.latest.lock().await;
                    if latest
                        .as_ref()
                        .is_some_and(|frame| frame.created.elapsed() >= KEEP_ALIVE)
                    {
                        *latest = None;
                        self.feed.state.devices.prune_live_samples();
                    }
                    drop(latest);
                    return Some((Ok(Bytes::from_static(b":\n\n")), self));
                }
            }
        }
        let frame = self.feed.frame(&mut self.changes).await;
        self.last_update = Some(Instant::now());
        Some((frame, self))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{http::Request, Router};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    fn fixture() -> (tempfile::TempDir, SharedState, Router) {
        let dir = tempfile::tempdir().unwrap();
        let layout = crate::storage::StorageLayout::new(dir.path());
        layout.init_directories().unwrap();
        crate::box_key::init_box_keypair(&layout).unwrap();
        let config = crate::config::ServerConfig::new(dir.path().to_owned());
        let state = Arc::new(crate::state::AppState::new(config));
        let app = crate::admin::admin_router(state.clone());
        (dir, state, app)
    }

    async fn connect(app: &Router) -> Response {
        let request = Request::get("/admin/api/live").body(Body::empty()).unwrap();
        app.clone().oneshot(request).await.unwrap()
    }

    async fn read(body: &mut Body) -> Bytes {
        timeout(Duration::from_secs(3), body.frame())
            .await
            .expect("missing live message")
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap()
    }

    fn message(frame: &[u8]) -> serde_json::Value {
        let json = frame
            .strip_prefix(b"data: ")
            .unwrap()
            .strip_suffix(b"\n\n")
            .unwrap();
        assert!(!json.contains(&b'\n'));
        serde_json::from_slice(json).unwrap()
    }

    #[tokio::test]
    async fn rejected_admin_requests_never_subscribe() {
        use crate::admin_access::{protect, AdminAccess};
        use axum::extract::ConnectInfo;
        use std::net::SocketAddr;

        let (dir, state, app) = fixture();
        let policy = AdminAccess::new(
            "0.0.0.0".parse().unwrap(),
            true,
            Some("http://sync-home:27183".into()),
            Some("192.168.10.8".parse().unwrap()),
            Some("192.168.10.0/24".parse().unwrap()),
            dir.path(),
        )
        .unwrap();
        let app = app.layer(axum::middleware::from_fn_with_state(policy, protect));
        for (peer, expected) in [
            ("192.168.11.4:7777", StatusCode::FORBIDDEN),
            ("192.168.10.4:7777", StatusCode::OK),
        ] {
            let request = Request::get("/admin/api/live")
                .header("host", "sync-home:27183")
                .header("x-forwarded-for", "192.168.10.4")
                .extension(ConnectInfo(peer.parse::<SocketAddr>().unwrap()))
                .body(Body::empty())
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), expected);
            assert_eq!(
                state.devices.activity_requested(),
                expected == StatusCode::OK
            );
            drop(response);
            assert!(!state.devices.activity_requested());
        }
    }

    #[tokio::test]
    async fn first_frame_is_shared_and_contains_build_metadata_and_safe_devices() {
        let (_dir, state, app) = fixture();
        let token = "b".repeat(64);
        state.devices.register("mobile", "Tablet", &token).unwrap();
        let first = connect(&app).await;
        assert_eq!(first.status(), StatusCode::OK);
        assert_eq!(first.headers()[header::CONTENT_TYPE], "text/event-stream");
        assert_eq!(first.headers()[header::CACHE_CONTROL], "no-store");
        assert_eq!(first.headers()["x-accel-buffering"], "no");
        let mut a = first.into_body();
        let mut b = connect(&app).await.into_body();
        let (first, shared) = tokio::join!(read(&mut a), read(&mut b));
        assert_eq!(first.as_ptr(), shared.as_ptr());
        let parsed = message(&first);
        assert_eq!(parsed["version"], build_identity::SEMVER);
        assert_eq!(parsed["commit"], build_identity::GIT_COMMIT);
        assert_eq!(parsed["wire"], crate::secure::WIRE_VERSION);
        assert!(parsed["now_ms"].as_u64().unwrap() > 0);
        assert!(parsed["uptime_ms"].is_u64());
        assert_eq!(parsed["devices"][0]["name"], "Tablet");
        let text = std::str::from_utf8(&first).unwrap();
        assert!(!text.contains("bearer_token"));
        assert!(!text.contains(&token));
    }

    #[tokio::test]
    async fn a_new_audience_does_not_inherit_the_last_viewers_paths() {
        let (_dir, state, app) = fixture();
        state
            .devices
            .register("mobile", "Tablet", &"b".repeat(64))
            .unwrap();
        let first = connect(&app).await;
        let second = connect(&app).await;
        let report = serde_json::from_value(serde_json::json!({
            "operation":"pull", "vault_id":"vault", "paths":["note.md"], "completed":1, "bytes":5
        }))
        .unwrap();
        assert!(state.devices.note_activity_sample("mobile", report));
        drop(first);
        assert!(state.devices.live_snapshot()[0].sample.is_some());
        drop(second);
        let mut next = connect(&app).await.into_body();
        assert!(message(&read(&mut next).await)["devices"][0]["sample"].is_null());
    }

    #[tokio::test]
    async fn slow_viewer_receives_one_current_snapshot_after_a_burst() {
        let (_dir, state, app) = fixture();
        let mut body = connect(&app).await.into_body();
        let start = Instant::now();
        assert_eq!(
            message(&read(&mut body).await)["devices"],
            serde_json::json!([])
        );
        state
            .devices
            .register("tablet", "Tablet", &"a".repeat(64))
            .unwrap();
        state
            .devices
            .register("desktop", "Desktop", &"b".repeat(64))
            .unwrap();
        state.devices.revoke("tablet").unwrap();
        let fresh = message(&read(&mut body).await);
        assert!(start.elapsed() >= UPDATE_GAP);
        let devices = fresh["devices"].as_array().unwrap();
        assert_eq!(devices.len(), 2);
        assert!(devices
            .iter()
            .any(|d| d["name"] == "Tablet" && d["revoked"] == true));
        assert!(timeout(Duration::from_millis(40), body.frame())
            .await
            .is_err());
        drop(body);
        assert!(!state.devices.activity_requested());
    }

    #[tokio::test]
    async fn dropping_unpolled_responses_releases_viewer_capacity_and_subscriptions() {
        let (_dir, state, app) = fixture();
        let mut demand = state.devices.live_demand();
        assert!(!*demand.borrow_and_update());
        assert!(!state.devices.activity_requested());
        let mut responses = Vec::new();
        for _ in 0..MAX_VIEWERS {
            let response = connect(&app).await;
            assert_eq!(response.status(), StatusCode::OK);
            responses.push(response);
        }
        assert!(demand.has_changed().unwrap());
        assert!(*demand.borrow_and_update());
        assert!(state.devices.activity_requested());
        let busy = connect(&app).await;
        assert_eq!(busy.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(busy.headers()[header::RETRY_AFTER], "5");
        drop(responses.pop());
        assert_eq!(connect(&app).await.status(), StatusCode::OK);
        assert!(!demand.has_changed().unwrap());
        drop(responses);
        assert!(!state.devices.activity_requested());
        assert!(demand.has_changed().unwrap());
        assert!(!*demand.borrow_and_update());
    }
}
