//! Process-local observations attached to existing enrolled device entries.
//! No samples or counters are part of the durable device record.
use super::{now_ms, valid_plugin_vault_id, DeviceRegistry, RegistryEntry};
use serde::{Deserialize, Serialize};
use std::sync::{atomic::Ordering, Arc};
use std::time::{Duration, Instant};
use tokio::sync::watch;

const SAMPLE_TTL: Duration = Duration::from_secs(10);
const MAX_SAFE_INT: u64 = 9_007_199_254_740_991;

#[derive(Debug, Clone, Copy, Default)]
pub enum LiveActivity {
    #[default]
    Idle,
    Check,
    Pull,
    Push,
}

impl LiveActivity {
    fn label(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Check => "check",
            Self::Pull => "pull",
            Self::Push => "push",
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum LiveChannel {
    Http,
    Ws,
}

impl LiveChannel {
    fn label(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Ws => "ws",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActivityOperation {
    Pull,
    Push,
    Scan,
    Reconcile,
    Status,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "u64")]
struct SyncCount(u64);

impl TryFrom<u64> for SyncCount {
    type Error = &'static str;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        if value > MAX_SAFE_INT {
            return Err("sync counter exceeds safe integer range");
        }
        Ok(Self(value))
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SyncState {
    Ready,
    Pull,
    Push,
    Verify,
    Scan,
    Reconcile,
    Syncing,
    Queued,
    Saving,
    Attention,
    Error,
    Starting,
    Paused,
    Waiting,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SyncPhase {
    SchedulerWait,
    WsConnect,
    WsCreditWait,
    WsSendQueue,
    WsBufferWait,
    WsAckWait,
    ScanBatch,
    PrepareBatch,
    Enumerate,
    Stat,
    Read,
    Hash,
    Fastcdc,
    Check,
    Encrypt,
    Decrypt,
    Network,
    Upload,
    Download,
    Apply,
    Mkdir,
    Write,
    PullEcho,
    TreeUpdate,
    TreeIndexUpload,
    RootCommit,
    Checkpoint,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SyncReason {
    Memory,
    Input,
    Merge,
    Review,
    Enrollment,
    Recovery,
    LocalCheck,
    Incoming,
    Excluded,
    Root,
    Pull,
    Push,
    Scan,
    Reconcile,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SyncWorkers {
    busy: SyncCount,
    ready: SyncCount,
    limit: SyncCount,
    queued: SyncCount,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum TransferOutcome {
    Success,
    Error,
    Incomplete,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RecentTransfer {
    kind: ActivityOperation,
    outcome: TransferOutcome,
    files: SyncCount,
    age_ms: SyncCount,
}

/// Client observations only. Never accept arbitrary text or a client clock.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SyncStatus {
    state: SyncState,
    recent: Option<RecentTransfer>,
    phase: Option<SyncPhase>,
    phase_count: Option<SyncCount>,
    reason: Option<SyncReason>,
    workers: SyncWorkers,
    read_limit: SyncCount,
    network_limit: SyncCount,
    apply_limit: SyncCount,
    completed: Option<SyncCount>,
    total: Option<SyncCount>,
    eta_ms: Option<SyncCount>,
    quiet_ms: Option<SyncCount>,
    elapsed_ms: Option<SyncCount>,
    bytes: Option<SyncCount>,
    lag_ms: Option<SyncCount>,
    download_ms: Option<SyncCount>,
    write_ms: Option<SyncCount>,
    verify_ms: Option<SyncCount>,
    mkdir_ms: Option<SyncCount>,
    checkpoint_ms: Option<SyncCount>,
    scheduler_wait_ms: Option<SyncCount>,
    queued: Option<SyncCount>,
    deferred: Option<SyncCount>,
    incoming: Option<SyncCount>,
    accepted: Option<SyncCount>,
    published: Option<SyncCount>,
    since_confirm_ms: Option<SyncCount>,
    file_rate: Option<f64>,
    byte_rate: Option<f64>,
}

impl SyncStatus {
    fn valid(&self) -> bool {
        let valid_rate = |rate: f64| (0.0..=MAX_SAFE_INT as f64).contains(&rate);
        self.file_rate.is_none_or(valid_rate)
            && self.byte_rate.is_none_or(valid_rate)
            && self
                .phase_count
                .is_none_or(|n| n.0 > 0 && self.phase.is_some())
            && self.recent.as_ref().is_none_or(|r| {
                matches!(r.kind, ActivityOperation::Push | ActivityOperation::Pull)
                    && r.age_ms.0 < 300_000
                    && self.completed.is_none()
                    && self.phase.is_none()
            })
            && self
                .completed
                .zip(self.total)
                .is_none_or(|(done, total)| done <= total)
            && (!matches!(self.state, SyncState::Ready)
                || (self.queued == Some(SyncCount(0))
                    && self.deferred == Some(SyncCount(0))
                    && self.incoming == Some(SyncCount(0))
                    && self.phase.is_none()
                    && self.reason.is_none()
                    && self.completed.is_none()
                    && self.total.is_none()
                    && self.eta_ms.is_none()))
    }
}

// Serde also accepts positional arrays for structs and {"ready":null} for
// unit variants. The activity protocol uses named fields and string labels.
fn parse_sync<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<Option<Box<SyncStatus>>, D::Error> {
    let Some(value) = Option::<serde_json::Value>::deserialize(input)? else {
        return Ok(None);
    };
    if !value["state"].is_string()
        || !value["workers"].is_object()
        || (!value["recent"].is_null()
            && (!value["recent"]["kind"].is_string() || !value["recent"]["outcome"].is_string()))
        || ["phase", "reason"]
            .into_iter()
            .any(|key| !value[key].is_null() && !value[key].is_string())
    {
        return Err(serde::de::Error::custom("invalid sync status shape"));
    }
    serde_json::from_value(value)
        .map(Some)
        .map_err(serde::de::Error::custom)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivityReport {
    pub vault_id: String,
    pub operation: ActivityOperation,
    pub paths: Vec<String>,
    pub completed: u64,
    pub total: Option<u64>,
    pub bytes: u64,
    #[serde(
        default,
        deserialize_with = "parse_sync",
        skip_serializing_if = "Option::is_none"
    )]
    pub sync: Option<Box<SyncStatus>>,
}

impl ActivityReport {
    pub fn valid(&self) -> bool {
        if !valid_plugin_vault_id(&self.vault_id)
            || !self.sync.as_deref().is_none_or(SyncStatus::valid)
        {
            return false;
        }
        if matches!(self.operation, ActivityOperation::Status) {
            return self.sync.is_some()
                && self.paths.is_empty()
                && self.completed == 0
                && self.total.is_none()
                && self.bytes == 0;
        }
        self.completed <= MAX_SAFE_INT
            && self.bytes <= MAX_SAFE_INT
            && self
                .total
                .is_none_or(|total| total <= MAX_SAFE_INT && total >= self.completed)
            && self.paths.len() <= 5
            && self.paths.iter().all(|path| {
                !path.is_empty()
                    && path.len() <= 2048
                    && !path.chars().any(char::is_control)
                    && !path.contains('\\')
                    && path.as_bytes().get(1) != Some(&b':')
                    && path.split('/').all(|part| !matches!(part, "" | "." | ".."))
            })
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct LiveSample {
    #[serde(flatten)]
    pub report: ActivityReport,
    pub at_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct LiveSync {
    pub at_ms: u64,
    #[serde(flatten)]
    status: Box<SyncStatus>,
}

#[derive(Debug, Clone, Serialize)]
pub struct LiveDevice {
    pub id: String,
    pub name: String,
    pub revoked: bool,
    pub enrolled_at: u64,
    pub last_seen: u64,
    pub client_version: Option<String>,
    pub vault: Option<String>,
    /// Last observed transfer direction, or check/idle if none in this vault context.
    pub activity: &'static str,
    pub last_activity_ms: u64,
    pub last_transfer_ms: u64,
    /// Cumulative successful object operation payload bytes, not ciphertext or ACKs.
    /// A completed handler does not prove that the peer received its response.
    pub pull_bytes: u64,
    pub push_bytes: u64,
    pub realtime: bool,
    pub data_ws: bool,
    /// Carrier of the last observed object transfer (None until a transfer).
    pub channel: Option<&'static str>,
    pub sample: Option<LiveSample>,
    pub sync: Option<LiveSync>,
}

#[derive(Debug, Default)]
pub(super) struct LiveState {
    client_version: Option<String>,
    vault: Option<String>,
    activity: LiveActivity,
    last_activity_ms: u64,
    last_transfer_ms: u64,
    pull_bytes: u64,
    push_bytes: u64,
    realtime: usize,
    data_ws: usize,
    channel: Option<LiveChannel>,
    sample: Option<(LiveSample, Instant)>,
    sync: Option<(LiveSync, Instant)>,
}

fn valid_client_version(value: &str) -> bool {
    if value.len() > 29 {
        return false;
    }
    let parts: Vec<_> = value.split('.').collect();
    parts.len() == 3
        && parts.iter().all(|part| {
            !part.is_empty()
                && part.len() <= 9
                && part.bytes().all(|byte| byte.is_ascii_digit())
                && (part.len() == 1 || !part.starts_with('0'))
        })
}

impl LiveState {
    pub(super) fn expire_sample(&mut self, watched: bool) {
        if !watched
            || self
                .sample
                .as_ref()
                .is_some_and(|(_, created)| created.elapsed() >= SAMPLE_TTL)
        {
            self.sample = None;
        }
        if !watched
            || self
                .sync
                .as_ref()
                .is_some_and(|(_, created)| created.elapsed() >= SAMPLE_TTL)
        {
            self.sync = None;
        }
    }

    fn note_vault(&mut self, vault: Option<&str>) {
        if let Some(vault) = vault.filter(|vault| valid_plugin_vault_id(vault)) {
            if self.vault.as_deref() != Some(vault) {
                self.vault = Some(vault.to_owned());
                if !matches!(self.activity, LiveActivity::Idle) {
                    self.activity = LiveActivity::Check;
                }
                self.channel = None;
                self.last_transfer_ms = 0;
                self.expire_sample(false);
            }
        }
    }
}

/// A session counts only after its authenticated handshake completes.
pub(crate) struct LiveSocket {
    entry: Arc<RegistryEntry>,
    revision: watch::Sender<u64>,
    data: bool,
}

impl Drop for LiveSocket {
    fn drop(&mut self) {
        let mut live = self.entry.live.lock().expect("device live state poisoned");
        let count = if self.data {
            &mut live.data_ws
        } else {
            &mut live.realtime
        };
        *count = count.saturating_sub(1);
        drop(live);
        if self.revision.receiver_count() > 0 {
            self.revision
                .send_modify(|value| *value = value.wrapping_add(1));
        }
    }
}

impl DeviceRegistry {
    pub(super) fn notify_live(&self) {
        if self.activity_requested() {
            self.live_revision
                .send_modify(|value| *value = value.wrapping_add(1));
        }
    }

    pub fn live_changes(&self) -> watch::Receiver<u64> {
        self.live_revision.subscribe()
    }

    pub(crate) fn activity_requested(&self) -> bool {
        self.live_revision.receiver_count() > 0
    }

    // Realtime listeners observe audience changes without becoming viewers.
    pub(crate) fn live_demand(&self) -> watch::Receiver<bool> {
        self.live_demand.subscribe()
    }

    pub(crate) fn refresh_live_demand(&self) {
        self.live_demand.send_if_modified(|previous| {
            let current = self.activity_requested();
            std::mem::replace(previous, current) != current
        });
    }

    pub(crate) fn prune_live_samples(&self) {
        if let Ok(entries) = self.maps.read() {
            for entry in entries.by_id.values() {
                if let Ok(mut live) = entry.live.lock() {
                    live.expire_sample(
                        self.activity_requested() && !entry.revoked.load(Ordering::Acquire),
                    );
                }
            }
        }
    }

    pub fn live_snapshot(&self) -> Vec<LiveDevice> {
        let entries = self.maps.read().expect("device registry poisoned");
        let show_sample = self.activity_requested();
        let mut devices: Vec<_> = entries
            .by_id
            .values()
            .map(|entry| {
                let mut live = entry.live.lock().expect("device live state poisoned");
                let revoked = entry.revoked.load(Ordering::Acquire);
                live.expire_sample(show_sample && !revoked);
                LiveDevice {
                    id: entry.device_id.clone(),
                    name: entry.name.clone(),
                    revoked,
                    enrolled_at: entry.enrolled_at,
                    last_seen: entry
                        .last_seen
                        .load(Ordering::Acquire)
                        .max(live.last_activity_ms),
                    client_version: live.client_version.clone(),
                    vault: live.vault.clone(),
                    activity: live.activity.label(),
                    last_activity_ms: live.last_activity_ms,
                    last_transfer_ms: live.last_transfer_ms,
                    pull_bytes: live.pull_bytes,
                    push_bytes: live.push_bytes,
                    realtime: !revoked && live.realtime > 0,
                    data_ws: !revoked && live.data_ws > 0,
                    channel: live.channel.map(LiveChannel::label),
                    sample: live.sample.as_ref().map(|(sample, _)| sample.clone()),
                    sync: live.sync.as_ref().map(|(sync, _)| sync.clone()),
                }
            })
            .collect();
        drop(entries);
        devices.sort_by(|a, b| b.last_seen.cmp(&a.last_seen).then_with(|| a.id.cmp(&b.id)));
        devices
    }

    pub(crate) fn note_live(
        &self,
        id: &str,
        activity: LiveActivity,
        channel: LiveChannel,
        bytes: usize,
        vault: Option<&str>,
    ) {
        let Some(entry) = self.entry(id) else { return };
        if entry.revoked.load(Ordering::Acquire) {
            return;
        }
        let now = now_ms();
        let mut live = entry.live.lock().expect("device live state poisoned");
        live.note_vault(vault);
        live.last_activity_ms = live.last_activity_ms.max(now);
        match activity {
            LiveActivity::Pull | LiveActivity::Push => {
                if matches!(
                    live.sync.as_ref().map(|(s, _)| s.status.state),
                    Some(SyncState::Ready)
                ) {
                    live.sync = None;
                }
                live.activity = activity;
                live.channel = Some(channel);
                live.last_transfer_ms = live.last_transfer_ms.max(now);
                let counter = if matches!(activity, LiveActivity::Pull) {
                    &mut live.pull_bytes
                } else {
                    &mut live.push_bytes
                };
                *counter = counter.saturating_add(bytes as u64);
            }
            LiveActivity::Check if matches!(live.activity, LiveActivity::Idle) => {
                live.activity = LiveActivity::Check
            }
            _ => {}
        }
        drop(live);
        self.notify_live();
    }

    pub(crate) fn note_live_version(&self, id: &str, version: Option<&str>, vault: Option<&str>) {
        let Some(entry) = self.entry(id) else { return };
        if entry.revoked.load(Ordering::Acquire) {
            return;
        }
        let mut live = entry.live.lock().expect("device live state poisoned");
        live.note_vault(vault);
        let version = version.filter(|version| valid_client_version(version));
        if live.client_version.as_deref() != version {
            live.expire_sample(false);
            live.client_version = version.map(str::to_owned);
        }
        drop(live);
        self.notify_live();
    }

    pub(crate) fn note_activity_sample(&self, id: &str, mut report: ActivityReport) -> bool {
        let Some(entry) = self.entry(id) else {
            return false;
        };
        let mut live = entry.live.lock().expect("device live state poisoned");
        if entry.revoked.load(Ordering::Acquire) || !self.activity_requested() {
            live.expire_sample(false);
            return false;
        }
        live.note_vault(Some(&report.vault_id));
        live.expire_sample(true);
        let at_ms = now_ms();
        let created = Instant::now();
        // A legacy transfer supersedes any previous status. Heartbeats never
        // refresh the independent expiry of the last transfer's file names.
        live.sync = report
            .sync
            .take()
            .map(|status| (LiveSync { at_ms, status }, created));
        if !matches!(report.operation, ActivityOperation::Status) {
            live.sample = Some((LiveSample { report, at_ms }, created));
        }
        drop(live);
        self.notify_live();
        true
    }

    pub(crate) fn live_socket(&self, id: &str, data: bool) -> Option<LiveSocket> {
        let entry = self.entry(id)?;
        if entry.revoked.load(Ordering::Acquire) {
            return None;
        }
        let mut live = entry.live.lock().expect("device live state poisoned");
        let count = if data {
            &mut live.data_ws
        } else {
            &mut live.realtime
        };
        *count = count.saturating_add(1);
        drop(live);
        self.notify_live();
        Some(LiveSocket {
            entry,
            revision: self.live_revision.clone(),
            data,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn ready_report() -> Value {
        json!({
            "vault_id":"vault", "operation":"status", "paths":[], "completed":0, "total":null, "bytes":0,
            "sync":{
                "state":"ready", "queued":0, "deferred":0, "incoming":0,
                "completed":null, "total":null, "phase":null, "reason":null,
                "workers":{"busy":0,"ready":0,"limit":0,"queued":0},
                "read_limit":1,"network_limit":2,"apply_limit":1
            }
        })
    }

    fn valid_report(value: Value) -> bool {
        serde_json::from_value::<ActivityReport>(value).is_ok_and(|report| report.valid())
    }

    #[test]
    fn status_requires_empty_transfer_and_consistent_ready_counters() {
        assert!(valid_report(ready_report()));
        let mut recent = ready_report();
        recent["sync"]["recent"] =
            json!({"kind":"pull","outcome":"success","files":12,"age_ms":10});
        assert!(valid_report(recent.clone()));
        for (field, invalid) in [
            ("kind", json!("status")),
            ("outcome", json!("private text")),
            ("age_ms", json!(300_000)),
            ("path", json!("private.md")),
        ] {
            let mut value = recent.clone();
            value["sync"]["recent"][field] = invalid;
            assert!(!valid_report(value));
        }
        for field in ["sync", "completed", "paths", "bytes"] {
            let mut value = ready_report();
            value.as_object_mut().unwrap().remove(field);
            assert!(!valid_report(value), "missing {field}");
        }
        for (field, invalid) in [
            ("sync", Value::Null),
            ("paths", json!(["note.md"])),
            ("total", json!(0)),
            ("bytes", json!(1)),
            ("completed", json!(1)),
        ] {
            let mut value = ready_report();
            value[field] = invalid;
            assert!(!valid_report(value), "unexpected {field}");
        }
        for field in [
            "queued",
            "deferred",
            "incoming",
            "state",
            "workers",
            "read_limit",
            "network_limit",
            "apply_limit",
        ] {
            let mut value = ready_report();
            value["sync"].as_object_mut().unwrap().remove(field);
            assert!(!valid_report(value), "missing sync.{field}");
        }
        for (field, invalid) in [
            ("queued", json!(1)),
            ("deferred", json!(1)),
            ("incoming", json!(1)),
            ("completed", json!(0)),
            ("total", json!(0)),
            ("eta_ms", json!(0)),
            ("phase", json!("read")),
            ("phase_count", json!(1)),
            ("reason", json!("recovery")),
        ] {
            let mut value = ready_report();
            value["sync"][field] = invalid;
            assert!(!valid_report(value), "inconsistent ready {field}");
        }
    }

    #[test]
    fn sync_accepts_only_bounded_aggregates_and_known_labels() {
        let mut value = ready_report();
        let sync = &mut value["sync"];
        sync["state"] = json!("pull");
        sync["phase"] = json!("ws_ack_wait");
        sync["reason"] = json!("local_check");
        sync["completed"] = json!(4);
        sync["total"] = json!(5);
        sync["bytes"] = json!(MAX_SAFE_INT);
        sync["file_rate"] = json!(0.25);
        sync["byte_rate"] = json!(128.5);
        // Retiring workers may still be busy after a profile change.
        sync["workers"]["busy"] = json!(2);
        assert!(valid_report(value.clone()));
        for (field, invalid) in [
            ("state", json!("finished")),
            ("state", json!({"pull":null})),
            ("workers", json!([0, 0, 0, 0])),
            ("phase", json!("example.md")),
            ("phase", json!({"hash":null})),
            ("reason", json!({"local_check":null})),
            ("reason", json!("network failed")),
            ("at_ms", json!(42)),
            ("error", json!("text")),
            ("paths", json!(["example.md"])),
            ("completed", json!(6)),
            ("eta_ms", json!(-1)),
            ("lag_ms", json!(0.5)),
            ("bytes", json!(MAX_SAFE_INT + 1)),
            ("apply_limit", json!(MAX_SAFE_INT + 1)),
            ("file_rate", json!(-1.5)),
            ("byte_rate", json!(1e90)),
            ("byte_rate", json!("NaN")),
        ] {
            let mut malformed = value.clone();
            malformed["sync"][field] = invalid;
            assert!(!valid_report(malformed), "accepted sync.{field}");
        }
        for field in ["busy", "ready", "limit", "queued"] {
            let mut malformed = value.clone();
            malformed["sync"]["workers"]
                .as_object_mut()
                .unwrap()
                .remove(field);
            assert!(!valid_report(malformed), "missing workers.{field}");
            let mut malformed = value.clone();
            malformed["sync"]["workers"][field] = json!(MAX_SAFE_INT + 1);
            assert!(!valid_report(malformed), "unsafe workers.{field}");
        }
        value["sync"]["workers"]["path"] = json!("example.md");
        assert!(!valid_report(value));
    }

    #[test]
    fn status_does_not_refresh_paths_and_expires_with_its_audience_or_scope() {
        let directory = tempfile::tempdir().unwrap();
        let layout = crate::storage::StorageLayout::new(directory.path());
        layout.init_directories().unwrap();
        let registry = DeviceRegistry::load(layout).unwrap();
        let id = "test-device";
        registry.register(id, "Phone", &"ab".repeat(32)).unwrap();
        let entry = registry.entry(id).unwrap();
        let ready: ActivityReport = serde_json::from_value(ready_report()).unwrap();
        assert!(!registry.note_activity_sample(id, ready.clone()));
        let first = registry.live_changes();
        let second = registry.live_changes();
        let snapshot = || serde_json::to_value(&registry.live_snapshot()[0]).unwrap();
        assert!(snapshot()["sync"].is_null());
        registry.note_live_version(id, Some("2.0.1"), Some("vault"));
        let legacy: ActivityReport = serde_json::from_value(json!({
            "vault_id":"vault", "operation":"pull", "paths":["note.md"], "completed":1, "bytes":42
        }))
        .unwrap();
        assert!(legacy.valid());
        let mut transfer = legacy.clone();
        transfer.sync = ready.sync.clone();
        transfer.sync.as_mut().unwrap().state = SyncState::Verify;
        transfer.sync.as_mut().unwrap().completed = Some(SyncCount(4));
        transfer.sync.as_mut().unwrap().total = Some(SyncCount(7));
        assert!(transfer.valid());
        assert!(registry.note_activity_sample(id, transfer.clone()));
        let first_report = snapshot();
        assert_eq!(first_report["sync"]["state"], "verify");
        assert_eq!(first_report["sync"]["completed"], 4);
        assert_eq!(first_report["sample"]["completed"], 1);
        assert!(first_report["sample"].get("sync").is_none());
        assert_eq!(
            first_report["sync"]["at_ms"],
            first_report["sample"]["at_ms"]
        );
        assert!(first_report["sync"]["at_ms"].as_u64().unwrap() > 0);
        let age = Instant::now() - Duration::from_secs(2);
        entry.live.lock().unwrap().sample.as_mut().unwrap().1 = age;
        assert!(registry.note_activity_sample(id, ready.clone()));
        let updated = snapshot();
        assert_eq!(updated["sample"], first_report["sample"]);
        assert_eq!(updated["sync"]["state"], "ready");
        assert_eq!(entry.live.lock().unwrap().sample.as_ref().unwrap().1, age);
        entry.live.lock().unwrap().sample.as_mut().unwrap().1 = Instant::now() - SAMPLE_TTL;
        assert!(snapshot()["sample"].is_null());
        assert_eq!(snapshot()["sync"]["state"], "ready");
        entry.live.lock().unwrap().sync.as_mut().unwrap().1 = Instant::now() - SAMPLE_TTL;
        assert!(snapshot()["sync"].is_null());

        assert!(registry.note_activity_sample(id, ready.clone()));
        assert!(registry.note_activity_sample(id, legacy));
        assert!(snapshot()["sync"].is_null());
        assert!(registry.note_activity_sample(id, ready.clone()));
        registry.note_live(id, LiveActivity::Pull, LiveChannel::Ws, 12, Some("vault"));
        assert!(snapshot()["sync"].is_null());
        assert!(registry.note_activity_sample(id, ready.clone()));
        registry.note_live_version(id, Some("2.0.1"), Some("vault"));
        assert_eq!(snapshot()["sync"]["state"], "ready");
        registry.note_live_version(id, Some("2.0.2"), Some("vault"));
        assert!(snapshot()["sync"].is_null());
        assert!(registry.note_activity_sample(id, transfer.clone()));
        let mut other = ready.clone();
        other.vault_id = "other".into();
        assert!(registry.note_activity_sample(id, other));
        assert!(snapshot()["sample"].is_null());
        assert_eq!(snapshot()["vault"], "other");
        registry.note_live(id, LiveActivity::Check, LiveChannel::Http, 0, Some("vault"));
        assert!(snapshot()["sync"].is_null());
        assert!(registry.note_activity_sample(id, ready.clone()));
        drop(first);
        registry.prune_live_samples();
        assert_eq!(snapshot()["sync"]["state"], "ready");
        drop(second);
        registry.prune_live_samples();
        let _next = registry.live_changes();
        assert!(snapshot()["sync"].is_null());
        assert!(registry.note_activity_sample(id, transfer));
        registry.revoke(id).unwrap();
        assert!(entry.live.lock().unwrap().sync.is_none());
        assert!(entry.live.lock().unwrap().sample.is_none());
        assert!(!registry.note_activity_sample(id, ready));
        assert!(snapshot()["sync"].is_null());
    }

    #[test]
    fn observations_are_bounded_and_do_not_serialize_credentials() {
        let directory = tempfile::tempdir().unwrap();
        let layout = crate::storage::StorageLayout::new(directory.path());
        layout.init_directories().unwrap();
        let registry = DeviceRegistry::load(layout).unwrap();
        let mut changes = registry.live_changes();
        registry
            .register("test-device", "Phone", &"ab".repeat(32))
            .unwrap();
        let persisted = registry.get("test-device").unwrap();
        assert!(changes.has_changed().unwrap());
        changes.borrow_and_update();
        registry.note_live_version("test-device", Some("2.0.1"), Some("vault"));
        registry.note_live(
            "test-device",
            LiveActivity::Pull,
            LiveChannel::Http,
            12,
            None,
        );
        registry.note_live(
            "test-device",
            LiveActivity::Check,
            LiveChannel::Http,
            0,
            Some("vault"),
        );
        let device = registry.live_snapshot().remove(0);
        assert_eq!(device.activity, "pull");
        assert_eq!(device.channel, Some("http"));
        assert_eq!(device.pull_bytes, 12);
        assert_eq!(device.client_version.as_deref(), Some("2.0.1"));
        assert_eq!(device.enrolled_at, persisted.enrolled_at);
        assert!(device.last_transfer_ms > 0);
        let serialized = serde_json::to_string(&device).unwrap();
        assert!(!serialized.contains("bearer") && !serialized.contains(&"ab".repeat(32)));
        let first = registry.live_socket("test-device", false).unwrap();
        let second = registry.live_socket("test-device", false).unwrap();
        let data = registry.live_socket("test-device", true).unwrap();
        drop(first);
        assert!(registry.live_snapshot()[0].realtime && registry.live_snapshot()[0].data_ws);
        drop(second);
        drop(data);
        assert!(!registry.live_snapshot()[0].realtime && !registry.live_snapshot()[0].data_ws);
        registry.note_live_version("test-device", Some("2.0.1-token"), None);
        assert!(registry.live_snapshot()[0].client_version.is_none());
        registry.note_live("test-device", LiveActivity::Push, LiveChannel::Ws, 3, None);
        assert_eq!(registry.live_snapshot()[0].push_bytes, 3);
        assert_eq!(
            registry.get("test-device").unwrap().last_seen,
            persisted.last_seen
        );
        assert_eq!(
            registry.flush_last_seen(true).unwrap(),
            0,
            "live-only observations dirtied the durable last_seen record"
        );

        let report = ActivityReport {
            vault_id: "vault".into(),
            operation: ActivityOperation::Pull,
            paths: vec!["notes/one.md".into()],
            completed: 1,
            total: Some(2),
            bytes: 42,
            sync: None,
        };
        assert!(report.valid());
        assert!(registry.note_activity_sample("test-device", report.clone()));
        assert!(registry.live_snapshot()[0].sample.is_some());
        let entry = registry.entry("test-device").unwrap();
        entry.live.lock().unwrap().sample.as_mut().unwrap().1 = Instant::now() - SAMPLE_TTL;
        assert!(registry.live_snapshot()[0].sample.is_none());
        drop(changes);
        assert!(!registry.note_activity_sample("test-device", report));
        assert!(registry.live_snapshot()[0].sample.is_none());
    }
}
