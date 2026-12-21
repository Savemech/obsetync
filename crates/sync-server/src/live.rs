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
}

impl ActivityReport {
    pub fn valid(&self) -> bool {
        valid_plugin_vault_id(&self.vault_id)
            && self.completed <= MAX_SAFE_INT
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
    fn expire_sample(&mut self, watched: bool) {
        if !watched
            || self
                .sample
                .as_ref()
                .is_some_and(|(_, created)| created.elapsed() >= SAMPLE_TTL)
        {
            self.sample = None;
        }
    }

    fn note_vault(&mut self, vault: Option<&str>) {
        if let Some(vault) = vault.filter(|vault| valid_plugin_vault_id(vault)) {
            if self.vault.as_deref() != Some(vault) {
                self.vault = Some(vault.to_owned());
                self.activity = LiveActivity::Check;
                self.channel = None;
                self.last_transfer_ms = 0;
                self.sample = None;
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
        live.client_version = version
            .filter(|version| valid_client_version(version))
            .map(str::to_owned);
        drop(live);
        self.notify_live();
    }

    pub(crate) fn note_activity_sample(&self, id: &str, report: ActivityReport) -> bool {
        let Some(entry) = self.entry(id) else {
            return false;
        };
        if entry.revoked.load(Ordering::Acquire) {
            return false;
        }
        let mut live = entry.live.lock().expect("device live state poisoned");
        let requested = self.activity_requested();
        live.sample = requested.then(|| {
            (
                LiveSample {
                    report,
                    at_ms: now_ms(),
                },
                Instant::now(),
            )
        });
        drop(live);
        if requested {
            self.notify_live();
        }
        requested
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
