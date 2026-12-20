//! Pre-commit guard for `put_root`.
//!
//! Incident 2026-07-13: a device with a stale in-memory Merkle tree but a
//! freshly-polled "current" root pushed `parent == current`, so the server
//! fast-forwarded wholesale onto a 2-day-old tree and reverted the fleet.
//! The claimed parent is self-asserted and cannot be trusted as proof that
//! the pusher's tree actually descends from it — so before committing ANY
//! new current root (fast-forward *or* merge result) we scan its content
//! against the root it replaces and refuse commits that look like mass
//! reverts:
//!
//! * `mtime_regression` — files whose content changes *backwards in time*
//!   (candidate hash differs AND candidate mtime is older). Legitimate work
//!   (edits, renames, folder moves, bulk AI rewrites) moves mtimes forward;
//!   a stale tree drags thousands of them backwards. Primary signal, very
//!   low false-positive rate.
//! * `blast_radius` — deletions + content changes exceeding a fraction of
//!   the vault. Secondary, catches stale trees whose files carry no mtimes.
//!
//! Device clocks are NOT trusted to agree: entry mtimes are stamped by
//! whichever device pushed the file, and fleets legitimately run with
//! hours of skew (no NTP, wrong RTC). A content change only counts as a
//! regression when it moves mtime backwards by MORE than the skew
//! allowance — far enough that no honest clock disagreement explains it.
//! The incident regressions were ~48h; the default allowance is 12h.
//!
//! Tunables (env, read once):
//!   OBSETYNC_GUARD                enforce | warn | off   (default: warn — scan
//!                                 + log but don't block; recover via rollback)
//!   OBSETYNC_GUARD_MTIME_K        max backwards-content files   (default: 25)
//!   OBSETYNC_GUARD_MTIME_SKEW_MS  clock-skew allowance before a backwards
//!                                 mtime counts (default: 43_200_000 = 12h)
//!   OBSETYNC_GUARD_BLAST_PCT      max (deletes+changes)% of vault (default: 25)
//!   OBSETYNC_GUARD_BLAST_MIN      blast floor in files, so small vaults aren't
//!                                 throttled by the percentage (default: 200)

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::storage_writer::StorageWriter;
use sync_core::chunk::RootNode;
use sync_core::hash::FileHash;
use sync_core::store::ChunkStore;
use sync_core::tree::load_all_entries;
use sync_core::versioned_root::VersionedRoot;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GuardMode {
    Enforce,
    Warn,
    Off,
}

#[derive(Debug, Clone, Copy)]
pub struct GuardConfig {
    pub mode: GuardMode,
    pub mtime_regression_max: usize,
    /// How far backwards an mtime may move before it counts as a
    /// regression. Absorbs honest inter-device clock skew.
    pub mtime_skew_ms: u64,
    pub blast_pct: u64,
    pub blast_min: u64,
}

impl GuardConfig {
    fn from_env() -> Self {
        // Default WARN: the tripwire still SCANS and logs a loud line for a
        // mass deletion/revert, but does NOT block. The honest-parent client
        // fix (1.4.0) prevents the incident class at the source, and every root
        // is kept forever (COW) so a bad push is a one-click GUI rollback —
        // blocking legitimate bulk cleanups was more friction than value. Set
        // OBSETYNC_GUARD=enforce to block again, or =off to silence the scan.
        let mode = match std::env::var("OBSETYNC_GUARD").as_deref() {
            Ok("off") => GuardMode::Off,
            Ok("enforce") => GuardMode::Enforce,
            _ => GuardMode::Warn,
        };
        let parse = |key: &str, default: u64| -> u64 {
            std::env::var(key)
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(default)
        };
        Self {
            mode,
            mtime_regression_max: parse("OBSETYNC_GUARD_MTIME_K", 25) as usize,
            mtime_skew_ms: parse("OBSETYNC_GUARD_MTIME_SKEW_MS", 43_200_000),
            blast_pct: parse("OBSETYNC_GUARD_BLAST_PCT", 25),
            blast_min: parse("OBSETYNC_GUARD_BLAST_MIN", 200),
        }
    }
}

pub fn config() -> &'static GuardConfig {
    static CONFIG: OnceLock<GuardConfig> = OnceLock::new();
    CONFIG.get_or_init(GuardConfig::from_env)
}

/// Content-level comparison of the root being replaced vs its replacement.
#[derive(Debug, Default, Clone)]
pub struct GuardScan {
    /// Paths present in current but absent from candidate.
    pub deletions: usize,
    /// Paths present in both with differing content hash.
    pub content_changes: usize,
    /// Subset of `content_changes` where the candidate's mtime is older —
    /// content moving backwards in time, the stale-tree signature.
    pub mtime_regressions: usize,
    /// Paths only in candidate.
    pub additions: usize,
    /// File count of the root being replaced.
    pub current_total: u64,
    pub examples: Vec<(&'static str, String)>,
}

// Keep one short-lived review per device in this process only. No old, unscoped
// guard-bypass file can grant permission after an upgrade or a restore.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct GuardTarget {
    pub vault: String,
    pub current: FileHash,
    pub result: FileHash,
    pub merge_input: Option<(FileHash, FileHash)>,
}

#[derive(Clone)]
pub(crate) struct GuardReview {
    pub target: GuardTarget,
    pub scan: GuardScan,
    pub id: String,
    pub approved: bool,
    expires: Instant,
}

const MAX_REVIEWS: usize = 64;

#[derive(Default)]
pub(crate) struct GuardReviews(Mutex<HashMap<String, GuardReview>>);

impl GuardReviews {
    fn active(&self) -> Option<std::sync::MutexGuard<'_, HashMap<String, GuardReview>>> {
        let mut reviews = self.0.lock().ok()?;
        let now = Instant::now();
        reviews.retain(|_, review| review.expires > now);
        Some(reviews)
    }

    pub fn pending(&self, device: &str) -> Option<GuardReview> {
        self.active()?.get(device).cloned()
    }

    pub fn approve(&self, device: &str, id: &str) -> bool {
        let Some(mut reviews) = self.active() else {
            return false;
        };
        let Some(review) = reviews.get_mut(device) else {
            return false;
        };
        if review.approved || review.id != id {
            return false;
        }
        review.approved = true;
        true
    }

    pub fn allow_or_hold(&self, device: &str, target: &GuardTarget, scan: &GuardScan) -> bool {
        let Some(mut reviews) = self.active() else {
            return false;
        };
        if let Some(review) = reviews.get(device) {
            if &review.target == target {
                return review.approved && reviews.remove(device).is_some();
            }
        } else if reviews.len() >= MAX_REVIEWS {
            return false;
        }
        reviews.insert(
            device.to_owned(),
            GuardReview {
                target: target.clone(),
                scan: scan.clone(),
                id: hex::encode(rand::random::<[u8; 16]>()),
                approved: false,
                expires: Instant::now() + Duration::from_secs(15 * 60),
            },
        );
        false
    }
}

impl GuardScan {
    const EXAMPLES: usize = 8;

    fn example(&mut self, action: &'static str, path: &str) {
        if self.examples.len() < Self::EXAMPLES {
            let mut shown: String = path.chars().take(240).collect();
            if shown.len() < path.len() {
                shown.push('…');
            }
            self.examples.push((action, shown));
        }
    }

    fn deleted(&mut self, entries: &[sync_core::chunk::FileEntry]) {
        self.deletions += entries.len();
        for entry in entries
            .iter()
            .take(Self::EXAMPLES.saturating_sub(self.examples.len()))
        {
            self.example("Remove", &entry.path);
        }
    }

    /// Which tripwire (if any) this scan sets off under `cfg`.
    pub fn triggered(&self, cfg: &GuardConfig) -> Option<&'static str> {
        if self.mtime_regressions > cfg.mtime_regression_max {
            return Some("mtime_regression");
        }
        let blast = self.deletions as u128 + self.content_changes as u128;
        let percentage_limit = u128::from(self.current_total) * u128::from(cfg.blast_pct) / 100;
        let ceiling = u128::from(cfg.blast_min).max(percentage_limit);
        if blast > ceiling {
            return Some("blast_radius");
        }
        None
    }

    /// Machine-readable body for the 409 so clients can explain the refusal.
    pub fn reject_body(&self, reason: &str) -> String {
        serde_json::json!({
            "error": "guard_rejected",
            "reason": reason,
            "deletions": self.deletions,
            "content_changes": self.content_changes,
            "mtime_regressions": self.mtime_regressions,
            "current_total": self.current_total,
            "hint": "push looks like a stale-tree mass revert; pull + reconcile, then retry",
        })
        .to_string()
    }
}

/// Walk `current` and `candidate`, comparing only subtrees whose child
/// hashes differ (unchanged top-level prefixes are skipped wholesale), and
/// count deletions / content changes / mtime regressions.
///
/// Runs on a blocking thread with a LocalSet because sync-core's store
/// futures are `!Send` — same pattern as `bridge::run_merge`.
pub async fn scan_versioned(
    store: StorageWriter,
    current: VersionedRoot,
    candidate: VersionedRoot,
) -> Result<GuardScan, String> {
    store
        .run_blocking(move |store| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?;
            let local = tokio::task::LocalSet::new();
            local.block_on(&rt, async {
                if let (VersionedRoot::V1(current), VersionedRoot::V1(candidate)) =
                    (&current, &candidate)
                {
                    return scan_inner(&store, current, candidate, config().mtime_skew_ms)
                        .await
                        .map_err(|e| e.to_string());
                }
                let current_entries = sync_core::versioned_root::load_all_entries(&store, &current)
                    .await
                    .map_err(|e| e.to_string())?;
                let candidate_entries =
                    sync_core::versioned_root::load_all_entries(&store, &candidate)
                        .await
                        .map_err(|e| e.to_string())?;
                let mut out = GuardScan {
                    current_total: current.total_files(),
                    ..GuardScan::default()
                };
                compare_entries(
                    &current_entries,
                    &candidate_entries,
                    config().mtime_skew_ms,
                    &mut out,
                );
                Ok(out)
            })
        })
        .await
        .map_err(|e| e.to_string())?
}

async fn scan_inner<S: ChunkStore>(
    store: &S,
    current: &RootNode,
    candidate: &RootNode,
    skew_ms: u64,
) -> Result<GuardScan, sync_core::chunk::ChunkError> {
    let mut out = GuardScan {
        current_total: current.total_files,
        ..Default::default()
    };

    let cur_children: HashMap<&String, &sync_core::hash::FileHash> =
        current.children.iter().map(|(p, h)| (p, h)).collect();
    let cand_children: HashMap<&String, &sync_core::hash::FileHash> =
        candidate.children.iter().map(|(p, h)| (p, h)).collect();

    // Prefixes in current: deleted wholesale, or changed, or identical.
    for (prefix, cur_hash) in &current.children {
        match cand_children.get(prefix) {
            Some(cand_hash) if *cand_hash == cur_hash => {} // identical subtree
            Some(cand_hash) => {
                let cur_entries = load_all_entries(store, cur_hash).await?;
                let cand_entries = load_all_entries(store, cand_hash).await?;
                compare_entries(&cur_entries, &cand_entries, skew_ms, &mut out);
            }
            None => {
                let cur_entries = load_all_entries(store, cur_hash).await?;
                out.deleted(&cur_entries);
            }
        }
    }
    // Prefixes only in candidate: pure additions.
    for (prefix, cand_hash) in &candidate.children {
        if !cur_children.contains_key(prefix) {
            let cand_entries = load_all_entries(store, cand_hash).await?;
            out.additions += cand_entries.len();
        }
    }

    Ok(out)
}

/// Two-pointer compare of sorted entry lists (same ordering guarantee as
/// `diff_entries` in sync-core). A backwards mtime only counts as a
/// regression when it exceeds `skew_ms` — honest fleets run with hours of
/// clock skew, and entry mtimes are stamped by whichever device pushed.
fn compare_entries(
    cur: &[sync_core::chunk::FileEntry],
    cand: &[sync_core::chunk::FileEntry],
    skew_ms: u64,
    out: &mut GuardScan,
) {
    let mut i = 0;
    let mut j = 0;
    while i < cur.len() && j < cand.len() {
        match cur[i].path.cmp(&cand[j].path) {
            std::cmp::Ordering::Equal => {
                if cur[i].hash != cand[j].hash {
                    out.content_changes += 1;
                    out.example("Replace", &cur[i].path);
                    if cand[j].mtime_ms.saturating_add(skew_ms) < cur[i].mtime_ms {
                        out.mtime_regressions += 1;
                    }
                }
                i += 1;
                j += 1;
            }
            std::cmp::Ordering::Less => {
                out.deletions += 1;
                out.example("Remove", &cur[i].path);
                i += 1;
            }
            std::cmp::Ordering::Greater => {
                out.additions += 1;
                j += 1;
            }
        }
    }
    out.deleted(&cur[i..]);
    out.additions += cand.len() - j;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::perf::ServerPerfCounters;
    use crate::storage::StorageLayout;
    use std::sync::Arc;
    use sync_core::chunk::FileEntry;
    use sync_core::hash::hash_bytes;
    use sync_core::tree::build_tree;
    use tempfile::tempdir;

    #[test]
    fn permission_requires_the_same_reviewed_change_and_expires() {
        let reviews = GuardReviews::default();
        let target = GuardTarget {
            vault: "one".into(),
            current: [1; 32],
            result: [2; 32],
            merge_input: None,
        };
        let scan = GuardScan::default();
        let check = |target: &GuardTarget| reviews.allow_or_hold("a", target, &scan);
        for changed in [
            GuardTarget {
                vault: "two".into(),
                ..target.clone()
            },
            GuardTarget {
                current: [3; 32],
                ..target.clone()
            },
            GuardTarget {
                result: [4; 32],
                ..target.clone()
            },
            GuardTarget {
                merge_input: Some(([5; 32], [6; 32])),
                ..target.clone()
            },
        ] {
            assert!(!check(&target));
            let original = reviews.pending("a").unwrap();
            assert!(!check(&target));
            assert!(!reviews.approve("b", &original.id));
            assert!(reviews.approve("a", &original.id));
            assert!(!reviews.approve("a", &original.id));
            assert!(!check(&changed));
            assert!(!reviews.approve("a", &original.id));
            assert!(!check(&target));
        }
        let id = reviews.pending("a").unwrap().id;
        assert!(reviews.approve("a", &id));
        reviews.0.lock().unwrap().get_mut("a").unwrap().expires = Instant::now();
        assert!(!check(&target));
        assert!(!reviews.approve("a", &id));
    }

    #[test]
    fn concurrent_retries_have_only_one_winner_and_pending_reviews_are_bounded() {
        let reviews = GuardReviews::default();
        let target = GuardTarget {
            vault: "one".into(),
            current: [1; 32],
            result: [2; 32],
            merge_input: None,
        };
        let scan = GuardScan::default();
        let check = || reviews.allow_or_hold("a", &target, &scan);
        assert!(!check());
        assert!(reviews.approve("a", &reviews.pending("a").unwrap().id));
        let winners = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..16).map(|_| scope.spawn(check)).collect();
            workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .filter(|won| *won)
                .count()
        });
        assert_eq!(winners, 1);
        for i in 0..MAX_REVIEWS {
            assert!(!reviews.allow_or_hold(&i.to_string(), &target, &scan));
        }
        assert_eq!(reviews.0.lock().unwrap().len(), MAX_REVIEWS);
        assert!(!reviews.allow_or_hold("over", &target, &scan));
        assert!(reviews.pending("over").is_none());
    }

    const HOUR: u64 = 3_600_000;
    const DAY: u64 = 24 * HOUR;
    /// Arbitrary "now" epoch-ms for tests.
    const T0: u64 = 1_800_000_000_000;

    fn entry(path: &str, content: &str, mtime: u64) -> FileEntry {
        FileEntry::new(path.into(), hash_bytes(content.as_bytes()), mtime, 10)
    }

    fn test_writer(path: &std::path::Path) -> StorageWriter {
        let layout = StorageLayout::new(path);
        layout.init_directories().unwrap();
        StorageWriter::start(layout, Arc::new(ServerPerfCounters::default())).unwrap()
    }

    async fn build_on_store(store: StorageWriter, entries: Vec<FileEntry>) -> RootNode {
        tokio::task::spawn_blocking(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let local = tokio::task::LocalSet::new();
            local.block_on(&rt, async move {
                build_tree(&store, entries, "v", "d").await.unwrap()
            })
        })
        .await
        .unwrap()
    }

    #[test]
    fn blast_threshold_handles_large_percentages_and_exact_boundary() {
        let mut cfg = GuardConfig {
            mode: GuardMode::Enforce,
            mtime_regression_max: 25,
            mtime_skew_ms: 12 * HOUR,
            blast_pct: u64::MAX,
            blast_min: 0,
        };
        let mut scan = GuardScan {
            current_total: 100,
            deletions: 25,
            ..Default::default()
        };
        assert_eq!(scan.triggered(&cfg), None);
        cfg.blast_pct = 25;
        assert_eq!(scan.triggered(&cfg), None);
        scan.content_changes = 1;
        assert_eq!(scan.triggered(&cfg), Some("blast_radius"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stale_tree_shows_regressions_and_deletions() {
        let dir = tempdir().unwrap();
        let store = test_writer(dir.path());
        // Current: three recent files.
        let current = build_on_store(
            store.clone(),
            vec![
                entry("n/a.md", "a-v2", T0),
                entry("n/b.md", "b-v2", T0),
                entry("n/c.md", "c", T0),
            ],
        )
        .await;
        // Candidate: stale tree — 2-day-old content for a/b (well past any
        // clock-skew allowance), c missing. The incident signature.
        let candidate = build_on_store(
            store.clone(),
            vec![
                entry("n/a.md", "a-v1", T0 - 2 * DAY),
                entry("n/b.md", "b-v1", T0 - 2 * DAY),
            ],
        )
        .await;

        let scan = scan_versioned(
            store,
            VersionedRoot::V1(current),
            VersionedRoot::V1(candidate),
        )
        .await
        .unwrap();
        assert_eq!(scan.content_changes, 2);
        assert_eq!(scan.mtime_regressions, 2);
        assert_eq!(scan.deletions, 1);
        assert_eq!(
            scan.examples,
            [
                ("Replace", "n/a.md".into()),
                ("Replace", "n/b.md".into()),
                ("Remove", "n/c.md".into())
            ]
        );

        let cfg = GuardConfig {
            mode: GuardMode::Enforce,
            mtime_regression_max: 1,
            mtime_skew_ms: 12 * HOUR,
            blast_pct: 25,
            blast_min: 200,
        };
        assert_eq!(scan.triggered(&cfg), Some("mtime_regression"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn forward_edits_do_not_trigger() {
        let dir = tempdir().unwrap();
        let store = test_writer(dir.path());
        let current = build_on_store(
            store.clone(),
            vec![entry("n/a.md", "a-v1", T0), entry("n/b.md", "b", T0)],
        )
        .await;
        // Candidate: normal work — a edited forward, d added.
        let candidate = build_on_store(
            store.clone(),
            vec![
                entry("n/a.md", "a-v2", T0 + HOUR),
                entry("n/b.md", "b", T0),
                entry("n/d.md", "d", T0 + HOUR),
            ],
        )
        .await;

        let scan = scan_versioned(
            store,
            VersionedRoot::V1(current),
            VersionedRoot::V1(candidate),
        )
        .await
        .unwrap();
        assert_eq!(scan.mtime_regressions, 0);
        assert_eq!(scan.deletions, 0);
        assert_eq!(scan.content_changes, 1);
        assert_eq!(scan.additions, 1);

        let cfg = GuardConfig {
            mode: GuardMode::Enforce,
            mtime_regression_max: 25,
            mtime_skew_ms: 12 * HOUR,
            blast_pct: 25,
            blast_min: 200,
        };
        assert_eq!(scan.triggered(&cfg), None);
    }

    /// Honest cross-device edits from a laptop whose clock lags a couple
    /// hours must NOT count as regressions — mtimes are stamped by whichever
    /// device pushed, and fleets are not required to run NTP.
    #[tokio::test(flavor = "multi_thread")]
    async fn clock_skew_within_allowance_is_not_regression() {
        let dir = tempdir().unwrap();
        let store = test_writer(dir.path());
        let current = build_on_store(
            store.clone(),
            vec![
                entry("n/a.md", "a-desktop", T0),
                entry("n/b.md", "b-desktop", T0),
            ],
        )
        .await;
        // Laptop clock runs 2h behind but genuinely edits both files.
        let candidate = build_on_store(
            store.clone(),
            vec![
                entry("n/a.md", "a-laptop", T0 - 2 * HOUR),
                entry("n/b.md", "b-laptop", T0 - 2 * HOUR),
            ],
        )
        .await;

        let scan = scan_versioned(
            store,
            VersionedRoot::V1(current),
            VersionedRoot::V1(candidate),
        )
        .await
        .unwrap();
        assert_eq!(scan.content_changes, 2);
        assert_eq!(
            scan.mtime_regressions, 0,
            "2h backwards is within the 12h skew allowance"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn identical_subtrees_are_skipped() {
        let dir = tempdir().unwrap();
        let store = test_writer(dir.path());
        let shared = vec![entry("keep/x.md", "x", T0)];
        let mut cur = shared.clone();
        cur.push(entry("work/y.md", "y-v2", T0));
        let mut cand = shared;
        cand.push(entry("work/y.md", "y-v1", T0 - 2 * DAY));

        let current = build_on_store(store.clone(), cur).await;
        let candidate = build_on_store(store.clone(), cand).await;

        let scan = scan_versioned(
            store,
            VersionedRoot::V1(current),
            VersionedRoot::V1(candidate),
        )
        .await
        .unwrap();
        assert_eq!(scan.content_changes, 1);
        assert_eq!(scan.mtime_regressions, 1);
    }
}
