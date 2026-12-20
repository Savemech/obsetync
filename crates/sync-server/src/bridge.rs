use crate::storage_writer::StorageWriter;
#[cfg(test)]
use sync_core::chunk::RootNode;
use sync_core::merge::VersionedMergeResult;
use sync_core::versioned_root::VersionedRoot;

const MAX_ROOT_FILES: u64 = 5_000_000;
const JS_MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

pub async fn run_versioned_merge(
    store: StorageWriter,
    base: VersionedRoot,
    side_a: VersionedRoot,
    side_b: VersionedRoot,
) -> Result<VersionedMergeResult, String> {
    store
        .run_blocking(move |store| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?;
            let local = tokio::task::LocalSet::new();
            local.block_on(&rt, async {
                sync_core::merge::merge_versioned_trees(&store, &store, &base, &side_a, &side_b)
                    .await
                    .map_err(|e| e.to_string())
            })
        })
        .await
        .map_err(|e| e.to_string())?
}

pub async fn run_versioned_list_entries(
    store: StorageWriter,
    root: VersionedRoot,
) -> Result<Vec<sync_core::chunk::FileEntry>, String> {
    store
        .run_blocking(move |store| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?;
            let local = tokio::task::LocalSet::new();
            local.block_on(&rt, async {
                sync_core::versioned_root::load_all_entries(&store, &root)
                    .await
                    .map_err(|e| e.to_string())
            })
        })
        .await
        .map_err(|e| e.to_string())?
}

/// Rebuild one semantic snapshot in another tree format. The immutable file
/// entries/content hashes are unchanged; only index nodes and the root
/// envelope are regenerated. Used by explicit admin activation/rollback of
/// Tree v2, never by an ordinary client push.
pub async fn run_project_root_version(
    store: StorageWriter,
    root: VersionedRoot,
    target_version: u32,
    device_id: String,
) -> Result<VersionedRoot, String> {
    store
        .run_blocking(move |store| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?;
            let local = tokio::task::LocalSet::new();
            local.block_on(&rt, async {
                let entries = sync_core::versioned_root::load_all_entries(&store, &root)
                    .await
                    .map_err(|e| e.to_string())?;
                sync_core::versioned_root::build_root(
                    &store,
                    entries,
                    target_version,
                    root.vault_id(),
                    &device_id,
                )
                .await
                .map_err(|e| e.to_string())
            })
        })
        .await
        .map_err(|e| e.to_string())?
}

/// Validate and flatten an untrusted uploaded root before it can become the
/// current vault state. The first implementation is deliberately routed
/// through the same loader as admin export; structural checks are layered in
/// by the root-validation regression tests below.
#[cfg(test)]
pub async fn run_validate_root(
    store: StorageWriter,
    root: RootNode,
) -> Result<Vec<sync_core::chunk::FileEntry>, String> {
    run_validate_versioned_root(store, VersionedRoot::V1(root)).await
}

pub async fn run_validate_versioned_root(
    store: StorageWriter,
    root: VersionedRoot,
) -> Result<Vec<sync_core::chunk::FileEntry>, String> {
    store
        .run_blocking(move |store| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?;
            tokio::task::LocalSet::new().block_on(&rt, validate_versioned_root(&store, root))
        })
        .await
        .map_err(|e| e.to_string())?
}

/// Shared structural checks for publication, rollback and offline inspection.
pub async fn validate_versioned_root<S: sync_core::store::ChunkStore>(
    store: &S,
    root: VersionedRoot,
) -> Result<Vec<sync_core::chunk::FileEntry>, String> {
    if root.total_files() > MAX_ROOT_FILES {
        return Err("root declares too many files".into());
    }
    match root {
        VersionedRoot::V1(root) => {
            if root.version != 1 {
                return Err(format!("unsupported root version {}", root.version));
            }
            if root.children.len() as u64 > root.total_files && root.total_files != 0 {
                return Err("root has more top-level children than files".into());
            }
            if root.total_files == 0 && !root.children.is_empty() {
                return Err("empty root has child nodes".into());
            }
            let mut entries = Vec::new();
            let mut previous_prefix: Option<&str> = None;
            for (prefix, child_hash) in &root.children {
                if previous_prefix.is_some_and(|previous| previous >= prefix.as_str()) {
                    return Err("root child prefixes are not strictly sorted".into());
                }
                if !valid_top_level_prefix(prefix) {
                    return Err(format!("invalid root child prefix {prefix:?}"));
                }
                previous_prefix = Some(prefix);
                let child = sync_core::tree::load_all_entries(store, child_hash)
                    .await
                    .map_err(|e| e.to_string())?;
                if entries.len() as u64 + child.len() as u64 > root.total_files {
                    return Err("root contains more entries than declared".into());
                }
                let mut previous_path: Option<&str> = None;
                for entry in &child {
                    if !valid_vault_path(&entry.path) {
                        return Err(format!("unsafe vault path {:?}", entry.path));
                    }
                    if top_level_prefix(&entry.path) != prefix {
                        return Err(format!(
                            "entry {:?} is stored under wrong root prefix {:?}",
                            entry.path, prefix
                        ));
                    }
                    if previous_path.is_some_and(|previous| previous >= entry.path.as_str()) {
                        return Err("root entries are not strictly path-sorted".into());
                    }
                    if entry.size_bytes > JS_MAX_SAFE_INTEGER
                        || entry.mtime_ms > JS_MAX_SAFE_INTEGER
                    {
                        return Err(format!(
                            "entry {:?} exceeds client integer range",
                            entry.path
                        ));
                    }
                    previous_path = Some(&entry.path);
                }
                entries.extend(child);
            }
            if entries.len() as u64 != root.total_files {
                return Err(format!(
                    "root declares {} files but contains {}",
                    root.total_files,
                    entries.len()
                ));
            }
            Ok(entries)
        }
        VersionedRoot::V2(root) => {
            let entries = sync_core::tree_v2::load_all_entries(store, &root.tree)
                .await
                .map_err(|e| e.to_string())?;
            for entry in &entries {
                if !valid_vault_path(&entry.path) {
                    return Err(format!("unsafe vault path {:?}", entry.path));
                }
                if entry.size_bytes > JS_MAX_SAFE_INTEGER || entry.mtime_ms > JS_MAX_SAFE_INTEGER {
                    return Err(format!(
                        "entry {:?} exceeds client integer range",
                        entry.path
                    ));
                }
            }
            Ok(entries)
        }
    }
}

fn valid_vault_path(path: &str) -> bool {
    if path.is_empty() || path.len() > 4096 || path.starts_with('/') || path.contains('\\') {
        return false;
    }
    if path.chars().any(|ch| ch.is_control()) {
        return false;
    }
    path.split('/')
        .all(|segment| !segment.is_empty() && segment != "." && segment != "..")
}

fn top_level_prefix(path: &str) -> &str {
    path.find('/').map_or("", |index| &path[..=index])
}

fn valid_top_level_prefix(prefix: &str) -> bool {
    if prefix.is_empty() {
        return true;
    }
    let Some(segment) = prefix.strip_suffix('/') else {
        return false;
    };
    !segment.contains('/') && valid_vault_path(segment)
}

#[derive(Debug, PartialEq, Eq)]
pub struct PurgePlan {
    pub removed: usize,
    pub kept: usize,
    pub examples: Vec<String>,
    // Include every match, even when the displayed sample and counts agree.
    matched_paths: blake3::Hash,
}

/// Preview and confirmation use the same matcher. No tree writes until the
/// entire freshly computed plan agrees with the one reviewed by the operator.
pub async fn run_versioned_purge(
    store: StorageWriter,
    root: VersionedRoot,
    patterns: Vec<String>,
    reviewed: Option<PurgePlan>,
) -> Result<(PurgePlan, Option<VersionedRoot>), String> {
    store
        .run_blocking(move |store| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?;
            let local = tokio::task::LocalSet::new();
            local.block_on(&rt, async {
                let version = root.version();
                let vault_id = root.vault_id().to_owned();
                let parent = root.hash();
                let declared = root.total_files();
                let mut entries = validate_versioned_root(&store, root).await?;
                if entries.len() as u64 != declared {
                    return Err("purge root file count mismatch".into());
                }
                let before = entries.len();
                let mut examples = Vec::new();
                let mut matched = blake3::Hasher::new();
                entries.retain(|entry| {
                    if !crate::ignore_match::matches_any(&entry.path, &patterns) {
                        return true;
                    }
                    // Validated paths cannot contain NUL.
                    matched.update(entry.path.as_bytes()).update(&[0]);
                    if examples.len() < 20 {
                        examples.push(entry.path.clone());
                    }
                    false
                });
                let plan = PurgePlan {
                    removed: before - entries.len(),
                    kept: entries.len(),
                    examples,
                    matched_paths: matched.finalize(),
                };
                let Some(reviewed) = reviewed else {
                    return Ok((plan, None));
                };
                if plan != reviewed || plan.removed == 0 {
                    return Err("Purge plan changed or empty. Preview again.".into());
                }
                let mut new_root = sync_core::versioned_root::build_root(
                    &store,
                    entries,
                    version,
                    &vault_id,
                    "admin-purge",
                )
                .await
                .map_err(|e| e.to_string())?;
                new_root.set_history_metadata(0, Some(parent), "admin-purge");
                Ok((plan, Some(new_root)))
            })
        })
        .await
        .map_err(|e| e.to_string())?
}

pub async fn run_versioned_diff_with_stats(
    store: StorageWriter,
    from_root: VersionedRoot,
    to_root: VersionedRoot,
) -> Result<sync_core::diff::DiffResult, String> {
    store
        .run_blocking(move |store| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?;
            let local = tokio::task::LocalSet::new();
            local.block_on(&rt, async {
                sync_core::diff::compute_versioned_deltas_with_stats(&store, &from_root, &to_root)
                    .await
                    .map_err(|e| e.to_string())
            })
        })
        .await
        .map_err(|e| e.to_string())?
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

    fn make_entry(path: &str, content: &str) -> FileEntry {
        FileEntry::new(
            path.into(),
            hash_bytes(content.as_bytes()),
            1,
            content.len() as u64,
        )
    }

    /// Build a tree on a temp index dir. Uses spawn_blocking + a fresh
    /// current-thread runtime so it composes cleanly inside the outer
    /// `#[tokio::test]` (multi-threaded) runtime that drives the test.
    fn test_writer(path: &std::path::Path) -> StorageWriter {
        let layout = StorageLayout::new(path);
        layout.init_directories().unwrap();
        StorageWriter::start(layout, Arc::new(ServerPerfCounters::default())).unwrap()
    }

    async fn build_tree_on_store(store: StorageWriter, entries: Vec<FileEntry>) -> RootNode {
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

    #[tokio::test(flavor = "multi_thread")]
    async fn run_diff_on_identical_roots_returns_empty() {
        let dir = tempdir().unwrap();
        let store = test_writer(dir.path());
        let root = build_tree_on_store(store.clone(), vec![make_entry("a.md", "x")]).await;
        let diff = run_versioned_diff_with_stats(
            store,
            VersionedRoot::V1(root.clone()),
            VersionedRoot::V1(root),
        )
        .await
        .unwrap();
        assert!(diff.deltas.is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn run_diff_detects_addition() {
        let dir = tempdir().unwrap();
        let store = test_writer(dir.path());
        let r1 = build_tree_on_store(store.clone(), vec![make_entry("a.md", "x")]).await;
        let r2 = build_tree_on_store(
            store.clone(),
            vec![make_entry("a.md", "x"), make_entry("b.md", "y")],
        )
        .await;
        let diff =
            run_versioned_diff_with_stats(store, VersionedRoot::V1(r1), VersionedRoot::V1(r2))
                .await
                .unwrap();
        let deltas = diff.deltas;
        assert_eq!(deltas.len(), 1);
        assert!(matches!(
            &deltas[0],
            sync_core::diff::FileDelta::Added { path, .. } if path == "b.md"
        ));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn root_validation_rejects_false_file_count() {
        let dir = tempdir().unwrap();
        let store = test_writer(dir.path());
        let mut root = build_tree_on_store(store.clone(), vec![make_entry("a.md", "x")]).await;
        root.total_files = 999;
        assert!(run_validate_root(store, root).await.is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn root_validation_rejects_unsafe_entry_path() {
        let dir = tempdir().unwrap();
        let store = test_writer(dir.path());
        let root = build_tree_on_store(store.clone(), vec![make_entry("../outside.md", "x")]).await;
        assert!(run_validate_root(store, root).await.is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn root_validation_accepts_root_files_with_directory_prefixes() {
        let dir = tempdir().unwrap();
        let store = test_writer(dir.path());
        let root = build_tree_on_store(
            store.clone(),
            vec![
                make_entry("seed.md", "seed"),
                make_entry("notes/x.md", "x"),
                make_entry("photos/y.png", "y"),
            ],
        )
        .await;

        let entries = run_validate_root(store, root).await.unwrap();
        assert_eq!(entries.len(), 3);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn unreadable_loose_merge_input_aborts_until_repaired() {
        let dir = tempdir().unwrap();
        let store = test_writer(dir.path());
        let layout = StorageLayout::new(dir.path());
        let make_root =
            |bytes: &str| build_tree_on_store(store.clone(), vec![make_entry("a.md", bytes)]);
        let base = VersionedRoot::V1(make_root("one\ntwo\n").await);
        let a = VersionedRoot::V1(make_root("ONE\ntwo\n").await);
        let b = VersionedRoot::V1(make_root("one\nTWO\n").await);
        let merge = || run_versioned_merge(store.clone(), base.clone(), a.clone(), b.clone());

        // Even with the base absent, a read error on another side must propagate.
        let path = layout.content_blob_path(&hash_bytes(b"ONE\ntwo\n"));
        std::fs::create_dir_all(&path).unwrap();
        assert!(merge().await.is_err());
        std::fs::remove_dir(&path).unwrap();
        assert_eq!(merge().await.unwrap().file_conflicts.len(), 1);

        for bytes in [b"one\ntwo\n", b"ONE\ntwo\n", b"one\nTWO\n"] {
            let path = layout.content_blob_path(&hash_bytes(bytes));
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, bytes).unwrap();
        }
        assert_eq!(merge().await.unwrap().text_merged_count, 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn run_merge_passes_through_to_sync_core() {
        let dir = tempdir().unwrap();
        let store = test_writer(dir.path());
        let base = build_tree_on_store(store.clone(), vec![make_entry("a.md", "x")]).await;
        let side_a = build_tree_on_store(store.clone(), vec![make_entry("a.md", "y")]).await;
        let side_b = base.clone();
        let result = run_versioned_merge(
            store,
            VersionedRoot::V1(base),
            VersionedRoot::V1(side_a),
            VersionedRoot::V1(side_b),
        )
        .await
        .unwrap();
        assert!(result.file_conflicts.is_empty());
        assert_eq!(result.new_root.total_files(), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn run_purge_removes_matched_subtree_and_keeps_real_notes() {
        let dir = tempdir().unwrap();
        let store = test_writer(dir.path());
        let root = build_tree_on_store(
            store.clone(),
            vec![
                make_entry("notes/a.md", "x"),
                make_entry("proj/target/debug/lib.rmeta", "junk1"),
                make_entry("proj/target/deps/other.rlib", "junk2"),
                make_entry("proj/src/main.rs", "code"),
                make_entry("cache/index.json", "generated"),
                make_entry("notes/cache/index.json", "keep"),
                make_entry("target.md", "a note that merely mentions target"),
            ],
        )
        .await;

        let root = VersionedRoot::V1(root);
        let patterns = vec!["target/".to_string(), "/cache/".to_string()];
        let (plan, preview) =
            run_versioned_purge(store.clone(), root.clone(), patterns.clone(), None)
                .await
                .unwrap();
        assert!(preview.is_none());
        assert_eq!(plan.removed, 3);
        assert_eq!(plan.kept, 4);
        let (_, new_root) = run_versioned_purge(store.clone(), root, patterns, Some(plan))
            .await
            .unwrap();
        let new_root = new_root.unwrap();
        assert_eq!(new_root.total_files(), 4);

        let entries = run_versioned_list_entries(store, new_root).await.unwrap();
        let paths: Vec<&str> = entries.iter().map(|e| e.path.as_str()).collect();
        assert!(paths.contains(&"notes/a.md"));
        assert!(paths.contains(&"proj/src/main.rs"));
        assert!(paths.contains(&"notes/cache/index.json"));
        assert!(!paths.contains(&"cache/index.json"));
        assert!(paths.contains(&"target.md")); // a real note, NOT purged
        assert!(!paths.iter().any(|p| p.contains("/target/")));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn run_purge_no_match_removes_nothing() {
        let dir = tempdir().unwrap();
        let store = test_writer(dir.path());
        let root = build_tree_on_store(
            store.clone(),
            vec![make_entry("a.md", "x"), make_entry("b.md", "y")],
        )
        .await;
        let (plan, new_root) = run_versioned_purge(
            store,
            VersionedRoot::V1(root),
            vec!["node_modules/".to_string()],
            None,
        )
        .await
        .unwrap();
        assert!(new_root.is_none());
        assert_eq!(plan.removed, 0);
        assert_eq!(plan.kept, 2);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn run_merge_returns_conflicts_for_divergent_edits() {
        let dir = tempdir().unwrap();
        let store = test_writer(dir.path());
        let base = build_tree_on_store(store.clone(), vec![make_entry("a.md", "x")]).await;
        let side_a = build_tree_on_store(store.clone(), vec![make_entry("a.md", "side-a")]).await;
        let side_b = build_tree_on_store(store.clone(), vec![make_entry("a.md", "side-b")]).await;
        let result = run_versioned_merge(
            store,
            VersionedRoot::V1(base),
            VersionedRoot::V1(side_a),
            VersionedRoot::V1(side_b),
        )
        .await
        .unwrap();
        assert_eq!(result.file_conflicts.len(), 1);
        assert_eq!(result.file_conflicts[0].path, "a.md");
    }
}
