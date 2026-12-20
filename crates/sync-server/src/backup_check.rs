//! Offline, read-only snapshot inventory. This is not a backup freshness proof.
use crate::{
    bridge,
    pack_store::{PackStore, PackedObjectKind},
    perf::ServerPerfCounters,
    root_head::{self, MAX_ROOT_HEAD_BYTES},
    storage::{read_blob_bounded, StorageLayout},
};
use std::{
    cell::Cell,
    collections::{HashMap, HashSet},
    fs,
    io::{self, Write},
    path::Path,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use sync_core::{
    chunk::ChunkError,
    hash::{hash_bytes, hash_to_hex, hex_to_hash, FileHash},
    store::ChunkStore,
    versioned_root::VersionedRoot,
};

const MAX_INVENTORY: usize = 1_000_000;
const MAX_CONFIG_BYTES: u64 = 1024 * 1024;
const MAX_ROOTS_PER_VAULT: usize = 4096;
const MAX_HISTORY_ROOT_BYTES: usize = 32 * 1024 * 1024;
const MAX_INDEX_BYTES: usize = 32 * 1024 * 1024;
const MAX_INDEX_READS: usize = 65_536;
const MAX_FILES_PER_ROOT: u64 = 100_000;
const MAX_MANIFEST_BYTES: usize = 8 * 1024 * 1024;
const MAX_CHUNK_BYTES: u32 = 4 * 1024 * 1024;

fn error(message: &str) -> String {
    message.into()
}

fn real_directory(base: &Path) -> Result<(), String> {
    if !base.is_absolute()
        // Path::components normalizes interior "." components away.
        || base.as_os_str().as_encoded_bytes()
            .split(|&b| std::path::is_separator(char::from(b)))
            .any(|c| matches!(c, b"." | b".."))
    {
        return Err(error(
            "backup path must be absolute and contain no dot components",
        ));
    }
    for component in base.ancestors() {
        let metadata =
            fs::symlink_metadata(component).map_err(|_| error("backup path unavailable"))?;
        if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() {
            return Err(error("backup path must contain only real directories"));
        }
    }
    Ok(())
}

/// A valid backup of an older or unrelated vault must never authorize cleanup.
pub async fn check_for_clear(live: &Path, backup: &Path) -> Result<(), String> {
    real_directory(live)?;
    if live.starts_with(backup) || backup.starts_with(live) {
        return Err(error("use a separate backup outside the data directory"));
    }
    inspect(backup, &mut io::sink()).await?;
    let identity = |path: &Path| {
        crate::box_key::load_box_pub_base64(&StorageLayout::new(path))
            .map_err(|_| error("server identity unavailable"))
    };
    if identity(live)? != identity(backup)? {
        return Err(error("backup belongs to another server"));
    }
    for dir in crate::storage::VAULT_DATA_DIRS {
        let a = live.join(dir);
        let b = backup.join(dir);
        if matches!(fs::symlink_metadata(&a), Err(e) if e.kind() == io::ErrorKind::NotFound)
            && matches!(fs::symlink_metadata(&b), Err(e) if e.kind() == io::ErrorKind::NotFound)
        {
            continue;
        }
        compare_copy(&a, &b)
            .map_err(|_| error("backup differs from stopped vault data or shares files with it"))?;
    }
    Ok(())
}

// The copy has already passed the inspection depth, item and file-type limits.
fn compare_copy(live: &Path, backup: &Path) -> io::Result<()> {
    let a = fs::symlink_metadata(live)?;
    let b = fs::symlink_metadata(backup)?;
    let mismatch = || io::Error::other("backup mismatch");
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if a.dev() == b.dev() && a.ino() == b.ino() {
            return Err(mismatch());
        }
    }
    if a.is_dir() && b.is_dir() {
        let mut matched = 0;
        for entry in fs::read_dir(backup)? {
            let entry = entry?;
            compare_copy(&live.join(entry.file_name()), &entry.path())?;
            matched += 1;
        }
        if fs::read_dir(live)?.try_fold(0, |n, entry| entry.map(|_| n + 1))? != matched {
            return Err(mismatch());
        }
    } else if a.is_file() && b.is_file() && a.len() == b.len() {
        let digest = |path: &Path| -> io::Result<_> {
            let mut hasher = blake3::Hasher::new();
            io::copy(&mut fs::File::open(path)?, &mut hasher)?;
            Ok(hasher.finalize())
        };
        if digest(live)? != digest(backup)? {
            return Err(mismatch());
        }
    } else {
        return Err(mismatch());
    }
    Ok(())
}

/// The directory must be a stable, isolated copy, preferably mounted read-only.
pub async fn inspect(base: &Path, out: &mut impl Write) -> Result<(), String> {
    real_directory(base)?;
    let mut count = 0;
    inventory(base, base, 0, &mut count, out)?;
    let layout = StorageLayout::new(base);
    // The isolated inventory ruled out links. Bound the read-only startup
    // loaders before use and never initialize or repair a missing identity.
    if !fs::metadata(crate::config::ServerConfig::config_path(base))
        .is_ok_and(|m| m.is_file() && m.len() <= MAX_CONFIG_BYTES)
        || crate::config::ServerConfig::load(base).is_err()
    {
        return Err(error("server configuration missing, invalid or over limit"));
    }
    if !fs::metadata(base.join("server/box.key"))
        .is_ok_and(|m| m.is_file() && m.len() == crate::secure::KEY_LEN as u64)
        || crate::box_key::load_box_keypair(&layout).is_err()
    {
        return Err(error("server identity missing or invalid"));
    }
    if layout
        .storage_writer_journal_path()
        .try_exists()
        .map_err(|_| error("legacy writer journal status unavailable"))?
    {
        return Err(error(
            "legacy writer journal needs recovery on a separate copy",
        ));
    }
    check_segment_names(&layout)?;
    let store = PackStore::open_read_only(layout.clone(), Arc::new(ServerPerfCounters::default()))
        .map_err(|_| error("packed objects unavailable, corrupt, or exceed inspection limits"))?;
    let vaults =
        fs::read_dir(base.join("vaults")).map_err(|_| error("vault directory unavailable"))?;
    let mut roots_checked = 0usize;
    for vault in vaults {
        let vault = vault.map_err(|_| error("vault directory read failed"))?;
        if !vault
            .file_type()
            .map_err(|_| error("vault metadata unavailable"))?
            .is_dir()
        {
            return Err(error("unknown item in vault directory"));
        }
        roots_checked = roots_checked
            .checked_add(check_vault(&layout, &store, &vault.path()).await?)
            .ok_or_else(|| error("root count exceeded"))?;
    }
    writeln!(out, "{}", serde_json::json!({"result":"snapshot_references_checked", "roots":roots_checked,
        "scope":"config and key format, current, history, receipts and referenced contents; not backup freshness, expected identity, device registrations, CRDT, or full semantics of unreferenced objects",
        "caution":"requires a stable isolated copy; reads may update atime unless mounted read-only or noatime"}))
        .map_err(|_| error("report write failed"))?;
    Ok(())
}

fn inventory(
    base: &Path,
    path: &Path,
    depth: usize,
    count: &mut usize,
    out: &mut impl Write,
) -> Result<(), String> {
    if depth > 64 {
        return Err(error("directory depth exceeds inspection limit"));
    }
    let metadata = fs::symlink_metadata(path).map_err(|_| error("file metadata unavailable"))?;
    if metadata.file_type().is_symlink() {
        return Err(error("symbolic links are not inspected"));
    }
    *count = count
        .checked_add(1)
        .ok_or_else(|| error("inventory count overflow"))?;
    if *count > MAX_INVENTORY {
        return Err(error("inventory count exceeds inspection limit"));
    }
    if metadata.is_dir() {
        for entry in fs::read_dir(path).map_err(|_| error("directory cannot be read"))? {
            let entry = entry.map_err(|_| error("directory entry cannot be read"))?;
            inventory(base, &entry.path(), depth + 1, count, out)?;
        }
    } else if metadata.is_file() {
        let relative = path
            .strip_prefix(base)
            .map_err(|_| error("inventory path outside backup"))?;
        let owner = relative
            .components()
            .next()
            .and_then(|v| v.as_os_str().to_str())
            .unwrap_or("");
        // Device and enrollment filenames may themselves be credentials.
        if matches!(
            owner,
            "objects-v1" | "vaults" | "index" | "content" | "storage-writer"
        ) {
            let modified = metadata
                .modified()
                .map_err(|_| error("file time unavailable"))?
                .duration_since(UNIX_EPOCH)
                .map_err(|_| error("file time is invalid"))?
                .as_secs();
            #[cfg(unix)]
            let uid = {
                use std::os::unix::fs::MetadataExt;
                Some(metadata.uid())
            };
            #[cfg(not(unix))]
            let uid: Option<u32> = None;
            let age = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .ok()
                .and_then(|now| now.as_secs().checked_sub(modified));
            writeln!(out, "{}", serde_json::json!({"kind":"inventory", "path":relative.to_string_lossy(),
                "category":owner, "bytes":metadata.len(), "modified_unix_seconds":modified, "age_seconds":age, "uid":uid}))
                .map_err(|_| error("report write failed"))?;
        }
    } else {
        return Err(error("unsupported filesystem object"));
    }
    Ok(())
}

fn check_segment_names(layout: &StorageLayout) -> Result<(), String> {
    let dir = layout.object_segments_dir();
    for entry in fs::read_dir(&dir).map_err(|_| error("pack segment directory unavailable"))? {
        let entry = entry.map_err(|_| error("pack segment directory read failed"))?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| error("unknown pack filename"))?;
        let Some((id, extension)) = name.rsplit_once('.') else {
            return Err(error("unknown pack filename"));
        };
        if id.len() != 16
            || !id
                .bytes()
                .all(|v| v.is_ascii_digit() || (b'a'..=b'f').contains(&v))
            || !matches!(extension, "pack" | "idx")
        {
            return Err(error("unknown pack filename"));
        }
        if extension == "idx" && !dir.join(format!("{id}.pack")).is_file() {
            return Err(error("orphan pack index"));
        }
    }
    Ok(())
}

struct InspectStore {
    store: PackStore,
    index_bytes: Cell<usize>,
    index_reads: Cell<usize>,
}
#[async_trait::async_trait(?Send)]
impl ChunkStore for InspectStore {
    async fn has(&self, hash: &FileHash) -> bool {
        self.get(hash).await.is_ok()
    }
    async fn get(&self, hash: &FileHash) -> Result<Vec<u8>, ChunkError> {
        let reads = self
            .index_reads
            .get()
            .checked_add(1)
            .ok_or_else(|| ChunkError::Io(io::Error::other("index read limit")))?;
        if reads > MAX_INDEX_READS {
            return Err(ChunkError::Io(io::Error::other("index read limit")));
        }
        self.index_reads.set(reads);
        let bytes = self
            .store
            .read(PackedObjectKind::IndexChunk, hash)
            .map_err(|_| ChunkError::Io(io::Error::other("index object unavailable")))?
            .ok_or_else(|| ChunkError::Io(io::Error::other("index object missing")))?;
        let total = self
            .index_bytes
            .get()
            .checked_add(bytes.len())
            .ok_or_else(|| ChunkError::Io(io::Error::other("index byte limit")))?;
        if total > MAX_INDEX_BYTES {
            return Err(ChunkError::Io(io::Error::other("index byte limit")));
        }
        self.index_bytes.set(total);
        Ok(bytes)
    }
    async fn put(&self, _: FileHash, _: Vec<u8>) -> Result<(), ChunkError> {
        Err(ChunkError::Io(io::Error::other("read only")))
    }
    async fn delete(&self, _: &FileHash) -> Result<(), ChunkError> {
        Err(ChunkError::Io(io::Error::other("read only")))
    }
}

async fn check_vault(
    layout: &StorageLayout,
    store: &PackStore,
    vault_dir: &Path,
) -> Result<usize, String> {
    let roots_dir = vault_dir.join("roots");
    for child in fs::read_dir(vault_dir).map_err(|_| error("vault directory unavailable"))? {
        let child = child.map_err(|_| error("vault directory entry unavailable"))?;
        let name = child.file_name();
        if name != "roots" && name != "current" {
            return Err(error("unknown or unsettled vault state"));
        }
    }
    let mut history_bytes = 0usize;
    let mut vault_id: Option<String> = None;
    let mut roots = HashMap::new();
    for file in fs::read_dir(&roots_dir).map_err(|_| error("history directory unavailable"))? {
        let file = file.map_err(|_| error("history entry unavailable"))?;
        let name = file
            .file_name()
            .into_string()
            .map_err(|_| error("invalid history filename"))?;
        let hex = name
            .strip_suffix(".bin")
            .ok_or_else(|| error("unknown history file"))?;
        let hash = hex_to_hash(hex).map_err(|_| error("invalid history filename"))?;
        if hash_to_hex(&hash) != hex || roots.contains_key(&hash) {
            return Err(error("duplicate or noncanonical history identity"));
        }
        if roots.len() >= MAX_ROOTS_PER_VAULT {
            return Err(error("history exceeds inspection limit"));
        }
        let bytes = read_blob_bounded(&file.path(), MAX_ROOT_HEAD_BYTES, None)
            .map_err(|_| error("history root unreadable"))?;
        history_bytes = history_bytes
            .checked_add(bytes.len())
            .ok_or_else(|| error("history byte limit exceeded"))?;
        if history_bytes > MAX_HISTORY_ROOT_BYTES {
            return Err(error("history byte limit exceeded"));
        }
        let root = VersionedRoot::deserialize(&bytes).map_err(|_| error("history root invalid"))?;
        if root.hash() != hash || layout.vault_dir(root.vault_id()) != vault_dir {
            return Err(error("history root identity mismatch"));
        }
        if vault_id.as_deref().is_some_and(|id| id != root.vault_id()) {
            return Err(error("mixed vault identities"));
        }
        vault_id = Some(root.vault_id().to_string());
        roots.insert(hash, root);
    }
    let current = vault_dir.join("current");
    if current.with_extension("tmp").exists() {
        return Err(error("unsettled root head"));
    }
    match fs::symlink_metadata(&current) {
        Ok(_) => {
            let bytes = read_blob_bounded(&current, MAX_ROOT_HEAD_BYTES, None)
                .map_err(|_| error("current root unreadable"))?;
            let head = root_head::decode_in_scope(&bytes, |id| {
                vault_id.as_deref().is_none_or(|known| known == id)
                    && layout.vault_dir(id) == vault_dir
            })
            .map_err(|_| error("current root head invalid"))?;
            if head
                .root_hash
                .is_some_and(|hash| !roots.contains_key(&hash))
            {
                return Err(error("current root missing from history"));
            }
            for receipt in head.receipts.values() {
                if let Some(hex) = receipt.result.get("root_hash").and_then(|v| v.as_str()) {
                    let hash = hex_to_hash(hex).map_err(|_| error("receipt root invalid"))?;
                    if !roots.contains_key(&hash) {
                        return Err(error("receipt root missing from history"));
                    }
                }
                if receipt
                    .result
                    .get("conflicts")
                    .and_then(|v| v.as_array())
                    .is_some_and(|v| !v.is_empty())
                {
                    return Err(error("receipt conflict references are not yet inspected"));
                }
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            if !roots.is_empty() {
                return Err(error("history exists without a current head"));
            }
        }
        Err(_) => return Err(error("current root metadata unavailable")),
    }
    // Parent metadata is outside the root hash. Check every branch, including
    // history no longer reachable from current after a rollback.
    let mut checked = HashSet::new();
    for &start in roots.keys() {
        let mut branch = HashSet::new();
        let mut next = Some(start);
        while let Some(hash) = next {
            if checked.contains(&hash) {
                break;
            }
            if !branch.insert(hash) {
                return Err(error("history parent cycle"));
            }
            next = roots
                .get(&hash)
                .ok_or_else(|| error("history parent missing"))?
                .parent_hash();
        }
        checked.extend(branch);
    }
    for root in roots.values() {
        if root.total_files() > MAX_FILES_PER_ROOT {
            return Err(error("snapshot exceeds inspection file limit"));
        }
        let reader = InspectStore {
            store: store.clone(),
            index_bytes: Cell::new(0),
            index_reads: Cell::new(0),
        };
        let entries = bridge::validate_versioned_root(&reader, root.clone())
            .await
            .map_err(|_| error("snapshot index invalid or inspection limit exceeded"))?;
        for entry in entries {
            verify_content(store, &entry.hash, entry.size_bytes)?;
        }
    }
    Ok(roots.len())
}

#[derive(serde::Deserialize)]
struct Manifest {
    file_hash: String,
    total_size: u64,
    chunks: Vec<Chunk>,
}
#[derive(serde::Deserialize)]
struct Chunk {
    hash: String,
    offset: u64,
    size: u32,
}

fn verify_content(store: &PackStore, expected: &FileHash, size: u64) -> Result<(), String> {
    if !sync_core::fastcdc_chunker::should_chunk(size) {
        let bytes = store
            .read(PackedObjectKind::Content, expected)
            .map_err(|_| error("content object unreadable"))?
            .ok_or_else(|| error("content object missing"))?;
        if bytes.len() as u64 != size || hash_bytes(&bytes) != *expected {
            return Err(error("content hash or size mismatch"));
        }
        return Ok(());
    }
    let bytes = store
        .read(PackedObjectKind::Manifest, expected)
        .map_err(|_| error("manifest unreadable"))?
        .ok_or_else(|| error("manifest missing"))?;
    if bytes.len() > MAX_MANIFEST_BYTES {
        return Err(error("manifest exceeds inspection limit"));
    }
    let manifest: Manifest =
        serde_json::from_slice(&bytes).map_err(|_| error("manifest invalid"))?;
    if !manifest
        .file_hash
        .eq_ignore_ascii_case(&hash_to_hex(expected))
        || manifest.total_size != size
        || manifest.chunks.is_empty()
    {
        return Err(error("manifest identity or size mismatch"));
    }
    let mut offset = 0u64;
    let mut hasher = blake3::Hasher::new();
    for chunk in manifest.chunks {
        if chunk.offset != offset || chunk.size == 0 || chunk.size > MAX_CHUNK_BYTES {
            return Err(error("manifest chunk layout invalid"));
        }
        offset = offset
            .checked_add(u64::from(chunk.size))
            .filter(|n| *n <= size)
            .ok_or_else(|| error("manifest chunk size invalid"))?;
        let hash = hex_to_hash(&chunk.hash).map_err(|_| error("manifest chunk hash invalid"))?;
        let data = store
            .read(PackedObjectKind::ContentChunk, &hash)
            .map_err(|_| error("content chunk unreadable"))?
            .ok_or_else(|| error("content chunk missing"))?;
        if data.len() != chunk.size as usize || hash_bytes(&data) != hash {
            return Err(error("content chunk mismatch"));
        }
        hasher.update(&data);
    }
    if offset != size || hasher.finalize().as_bytes() != expected {
        return Err(error("manifest content mismatch"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{storage::VaultStore, storage_writer::StorageWriter};
    use std::{collections::BTreeMap, path::PathBuf};
    use sync_core::chunk::FileEntry;

    fn initialized_layout(base: &Path) -> StorageLayout {
        let layout = StorageLayout::new(base);
        layout.init_directories().unwrap();
        crate::config::ServerConfig::new(base.to_path_buf())
            .save()
            .unwrap();
        fs::write(base.join("server/box.key"), [b'K'; crate::secure::KEY_LEN]).unwrap();
        layout
    }

    async fn fixture(include_content: bool) -> (tempfile::TempDir, PathBuf) {
        let temp = tempfile::tempdir().unwrap();
        let layout = initialized_layout(temp.path());
        let content = b"synthetic note";
        let hash = hash_bytes(content);
        let path = layout.content_blob_path(&hash);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        if include_content {
            fs::write(&path, content).unwrap();
        }
        let writer =
            StorageWriter::start(layout.clone(), Arc::new(ServerPerfCounters::default())).unwrap();
        let entry = FileEntry::new("note.md".into(), hash, 1, content.len() as u64);
        let first = sync_core::tree::build_tree(&writer, vec![entry.clone()], "fixture", "device")
            .await
            .unwrap();
        let mut second = sync_core::tree::build_tree(
            &writer,
            vec![
                entry,
                FileEntry::new("other.txt".into(), hash, 2, content.len() as u64),
            ],
            "fixture",
            "device",
        )
        .await
        .unwrap();
        second.parent_hash = Some(first.hash());
        let vaults = VaultStore::with_perf(layout.clone(), Arc::new(ServerPerfCounters::default()));
        for root in [&first, &second] {
            vaults
                .store_root("fixture", &root.hash(), &root.serialize())
                .unwrap();
        }
        vaults.set_current_root("fixture", &second.hash()).unwrap();
        drop(writer);
        (temp, path)
    }

    fn snapshot(base: &Path) -> BTreeMap<PathBuf, (Vec<u8>, std::time::SystemTime)> {
        fn visit(
            base: &Path,
            path: &Path,
            out: &mut BTreeMap<PathBuf, (Vec<u8>, std::time::SystemTime)>,
        ) {
            for entry in fs::read_dir(path).unwrap() {
                let path = entry.unwrap().path();
                let m = fs::symlink_metadata(&path).unwrap();
                if m.is_dir() {
                    visit(base, &path, out);
                } else if m.is_file() {
                    out.insert(
                        path.strip_prefix(base).unwrap().to_path_buf(),
                        (fs::read(&path).unwrap(), m.modified().unwrap()),
                    );
                }
            }
        }
        let mut result = BTreeMap::new();
        visit(base, base, &mut result);
        result
    }

    #[tokio::test]
    async fn complete_snapshot_is_checked_without_modifying_files() {
        let (temp, _) = fixture(true).await;
        let before = snapshot(temp.path());
        let mut output = Vec::new();
        inspect(temp.path(), &mut output).await.unwrap();
        assert_eq!(before, snapshot(temp.path()));
        let report = String::from_utf8(output).unwrap();
        assert!(report.contains("snapshot_references_checked"));
        assert!(report.contains("age_seconds"));
        assert!(!report.contains("synthetic note"));
        assert!(!report.contains(&"K".repeat(crate::secure::KEY_LEN)));
        assert!(!report.contains(temp.path().to_str().unwrap()));
    }

    #[tokio::test]
    async fn incomplete_startup_files_fail_without_repair_or_disclosure() {
        let (temp, _) = fixture(true).await;
        let base = temp.path();
        let mut oversized = br#"{"data_dir":"original"}"#.to_vec();
        oversized.resize(MAX_CONFIG_BYTES as usize + 1, b' ');
        for (name, replacement) in [
            ("config.json", None),
            (
                "config.json",
                Some(br#"{"unexpected":"private marker"}"#.as_slice()),
            ),
            ("config.json", Some(oversized.as_slice())),
            ("server/box.key", None),
            ("server/box.key", Some(b"private marker".as_slice())),
        ] {
            let path = base.join(name);
            let original = fs::read(&path).unwrap();
            match replacement {
                Some(bytes) => fs::write(&path, bytes).unwrap(),
                None => fs::remove_file(&path).unwrap(),
            }
            let before = snapshot(base);
            let mut output = Vec::new();
            let message = inspect(base, &mut output).await.unwrap_err();
            assert_eq!(before, snapshot(base));
            let report = String::from_utf8(output).unwrap();
            assert!(!report.contains("snapshot_references_checked"));
            assert!(!report.contains("private marker"));
            assert!(!message.contains("private marker"));
            fs::write(&path, original).unwrap();
        }
    }

    #[tokio::test]
    async fn matching_vaults_and_identity_cannot_authorize_clear_without_backup_config() {
        let live = tempfile::tempdir().unwrap();
        let backup = tempfile::tempdir().unwrap();
        initialized_layout(live.path());
        initialized_layout(backup.path());
        check_for_clear(live.path(), backup.path()).await.unwrap();

        fs::remove_file(backup.path().join("config.json")).unwrap();
        let before = (snapshot(live.path()), snapshot(backup.path()));
        assert!(check_for_clear(live.path(), backup.path()).await.is_err());
        assert_eq!(before, (snapshot(live.path()), snapshot(backup.path())));
    }

    #[tokio::test]
    async fn cancellation_before_first_publication_keeps_its_vault_scope() {
        let temp = tempfile::tempdir().unwrap();
        let layout = initialized_layout(temp.path());
        let vaults = VaultStore::with_perf(layout.clone(), Arc::new(ServerPerfCounters::default()));
        let id = "test vault";
        vaults
            .cancel_root_with_receipt(
                id,
                "device",
                root_head::RootReceipt {
                    sequence: 1,
                    mutation_id: "a".repeat(32),
                    request_hash: "b".repeat(64),
                    result: serde_json::json!({"cancelled":true}),
                },
            )
            .unwrap();
        let before = snapshot(temp.path());
        inspect(temp.path(), &mut Vec::new()).await.unwrap();
        assert_eq!(before, snapshot(temp.path()));
        fs::rename(layout.vault_dir(id), layout.vault_dir("another")).unwrap();
        let mut report = Vec::new();
        assert!(inspect(temp.path(), &mut report).await.is_err());
        assert!(!String::from_utf8(report)
            .unwrap()
            .contains("snapshot_references_checked"));
    }

    #[tokio::test]
    async fn cyclic_history_cannot_be_reported_as_checked() {
        let (temp, _) = fixture(true).await;
        let roots = temp.path().join("vaults/fixture/roots");
        let current = fs::read_to_string(temp.path().join("vaults/fixture/current")).unwrap();
        let current_path = roots.join(format!("{current}.bin"));
        let second =
            sync_core::chunk::RootNode::deserialize(&fs::read(current_path).unwrap()).unwrap();
        let parent_path = roots.join(format!("{}.bin", hash_to_hex(&second.parent_hash.unwrap())));
        let mut first =
            sync_core::chunk::RootNode::deserialize(&fs::read(&parent_path).unwrap()).unwrap();
        first.parent_hash = Some(second.hash());
        fs::write(parent_path, first.serialize()).unwrap();
        let before = snapshot(temp.path());
        let mut report = Vec::new();
        assert_eq!(
            inspect(temp.path(), &mut report).await.unwrap_err(),
            "history parent cycle"
        );
        assert!(!String::from_utf8(report)
            .unwrap()
            .contains("snapshot_references_checked"));
        assert_eq!(before, snapshot(temp.path()));
    }

    #[tokio::test]
    async fn missing_content_and_unsettled_journal_fail_without_modification() {
        let (temp, _) = fixture(false).await;
        let before = snapshot(temp.path());
        let mut report = Vec::new();
        assert!(inspect(temp.path(), &mut report).await.is_err());
        assert_eq!(before, snapshot(temp.path()));
        assert!(!String::from_utf8(report)
            .unwrap()
            .contains("snapshot_references_checked"));

        let (temp, _) = fixture(true).await;
        let writer = temp.path().join("storage-writer");
        fs::rename(&writer, temp.path().join("old-writer")).unwrap();
        fs::write(writer, b"not a directory").unwrap();
        let before = snapshot(temp.path());
        let mut report = Vec::new();
        assert!(inspect(temp.path(), &mut report).await.is_err());
        assert!(!String::from_utf8(report)
            .unwrap()
            .contains("snapshot_references_checked"));
        assert_eq!(before, snapshot(temp.path()));

        let (temp, _) = fixture(true).await;
        fs::write(
            temp.path().join("storage-writer/loose-groups-v1.log"),
            b"pending",
        )
        .unwrap();
        let before = snapshot(temp.path());
        assert!(inspect(temp.path(), &mut Vec::new()).await.is_err());
        assert_eq!(before, snapshot(temp.path()));
    }

    #[tokio::test]
    async fn corrupted_objects_and_segments_never_get_repaired() {
        let (temp, content) = fixture(true).await;
        fs::write(content, b"corrupt").unwrap();
        let before = snapshot(temp.path());
        assert!(inspect(temp.path(), &mut Vec::new()).await.is_err());
        assert_eq!(before, snapshot(temp.path()));

        let (temp, _) = fixture(true).await;
        let segments = temp.path().join("objects-v1/segments");
        let segment = fs::read_dir(segments)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|e| e == "pack"))
            .unwrap();
        let mut file = fs::OpenOptions::new().append(true).open(segment).unwrap();
        file.write_all(&[1, 2, 3]).unwrap();
        drop(file);
        let before = snapshot(temp.path());
        assert!(inspect(temp.path(), &mut Vec::new()).await.is_err());
        assert_eq!(before, snapshot(temp.path()));

        let (temp, _) = fixture(true).await;
        let segment = fs::read_dir(temp.path().join("objects-v1/segments"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|e| e == "pack"))
            .unwrap();
        fs::write(segment.with_extension("idx"), b"corrupt sidecar").unwrap();
        let before = snapshot(temp.path());
        assert!(inspect(temp.path(), &mut Vec::new()).await.is_err());
        assert_eq!(before, snapshot(temp.path()));
    }

    #[tokio::test]
    async fn missing_history_parent_and_index_are_incomplete() {
        let (temp, _) = fixture(true).await;
        let roots = temp.path().join("vaults/fixture/roots");
        let path = fs::read_dir(roots).unwrap().next().unwrap().unwrap().path();
        let mut root = sync_core::chunk::RootNode::deserialize(&fs::read(&path).unwrap()).unwrap();
        root.parent_hash = Some([0x33; 32]);
        fs::write(&path, root.serialize()).unwrap();
        let before = snapshot(temp.path());
        assert!(inspect(temp.path(), &mut Vec::new()).await.is_err());
        assert_eq!(before, snapshot(temp.path()));

        let temp = tempfile::tempdir().unwrap();
        let layout = initialized_layout(temp.path());
        let writer =
            StorageWriter::start(layout.clone(), Arc::new(ServerPerfCounters::default())).unwrap();
        let root = sync_core::chunk::RootNode {
            vault_id: "missing-index".into(),
            created_ms: 1,
            version: 1,
            children: vec![("notes".into(), [0x44; 32])],
            total_files: 1,
            parent_hash: None,
            device_id: "device".into(),
        };
        let vaults = VaultStore::with_perf(layout, Arc::new(ServerPerfCounters::default()));
        vaults
            .store_root("missing-index", &root.hash(), &root.serialize())
            .unwrap();
        vaults
            .set_current_root("missing-index", &root.hash())
            .unwrap();
        drop(writer);
        let before = snapshot(temp.path());
        assert!(inspect(temp.path(), &mut Vec::new()).await.is_err());
        assert_eq!(before, snapshot(temp.path()));
    }

    #[tokio::test]
    async fn packed_snapshot_content_is_checked_without_writes() {
        let temp = tempfile::tempdir().unwrap();
        let layout = initialized_layout(temp.path());
        let data = b"packed synthetic content".to_vec();
        let hash = hash_bytes(&data);
        let writer =
            StorageWriter::start(layout.clone(), Arc::new(ServerPerfCounters::default())).unwrap();
        let results = writer
            .store_batch(vec![crate::storage_writer::DurableObject {
                kind: PackedObjectKind::Content,
                hash,
                bytes: data.clone(),
            }])
            .await
            .unwrap();
        assert!(results.into_iter().all(|result| result.is_ok()));
        let root = sync_core::tree::build_tree(
            &writer,
            vec![FileEntry::new("note.md".into(), hash, 1, data.len() as u64)],
            "fixture",
            "device",
        )
        .await
        .unwrap();
        let vaults = VaultStore::with_perf(layout, Arc::new(ServerPerfCounters::default()));
        vaults
            .store_root("fixture", &root.hash(), &root.serialize())
            .unwrap();
        vaults.set_current_root("fixture", &root.hash()).unwrap();
        drop(writer);
        let before = snapshot(temp.path());
        inspect(temp.path(), &mut Vec::new()).await.unwrap();
        assert_eq!(before, snapshot(temp.path()));
    }

    #[tokio::test]
    async fn chunked_snapshot_checks_manifest_and_full_content() {
        let temp = tempfile::tempdir().unwrap();
        let layout = initialized_layout(temp.path());
        let bytes = vec![3; sync_core::fastcdc_chunker::FILE_CHUNK_THRESHOLD as usize];
        let hash = hash_bytes(&bytes);
        let chunk = layout.content_chunk_path(&hash);
        fs::create_dir_all(chunk.parent().unwrap()).unwrap();
        fs::write(&chunk, &bytes).unwrap();
        let manifest = layout.content_manifest_path(&hash);
        fs::create_dir_all(manifest.parent().unwrap()).unwrap();
        let body = serde_json::json!({"file_hash":hash_to_hex(&hash).to_uppercase(),"total_size":bytes.len(),
            "chunks":[{"hash":hash_to_hex(&hash),"offset":0,"size":bytes.len()}]});
        fs::write(&manifest, body.to_string()).unwrap();
        let writer =
            StorageWriter::start(layout.clone(), Arc::new(ServerPerfCounters::default())).unwrap();
        let root = sync_core::tree::build_tree(
            &writer,
            vec![FileEntry::new(
                "big.bin".into(),
                hash,
                1,
                bytes.len() as u64,
            )],
            "fixture",
            "device",
        )
        .await
        .unwrap();
        let vaults = VaultStore::with_perf(layout, Arc::new(ServerPerfCounters::default()));
        vaults
            .store_root("fixture", &root.hash(), &root.serialize())
            .unwrap();
        vaults.set_current_root("fixture", &root.hash()).unwrap();
        drop(writer);
        let before = snapshot(temp.path());
        inspect(temp.path(), &mut Vec::new()).await.unwrap();
        assert_eq!(before, snapshot(temp.path()));
        fs::write(&chunk, b"corrupt chunk").unwrap();
        let before = snapshot(temp.path());
        assert!(inspect(temp.path(), &mut Vec::new()).await.is_err());
        assert_eq!(before, snapshot(temp.path()));
        fs::write(&chunk, &bytes).unwrap();
        fs::write(&manifest, b"invalid manifest").unwrap();
        let before = snapshot(temp.path());
        assert!(inspect(temp.path(), &mut Vec::new()).await.is_err());
        assert_eq!(before, snapshot(temp.path()));
    }

    #[tokio::test]
    async fn uninspected_receipt_conflicts_fail_closed() {
        let (temp, _) = fixture(true).await;
        let path = temp.path().join("vaults/fixture/current");
        let mut head = root_head::decode("fixture", &fs::read(&path).unwrap()).unwrap();
        let root = hash_to_hex(&head.root_hash.unwrap());
        head.receipts.insert("device".into(), root_head::RootReceipt { sequence: 1,
            mutation_id: "a".repeat(32), request_hash: "b".repeat(64),
            result: serde_json::json!({"merged":true,"root_hash":root,"auto_resolved":0,"text_merged":0,
                "conflicts":[{"path":"note.md","base_hash":"0".repeat(64),"side_a_hash":"1".repeat(64),"side_b_hash":"2".repeat(64)}]}) });
        fs::write(&path, root_head::encode("fixture", &head).unwrap()).unwrap();
        let before = snapshot(temp.path());
        let mut report = Vec::new();
        assert!(inspect(temp.path(), &mut report).await.is_err());
        assert_eq!(before, snapshot(temp.path()));
        assert!(!String::from_utf8(report)
            .unwrap()
            .contains("snapshot_references_checked"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn symlink_is_rejected_without_following_it() {
        let (temp, _) = fixture(true).await;
        let other = tempfile::tempdir().unwrap();
        let sentinel = other.path().join("sentinel");
        fs::write(&sentinel, b"untouched").unwrap();
        std::os::unix::fs::symlink(&sentinel, temp.path().join("content/link")).unwrap();
        assert!(inspect(temp.path(), &mut Vec::new()).await.is_err());
        assert_eq!(fs::read(&sentinel).unwrap(), b"untouched");
        assert!(fs::symlink_metadata(temp.path().join("content/link"))
            .unwrap()
            .is_symlink());
    }
}
