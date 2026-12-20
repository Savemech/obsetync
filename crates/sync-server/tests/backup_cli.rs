use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::Command,
};
use sync_core::{
    chunk::FileEntry,
    hash::{hash_bytes, hash_to_hex},
    store::DiskChunkStore,
};

fn snapshot(base: &Path) -> BTreeMap<PathBuf, (Vec<u8>, std::time::SystemTime)> {
    fn walk(
        base: &Path,
        dir: &Path,
        output: &mut BTreeMap<PathBuf, (Vec<u8>, std::time::SystemTime)>,
    ) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let metadata = fs::symlink_metadata(&path).unwrap();
            if metadata.is_dir() {
                walk(base, &path, output);
            } else if metadata.is_file() {
                output.insert(
                    path.strip_prefix(base).unwrap().to_path_buf(),
                    (fs::read(&path).unwrap(), metadata.modified().unwrap()),
                );
            }
        }
    }
    let mut output = BTreeMap::new();
    walk(base, base, &mut output);
    output
}

#[test]
fn offline_clear_requires_an_exact_backup_and_exclusive_writer() {
    fn copy_dir(source: &Path, target: &Path) {
        fs::create_dir(target).unwrap();
        for entry in fs::read_dir(source).unwrap() {
            let item = entry.unwrap();
            let dest = target.join(item.file_name());
            if item.file_type().unwrap().is_dir() {
                copy_dir(&item.path(), &dest);
            } else {
                fs::copy(item.path(), dest).unwrap();
            }
        }
    }

    let binary = env!("CARGO_BIN_EXE_sync-server");
    let temp = tempfile::tempdir().unwrap();
    let live = temp.path().join("live");
    let other = temp.path().join("other");
    let backup = temp.path().join("backup");
    for target in [&live, &other] {
        assert!(Command::new(binary)
            .args(["init", "--data-dir"])
            .arg(target)
            .output()
            .unwrap()
            .status
            .success());
    }
    let marker = live.join("crdt/log");
    fs::create_dir_all(marker.parent().unwrap()).unwrap();
    fs::write(&marker, b"latest").unwrap();
    copy_dir(&live, &backup);
    let before = snapshot(&live);
    let run = |copy: &Path, confirm: &Path| {
        Command::new(binary)
            .args(["clear-vault-data", "--data-dir"])
            .arg(&live)
            .arg("--backup-dir")
            .arg(copy)
            .arg("--confirm-clear")
            .arg(confirm)
            .output()
            .unwrap()
            .status
            .success()
    };
    assert!(!Command::new(binary)
        .args(["clear-vault-data", "--data-dir"])
        .arg(&live)
        .output()
        .unwrap()
        .status
        .success());
    assert!(!run(&live, &live));
    assert!(!run(&other, &live));
    assert!(!run(&backup, &other));
    fs::write(backup.join("crdt/log"), b"staler").unwrap();
    assert!(!run(&backup, &live));
    fs::write(backup.join("crdt/log"), b"latest").unwrap();
    #[cfg(unix)]
    {
        let lock = fs::File::open(&live).unwrap();
        lock.try_lock().unwrap();
        assert!(!run(&backup, &live));
        drop(lock);
        fs::remove_file(backup.join("crdt/log")).unwrap();
        fs::hard_link(&marker, backup.join("crdt/log")).unwrap();
        assert!(!run(&backup, &live));
        fs::remove_file(backup.join("crdt/log")).unwrap();
        fs::copy(&marker, backup.join("crdt/log")).unwrap();
    }
    assert_eq!(before, snapshot(&live));
    let intact = snapshot(&backup);
    assert!(run(&backup, &live));
    assert!(!marker.exists());
    assert_eq!(intact, snapshot(&backup));
    let remaining = snapshot(&live);
    for (name, old) in before {
        if name.starts_with("server") {
            assert_eq!(remaining[&name], old);
        }
    }
}

#[tokio::test]
async fn cli_checks_synthetic_history_without_changing_the_copy() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path();
    let binary = env!("CARGO_BIN_EXE_sync-server");
    assert!(Command::new(binary)
        .args(["init", "--data-dir"])
        .arg(base)
        .output()
        .unwrap()
        .status
        .success());
    let store = DiskChunkStore::new(base.join("index"));
    let content = b"synthetic-only";
    let hash = hash_bytes(content);
    let hex = hash_to_hex(&hash);
    let path = base.join("content").join(&hex[..2]).join(&hex[2..]);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, content).unwrap();
    let vault = "fixture";
    let first = sync_core::tree::build_tree(&store, vec![], vault, "device")
        .await
        .unwrap();
    let mut second = sync_core::tree::build_tree(
        &store,
        vec![FileEntry::new(
            "note.md".into(),
            hash,
            1,
            content.len() as u64,
        )],
        vault,
        "device",
    )
    .await
    .unwrap();
    second.parent_hash = Some(first.hash());
    let roots = base.join("vaults").join(vault).join("roots");
    fs::create_dir_all(&roots).unwrap();
    for root in [&first, &second] {
        fs::write(
            roots.join(format!("{}.bin", hash_to_hex(&root.hash()))),
            root.serialize(),
        )
        .unwrap();
    }
    fs::write(
        base.join("vaults").join(vault).join("current"),
        hash_to_hex(&second.hash()),
    )
    .unwrap();
    let before = snapshot(base);
    let run = || {
        Command::new(binary)
            .args(["inspect-backup", "--data-dir"])
            .arg(base)
            .output()
            .unwrap()
    };
    let result = run();
    assert!(result.status.success());
    assert!(String::from_utf8_lossy(&result.stdout).contains("snapshot_references_checked"));
    let dotted = Command::new(binary)
        .args(["inspect-backup", "--data-dir"])
        .arg(base.join("."))
        .output()
        .unwrap();
    assert!(!dotted.status.success());
    assert!(!String::from_utf8_lossy(&dotted.stdout).contains("snapshot_references_checked"));
    assert_eq!(before, snapshot(base));
    fs::write(&path, b"corrupt synthetic content").unwrap();
    let before = snapshot(base);
    let result = run();
    assert!(!result.status.success());
    assert!(!String::from_utf8_lossy(&result.stdout).contains("snapshot_references_checked"));
    assert_eq!(before, snapshot(base));
}
