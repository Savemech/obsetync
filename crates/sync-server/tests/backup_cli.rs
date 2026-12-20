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
