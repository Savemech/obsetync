// Read only the synthetic fixtures emitted by rebuild.mjs. MemoryChunkStore never waits for I/O.
use std::future::Future;
use std::io::{self, Read};
use std::task::{Context, Poll, Waker};
use sync_core::chunk::FileEntry;
use sync_core::hash::{hash_bytes, hash_to_hex};
use sync_core::store::{ChunkStore, MemoryChunkStore};
use sync_core::versioned_root::{load_all_entries, VersionedRoot};

fn main() {
    let mut args = std::env::args().skip(1);
    let count = args.next().unwrap().parse::<usize>().unwrap();
    let version = args.next().unwrap().parse::<u32>().unwrap();
    let hash = args.next().unwrap();
    let mut bytes = vec![];
    io::stdin()
        .take(32 * 1024 * 1024 + 1)
        .read_to_end(&mut bytes)
        .unwrap();
    assert!(bytes.len() <= 32 * 1024 * 1024 && count <= 65536);

    let mut data = bytes.as_slice();
    let mut block = || {
        let length = u32::from_le_bytes(data[..4].try_into().unwrap()) as usize;
        let (body, rest) = data[4..].split_at(length);
        data = rest;
        body
    };
    let root = VersionedRoot::deserialize(block()).unwrap();
    assert_eq!(root.version(), version);
    assert_eq!(root.total_files(), count as u64);
    assert_eq!(hash_to_hex(&root.hash()), hash);
    assert_eq!(root.vault_id(), "audit-synthetic");

    let verify = async {
        let store = MemoryChunkStore::new();
        assert!(load_all_entries(&store, &root).await.is_err());
        loop {
            let node = block();
            if node.is_empty() {
                break;
            }
            store.put(hash_bytes(node), node.to_vec()).await.unwrap();
        }
        let rows = load_all_entries(&store, &root).await.unwrap();
        assert_eq!(rows.len(), count);
        for (i, row) in rows.iter().enumerate() {
            let path = format!(
                "folder-{:04}/group-{}/{}note-{i:06}-{}.md",
                i / 100,
                (i / 10) % 10,
                "long-directory-name-".repeat(4),
                "x".repeat(18)
            );
            let mut digest = [0; 32];
            digest[24..].copy_from_slice(&(i as u64).to_be_bytes());
            let expected = FileEntry::new(
                path,
                digest,
                1_700_000_000_000 + i as u64,
                (i % 10000) as u64,
            );
            assert_eq!(row, &expected);
        }
    };
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(Box::pin(verify).as_mut().poll(&mut cx), Poll::Ready(()));
    assert!(data.is_empty());
}
