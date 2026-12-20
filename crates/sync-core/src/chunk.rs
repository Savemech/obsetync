use crate::hash::{FileHash, IncrementalHasher};
use flatbuffers::FlatBufferBuilder;
use sync_schema::sync_chunk;

fn decode_hash(bytes: &[u8], field: &str) -> Result<FileHash, ChunkError> {
    bytes
        .try_into()
        .map_err(|_| ChunkError::Deserialize(format!("{field} length {} != 32", bytes.len())))
}

/// A single file entry inside a leaf chunk.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct FileEntry {
    /// Vault-relative path, e.g. "notes/2024/jan.md"
    pub path: String,
    /// Blake3 hash of file content
    pub hash: FileHash,
    /// Modification time in milliseconds since epoch
    pub mtime_ms: u64,
    /// File size in bytes
    pub size_bytes: u64,
}

impl FileEntry {
    pub(crate) fn cmp_path(&self, other: &Self) -> std::cmp::Ordering {
        self.path.cmp(&other.path)
    }

    pub fn new(path: String, hash: FileHash, mtime_ms: u64, size_bytes: u64) -> Self {
        Self {
            path,
            hash,
            mtime_ms,
            size_bytes,
        }
    }
}

/// A leaf chunk: sorted list of FileEntry covering a path range.
/// Target size: 500-2000 entries.
#[derive(Debug, Clone)]
pub struct LeafChunk {
    pub entries: Vec<FileEntry>, // sorted by path
}

impl LeafChunk {
    pub fn new(mut entries: Vec<FileEntry>) -> Self {
        entries.sort_by(FileEntry::cmp_path);
        Self { entries }
    }

    /// Deterministic content hash of this chunk.
    /// Defined as Blake3(serialize()) so the server can verify
    /// hash_bytes(uploaded_bytes) == expected_hash on PUT /chunk/{hash}.
    pub fn hash(&self) -> FileHash {
        crate::hash::hash_bytes(&self.serialize())
    }

    /// Serialize to FlatBuffers bytes.
    pub fn serialize(&self) -> Vec<u8> {
        Self::serialize_entries(&self.entries)
    }

    pub(crate) fn serialize_entries(entries: &[FileEntry]) -> Vec<u8> {
        let mut builder =
            FlatBufferBuilder::<flatbuffers::DefaultAllocator>::with_capacity(entries.len() * 80);

        let entries: Vec<_> = entries
            .iter()
            .map(|e| {
                let path = builder.create_string(&e.path);
                let hash = builder.create_vector(&e.hash);
                sync_chunk::FileEntry::create(
                    &mut builder,
                    &sync_chunk::FileEntryArgs {
                        path: Some(path),
                        hash: Some(hash),
                        mtime_ms: e.mtime_ms,
                        size_bytes: e.size_bytes,
                    },
                )
            })
            .collect();

        let entries_vec = builder.create_vector(&entries);
        let leaf = sync_chunk::LeafChunk::create(
            &mut builder,
            &sync_chunk::LeafChunkArgs {
                version: 1,
                entries: Some(entries_vec),
            },
        );

        let envelope = sync_chunk::ChunkEnvelope::create(
            &mut builder,
            &sync_chunk::ChunkEnvelopeArgs {
                node_type: sync_chunk::NodeType::LeafChunk,
                node: Some(leaf.as_union_value()),
            },
        );

        builder.finish(envelope, None);
        builder.finished_data().to_vec()
    }

    /// Deserialize from FlatBuffers bytes.
    pub fn deserialize(bytes: &[u8]) -> Result<Self, ChunkError> {
        let envelope = flatbuffers::root::<sync_chunk::ChunkEnvelope>(bytes)
            .map_err(|e| ChunkError::Deserialize(e.to_string()))?;

        if envelope.node_type() != sync_chunk::NodeType::LeafChunk {
            return Err(ChunkError::Deserialize(format!(
                "expected LeafChunk, got {:?}",
                envelope.node_type()
            )));
        }

        let leaf = envelope
            .node_as_leaf_chunk()
            .ok_or_else(|| ChunkError::Deserialize("missing LeafChunk node".into()))?;

        let fb_entries = leaf.entries();

        let mut entries = Vec::with_capacity(fb_entries.len());
        for fb_entry in fb_entries.iter() {
            let path = fb_entry.path().to_string();
            let hash = decode_hash(fb_entry.hash().bytes(), "hash")?;
            entries.push(FileEntry {
                path,
                hash,
                mtime_ms: fb_entry.mtime_ms(),
                size_bytes: fb_entry.size_bytes(),
            });
        }

        Ok(Self { entries })
    }

    /// Validate a canonical leaf and borrow its search endpoints without
    /// allocating owned `FileEntry` rows. This checks every path/hash while
    /// keeping the native primitive bounded by the fixed leaf-size limit.
    #[cfg(any(feature = "wasm", test))]
    pub(crate) fn validated_path_bounds<'a>(
        bytes: &'a [u8],
        expected_prefix: &str,
        exact_entries: Option<usize>,
        max_entries: usize,
    ) -> Result<Option<(&'a str, &'a str)>, ChunkError> {
        let envelope = flatbuffers::root::<sync_chunk::ChunkEnvelope>(bytes)
            .map_err(|error| ChunkError::Deserialize(error.to_string()))?;
        if envelope.node_type() != sync_chunk::NodeType::LeafChunk {
            return Err(ChunkError::Deserialize(format!(
                "expected LeafChunk, got {:?}",
                envelope.node_type()
            )));
        }
        let leaf = envelope
            .node_as_leaf_chunk()
            .ok_or_else(|| ChunkError::Deserialize("missing LeafChunk node".into()))?;
        let entries = leaf.entries();
        if entries.is_empty() {
            return Ok(None);
        }
        if entries.len() > max_entries || exact_entries.is_some_and(|count| entries.len() != count)
        {
            return Err(ChunkError::Deserialize(
                "leaf entry count is not canonical".into(),
            ));
        }
        let mut previous = None;
        for entry in entries.iter() {
            let path = entry.path();
            let prefix = path.find('/').map_or("", |index| &path[..=index]);
            if prefix != expected_prefix
                || previous.is_some_and(|previous_path: &str| previous_path >= path)
                || entry.hash().len() != 32
            {
                return Err(ChunkError::Deserialize(
                    "leaf path range is not canonical".into(),
                ));
            }
            previous = Some(path);
        }
        Ok(Some((
            entries.get(0).path(),
            entries.get(entries.len() - 1).path(),
        )))
    }
}

/// An internal node: maps directory prefix -> child chunk hash.
#[derive(Debug, Clone)]
pub struct InternalNode {
    pub children: Vec<(String, FileHash)>, // (prefix, chunk_hash), sorted by prefix
}

impl InternalNode {
    pub fn new(mut children: Vec<(String, FileHash)>) -> Self {
        children.sort_by(|a, b| a.0.cmp(&b.0));
        Self { children }
    }

    /// Deterministic content hash of this chunk.
    /// Blake3(serialize()) for consistency with server CAS validation.
    pub fn hash(&self) -> FileHash {
        crate::hash::hash_bytes(&self.serialize())
    }

    pub fn serialize(&self) -> Vec<u8> {
        let mut builder = FlatBufferBuilder::<flatbuffers::DefaultAllocator>::with_capacity(
            self.children.len() * 48,
        );

        let children: Vec<_> = self
            .children
            .iter()
            .map(|(prefix, hash)| {
                let prefix_str = builder.create_string(prefix);
                let hash_vec = builder.create_vector(hash);
                sync_chunk::ChildRef::create(
                    &mut builder,
                    &sync_chunk::ChildRefArgs {
                        prefix: Some(prefix_str),
                        hash: Some(hash_vec),
                    },
                )
            })
            .collect();

        let children_vec = builder.create_vector(&children);
        let node = sync_chunk::InternalNode::create(
            &mut builder,
            &sync_chunk::InternalNodeArgs {
                version: 1,
                children: Some(children_vec),
            },
        );

        let envelope = sync_chunk::ChunkEnvelope::create(
            &mut builder,
            &sync_chunk::ChunkEnvelopeArgs {
                node_type: sync_chunk::NodeType::InternalNode,
                node: Some(node.as_union_value()),
            },
        );

        builder.finish(envelope, None);
        builder.finished_data().to_vec()
    }

    pub fn deserialize(bytes: &[u8]) -> Result<Self, ChunkError> {
        let envelope = flatbuffers::root::<sync_chunk::ChunkEnvelope>(bytes)
            .map_err(|e| ChunkError::Deserialize(e.to_string()))?;

        if envelope.node_type() != sync_chunk::NodeType::InternalNode {
            return Err(ChunkError::Deserialize(format!(
                "expected InternalNode, got {:?}",
                envelope.node_type()
            )));
        }

        let node = envelope
            .node_as_internal_node()
            .ok_or_else(|| ChunkError::Deserialize("missing InternalNode".into()))?;

        let fb_children = node.children();

        let mut children = Vec::with_capacity(fb_children.len());
        for child in fb_children.iter() {
            let prefix = child.prefix().to_string();
            let hash = decode_hash(child.hash().bytes(), "hash")?;
            children.push((prefix, hash));
        }

        Ok(Self { children })
    }
}

/// Root node: single entry point into the tree.
#[derive(Debug, Clone)]
pub struct RootNode {
    pub vault_id: String,
    pub created_ms: u64,
    pub version: u32,
    pub children: Vec<(String, FileHash)>, // top-level dir -> internal node hash
    pub total_files: u64,
    pub parent_hash: Option<FileHash>,
    pub device_id: String,
}

impl RootNode {
    pub fn hash(&self) -> FileHash {
        let mut hasher = IncrementalHasher::new();
        for (prefix, child_hash) in &self.children {
            hasher.update_str(prefix);
            hasher.update(child_hash);
        }
        hasher.finalize()
    }

    pub fn serialize(&self) -> Vec<u8> {
        let mut builder = FlatBufferBuilder::<flatbuffers::DefaultAllocator>::with_capacity(
            self.children.len() * 48 + 128,
        );

        let vault_id = builder.create_string(&self.vault_id);
        let device_id = builder.create_string(&self.device_id);
        let root_hash_val = self.hash();
        let root_hash = builder.create_vector(&root_hash_val);
        let parent_hash = self.parent_hash.as_ref().map(|h| builder.create_vector(h));

        let children: Vec<_> = self
            .children
            .iter()
            .map(|(prefix, hash)| {
                let prefix_str = builder.create_string(prefix);
                let hash_vec = builder.create_vector(hash);
                sync_chunk::ChildRef::create(
                    &mut builder,
                    &sync_chunk::ChildRefArgs {
                        prefix: Some(prefix_str),
                        hash: Some(hash_vec),
                    },
                )
            })
            .collect();

        let children_vec = builder.create_vector(&children);

        let root = sync_chunk::RootNode::create(
            &mut builder,
            &sync_chunk::RootNodeArgs {
                version: self.version,
                vault_id: Some(vault_id),
                created_ms: self.created_ms,
                total_files: self.total_files,
                children: Some(children_vec),
                root_hash: Some(root_hash),
                parent_hash,
                device_id: Some(device_id),
            },
        );

        let envelope = sync_chunk::ChunkEnvelope::create(
            &mut builder,
            &sync_chunk::ChunkEnvelopeArgs {
                node_type: sync_chunk::NodeType::RootNode,
                node: Some(root.as_union_value()),
            },
        );

        builder.finish(envelope, None);
        builder.finished_data().to_vec()
    }

    pub fn deserialize(bytes: &[u8]) -> Result<Self, ChunkError> {
        let envelope = flatbuffers::root::<sync_chunk::ChunkEnvelope>(bytes)
            .map_err(|e| ChunkError::Deserialize(e.to_string()))?;

        if envelope.node_type() != sync_chunk::NodeType::RootNode {
            return Err(ChunkError::Deserialize(format!(
                "expected RootNode, got {:?}",
                envelope.node_type()
            )));
        }

        let root = envelope
            .node_as_root_node()
            .ok_or_else(|| ChunkError::Deserialize("missing RootNode".into()))?;

        let vault_id = root.vault_id().to_string();

        let device_id = root.device_id().unwrap_or("").to_string();

        let parent_hash = root
            .parent_hash()
            .map(|hash| decode_hash(hash.bytes(), "parent hash"))
            .transpose()?;

        let fb_children = root.children();

        let mut children = Vec::with_capacity(fb_children.len());
        for child in fb_children.iter() {
            let prefix = child.prefix().to_string();
            let hash = decode_hash(child.hash().bytes(), "hash")?;
            children.push((prefix, hash));
        }

        let decoded = Self {
            vault_id,
            created_ms: root.created_ms(),
            version: root.version(),
            children,
            total_files: root.total_files(),
            parent_hash,
            device_id,
        };
        // Older roots may omit the cached hash. A present copy must agree with the children.
        if let Some(cached) = root.root_hash() {
            if decode_hash(cached.bytes(), "root hash")? != decoded.hash() {
                return Err(ChunkError::Deserialize("root hash mismatch".into()));
            }
        }
        Ok(decoded)
    }
}

#[derive(thiserror::Error, Debug)]
pub enum ChunkError {
    #[error("invalid chunk bytes: {0}")]
    Deserialize(String),
    #[error("chunk not found: {0}")]
    NotFound(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hash::hash_bytes;

    #[test]
    fn leaf_chunk_roundtrip() {
        let entries = vec![
            FileEntry::new("a.md".into(), hash_bytes(b"aaa"), 1000, 100),
            FileEntry::new("b.md".into(), hash_bytes(b"bbb"), 2000, 200),
            FileEntry::new("c.md".into(), hash_bytes(b"ccc"), 3000, 300),
        ];
        let chunk = LeafChunk::new(entries);
        let bytes = chunk.serialize();
        let decoded = LeafChunk::deserialize(&bytes).unwrap();

        assert_eq!(chunk.entries.len(), decoded.entries.len());
        for (a, b) in chunk.entries.iter().zip(decoded.entries.iter()) {
            assert_eq!(a.path, b.path);
            assert_eq!(a.hash, b.hash);
            assert_eq!(a.mtime_ms, b.mtime_ms);
            assert_eq!(a.size_bytes, b.size_bytes);
        }
        assert_eq!(chunk.hash(), decoded.hash());
    }

    #[test]
    fn leaf_chunk_hash_deterministic() {
        let entries = vec![FileEntry::new("x.md".into(), hash_bytes(b"xxx"), 5000, 500)];
        let c1 = LeafChunk::new(entries.clone());
        let c2 = LeafChunk::new(entries);
        assert_eq!(c1.hash(), c2.hash());
    }

    #[test]
    fn internal_node_roundtrip() {
        let children = vec![
            ("assets/".into(), hash_bytes(b"child1")),
            ("notes/".into(), hash_bytes(b"child2")),
        ];
        let node = InternalNode::new(children);
        let bytes = node.serialize();
        let decoded = InternalNode::deserialize(&bytes).unwrap();

        assert_eq!(node.children.len(), decoded.children.len());
        for (a, b) in node.children.iter().zip(decoded.children.iter()) {
            assert_eq!(a.0, b.0);
            assert_eq!(a.1, b.1);
        }
        assert_eq!(node.hash(), decoded.hash());
    }

    #[test]
    fn root_node_roundtrip() {
        let root = RootNode {
            vault_id: "test-vault".into(),
            created_ms: 1720000000000,
            version: 1,
            children: vec![
                ("notes/".into(), hash_bytes(b"n")),
                ("assets/".into(), hash_bytes(b"a")),
            ],
            total_files: 5000,
            parent_hash: Some(hash_bytes(b"parent")),
            device_id: "desktop-home".into(),
        };
        let bytes = root.serialize();
        let decoded = RootNode::deserialize(&bytes).unwrap();

        assert_eq!(root.vault_id, decoded.vault_id);
        assert_eq!(root.created_ms, decoded.created_ms);
        assert_eq!(root.total_files, decoded.total_files);
        assert_eq!(root.parent_hash, decoded.parent_hash);
        assert_eq!(root.device_id, decoded.device_id);
        assert_eq!(root.hash(), decoded.hash());
    }

    #[test]
    fn root_node_no_parent() {
        let root = RootNode {
            vault_id: "test".into(),
            created_ms: 0,
            version: 1,
            children: vec![],
            total_files: 0,
            parent_hash: None,
            device_id: "dev".into(),
        };
        let bytes = root.serialize();
        let decoded = RootNode::deserialize(&bytes).unwrap();
        assert_eq!(decoded.parent_hash, None);
    }

    fn decode_empty_root(
        cached: Option<&[u8]>,
        parent: Option<&[u8]>,
    ) -> Result<RootNode, ChunkError> {
        let mut builder = FlatBufferBuilder::new();
        let vault_id = builder.create_string("vault");
        let children = builder.create_vector::<flatbuffers::WIPOffset<sync_chunk::ChildRef>>(&[]);
        let root_hash = cached.map(|bytes| builder.create_vector(bytes));
        let parent_hash = parent.map(|bytes| builder.create_vector(bytes));
        let root = sync_chunk::RootNode::create(
            &mut builder,
            &sync_chunk::RootNodeArgs {
                version: 1,
                vault_id: Some(vault_id),
                children: Some(children),
                root_hash,
                parent_hash,
                ..Default::default()
            },
        );
        let envelope = sync_chunk::ChunkEnvelope::create(
            &mut builder,
            &sync_chunk::ChunkEnvelopeArgs {
                node_type: sync_chunk::NodeType::RootNode,
                node: Some(root.as_union_value()),
            },
        );
        builder.finish(envelope, None);
        RootNode::deserialize(builder.finished_data())
    }

    #[test]
    fn cached_root_hash_is_optional_but_must_match() {
        assert!(decode_empty_root(None, None).is_ok());
        for length in [0, 31, 32, 33] {
            assert!(matches!(
                decode_empty_root(Some(&vec![1; length]), None),
                Err(ChunkError::Deserialize(_))
            ));
        }
    }

    #[test]
    fn malformed_parent_hash_is_not_treated_as_missing_history() {
        for length in [0, 31, 33] {
            assert!(
                matches!(
                    decode_empty_root(None, Some(&vec![1; length])),
                    Err(ChunkError::Deserialize(_))
                ),
                "accepted {length}-byte parent"
            );
        }
    }

    #[test]
    fn file_entry_ord_by_path() {
        let h = hash_bytes(b"x");
        let a = FileEntry::new("a.md".into(), h, 1, 1);
        let b = FileEntry::new("b.md".into(), h, 99, 99);
        let mut v = [b.clone(), a.clone()];
        v.sort();
        assert_eq!(v[0].path, "a.md");
        assert_eq!(v[1].path, "b.md");
        assert!(a < b);
        assert_eq!(a.partial_cmp(&b), Some(std::cmp::Ordering::Less));
    }

    #[test]
    fn same_path_revisions_are_distinct_but_keep_leaf_order() {
        let original = FileEntry::new("note.md".into(), [0; 32], 1, 1);
        for revised in [
            FileEntry {
                hash: [1; 32],
                ..original.clone()
            },
            FileEntry {
                mtime_ms: 2,
                ..original.clone()
            },
            FileEntry {
                size_bytes: 2,
                ..original.clone()
            },
        ] {
            assert_ne!(original.cmp(&revised), std::cmp::Ordering::Equal);
            let rows = vec![revised, original.clone()];
            assert_eq!(LeafChunk::new(rows.clone()).entries, rows);
        }
    }

    #[test]
    fn leaf_chunk_new_sorts_entries() {
        let h = hash_bytes(b"x");
        let entries = vec![
            FileEntry::new("z.md".into(), h, 1, 1),
            FileEntry::new("a.md".into(), h, 1, 1),
            FileEntry::new("m.md".into(), h, 1, 1),
        ];
        let chunk = LeafChunk::new(entries);
        assert_eq!(chunk.entries[0].path, "a.md");
        assert_eq!(chunk.entries[1].path, "m.md");
        assert_eq!(chunk.entries[2].path, "z.md");
    }

    #[test]
    fn leaf_chunk_empty_roundtrip() {
        let chunk = LeafChunk::new(vec![]);
        let bytes = chunk.serialize();
        let decoded = LeafChunk::deserialize(&bytes).unwrap();
        assert!(decoded.entries.is_empty());
    }

    #[test]
    fn leaf_chunk_hash_changes_with_content() {
        let c1 = LeafChunk::new(vec![FileEntry::new("a".into(), hash_bytes(b"1"), 1, 1)]);
        let c2 = LeafChunk::new(vec![FileEntry::new("a".into(), hash_bytes(b"2"), 1, 1)]);
        assert_ne!(c1.hash(), c2.hash());
    }

    #[test]
    fn leaf_chunk_deserialize_rejects_internal_node_bytes() {
        let node = InternalNode::new(vec![("x/".into(), hash_bytes(b"x"))]);
        let err = LeafChunk::deserialize(&node.serialize()).unwrap_err();
        assert!(matches!(err, ChunkError::Deserialize(_)));
    }

    #[test]
    fn leaf_chunk_deserialize_rejects_garbage() {
        let err = LeafChunk::deserialize(&[0u8; 4]).unwrap_err();
        assert!(matches!(err, ChunkError::Deserialize(_)));
    }

    #[test]
    fn internal_node_new_sorts_children() {
        let h = hash_bytes(b"x");
        let node = InternalNode::new(vec![("z/".into(), h), ("a/".into(), h), ("m/".into(), h)]);
        assert_eq!(node.children[0].0, "a/");
        assert_eq!(node.children[1].0, "m/");
        assert_eq!(node.children[2].0, "z/");
    }

    #[test]
    fn internal_node_empty_roundtrip() {
        let node = InternalNode::new(vec![]);
        let bytes = node.serialize();
        let decoded = InternalNode::deserialize(&bytes).unwrap();
        assert!(decoded.children.is_empty());
    }

    #[test]
    fn internal_node_deserialize_rejects_leaf_bytes() {
        let leaf = LeafChunk::new(vec![]);
        let err = InternalNode::deserialize(&leaf.serialize()).unwrap_err();
        assert!(matches!(err, ChunkError::Deserialize(_)));
    }

    #[test]
    fn root_node_deserialize_rejects_leaf_bytes() {
        let leaf = LeafChunk::new(vec![]);
        let err = RootNode::deserialize(&leaf.serialize()).unwrap_err();
        assert!(matches!(err, ChunkError::Deserialize(_)));
    }

    #[test]
    fn root_node_hash_depends_only_on_children() {
        let kids = vec![("a/".into(), hash_bytes(b"a"))];
        let r1 = RootNode {
            vault_id: "v1".into(),
            created_ms: 1,
            version: 1,
            children: kids.clone(),
            total_files: 1,
            parent_hash: None,
            device_id: "d1".into(),
        };
        let r2 = RootNode {
            vault_id: "v2".into(),
            created_ms: 999,
            version: 7,
            children: kids,
            total_files: 999,
            parent_hash: Some(hash_bytes(b"unrelated")),
            device_id: "d2".into(),
        };
        // RootNode::hash hashes only the (prefix, child_hash) list — metadata
        // doesn't affect identity. Document this invariant.
        assert_eq!(r1.hash(), r2.hash());
    }

    #[test]
    fn chunk_error_display_contains_message() {
        let e = ChunkError::Deserialize("bad".into());
        assert!(format!("{}", e).contains("bad"));
        let e = ChunkError::NotFound("abc".into());
        assert!(format!("{}", e).contains("abc"));
        let e: ChunkError =
            std::io::Error::new(std::io::ErrorKind::PermissionDenied, "nope").into();
        assert!(format!("{}", e).contains("io"));
    }

    #[test]
    fn root_node_with_empty_device_id_roundtrip() {
        let r = RootNode {
            vault_id: "v".into(),
            created_ms: 0,
            version: 1,
            children: vec![],
            total_files: 0,
            parent_hash: None,
            device_id: "".into(),
        };
        let decoded = RootNode::deserialize(&r.serialize()).unwrap();
        assert_eq!(decoded.device_id, "");
    }
}
