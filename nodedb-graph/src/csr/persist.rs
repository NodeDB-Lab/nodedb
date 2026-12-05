// SPDX-License-Identifier: Apache-2.0

//! CSR checkpoint serialization via rkyv. On little-endian platforms
//! dense arrays are restored zero-copy by pointing `DenseArray` at the
//! archived buffer.
//!
//! Used by both Origin (via redb storage) and Lite (via embedded checkpoint).

use std::collections::HashMap;
use std::mem::size_of;

use nodedb_mem::ScopedMemory;

use super::index::CsrIndex;
use crate::GraphError;

/// Magic header for rkyv-serialized CSR snapshots (6 bytes).
const RKYV_MAGIC: &[u8; 6] = b"RKCS1\0";
/// Format version for rkyv-serialized CSR snapshots.
///
/// v3 adds optional parallel edge-ID interning and dense/buffer edge-ID arrays
/// alongside per-collection tags and surrogates.
pub const CSR_FORMAT_VERSION: u8 = 3;

struct RestoredSurrogates {
    collection_surrogates: HashMap<(u32, u32), u32>,
    surrogate_to_local: HashMap<u32, (u32, u32)>,
}

/// Errors during CSR checkpoint operations.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CsrCheckpointError {
    #[error("unsupported CSR checkpoint version {found}; expected {expected}")]
    UnsupportedVersion { found: u8, expected: u8 },
    #[error("CSR checkpoint rkyv deserialization failed")]
    RkyvDeserialize,
}

/// rkyv-serialized CSR snapshot for fast save/load.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct CsrSnapshotRkyv {
    nodes: Vec<String>,
    labels: Vec<String>,
    collections: Vec<String>,
    edge_ids: Vec<String>,
    out_offsets: Vec<u32>,
    out_targets: Vec<u32>,
    out_labels: Vec<u32>,
    out_collections: Vec<u32>,
    in_offsets: Vec<u32>,
    in_targets: Vec<u32>,
    in_labels: Vec<u32>,
    in_collections: Vec<u32>,
    buffer_out: Vec<Vec<(u32, u32)>>,
    buffer_in: Vec<Vec<(u32, u32)>>,
    buffer_out_collections: Vec<Vec<u32>>,
    buffer_in_collections: Vec<Vec<u32>>,
    /// Deleted-edge identities `(src, label, dst, collection, edge_id)`.
    deleted: Vec<(u32, u32, u32, u32, u32)>,
    /// Per-collection node surrogates `(collection_id, local_id, raw_surrogate)`.
    /// The reverse map is rebuilt from this on load rather than stored twice.
    collection_surrogates: Vec<(u32, u32, u32)>,
    has_weights: bool,
    out_weights: Option<Vec<f64>>,
    in_weights: Option<Vec<f64>>,
    buffer_out_weights: Vec<Vec<f64>>,
    buffer_in_weights: Vec<Vec<f64>>,
    has_edge_ids: bool,
    out_edge_ids: Option<Vec<u32>>,
    in_edge_ids: Option<Vec<u32>>,
    buffer_out_edge_ids: Vec<Vec<u32>>,
    buffer_in_edge_ids: Vec<Vec<u32>>,
}

impl CsrIndex {
    /// Serialize the index to rkyv bytes (with magic header) for storage.
    ///
    /// # Errors
    ///
    /// Returns [`GraphError::MemoryBudget`] if a memory governor is installed
    /// and the serialization buffer would exceed the `Graph` engine budget.
    /// Returns [`GraphError::CheckpointSerialize`] if rkyv cannot serialize
    /// the snapshot.
    pub fn checkpoint_to_bytes(&self) -> Result<Vec<u8>, GraphError> {
        let snapshot = CsrSnapshotRkyv {
            nodes: self.id_to_node.clone(),
            labels: self.id_to_label.clone(),
            collections: self.id_to_collection.clone(),
            edge_ids: if self.has_edge_ids {
                self.id_to_edge_id.clone()
            } else {
                Vec::new()
            },
            out_offsets: self.out_offsets.clone(),
            out_targets: self.out_targets.to_vec(),
            out_labels: self.out_labels.to_vec(),
            out_collections: self.out_collections.clone(),
            in_offsets: self.in_offsets.clone(),
            in_targets: self.in_targets.to_vec(),
            in_labels: self.in_labels.to_vec(),
            in_collections: self.in_collections.clone(),
            buffer_out: self.buffer_out.clone(),
            buffer_in: self.buffer_in.clone(),
            buffer_out_collections: self.buffer_out_collections.clone(),
            buffer_in_collections: self.buffer_in_collections.clone(),
            deleted: self.deleted_edges.iter().copied().collect(),
            collection_surrogates: self
                .collection_surrogates
                .iter()
                .map(|(&(cid, local), &raw)| (cid, local, raw))
                .collect(),
            has_weights: self.has_weights,
            out_weights: self.out_weights.as_ref().map(|w| w.to_vec()),
            in_weights: self.in_weights.as_ref().map(|w| w.to_vec()),
            buffer_out_weights: self.buffer_out_weights.clone(),
            buffer_in_weights: self.buffer_in_weights.clone(),
            has_edge_ids: self.has_edge_ids,
            out_edge_ids: self.out_edge_ids.as_ref().map(|e| e.to_vec()),
            in_edge_ids: self.in_edge_ids.as_ref().map(|e| e.to_vec()),
            buffer_out_edge_ids: self.buffer_out_edge_ids.clone(),
            buffer_in_edge_ids: self.buffer_in_edge_ids.clone(),
        };
        let rkyv_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot).map_err(|e| {
            GraphError::CheckpointSerialize {
                detail: e.to_string(),
            }
        })?;
        let buf_capacity = RKYV_MAGIC.len() + 1 + rkyv_bytes.len();
        let _budget_guard = self.memory.reserve(buf_capacity * size_of::<u8>())?;
        let mut buf = Vec::with_capacity(buf_capacity);
        buf.extend_from_slice(RKYV_MAGIC);
        buf.push(CSR_FORMAT_VERSION);
        buf.extend_from_slice(&rkyv_bytes);
        Ok(buf)
    }

    /// Restore an index from a checkpoint snapshot.
    ///
    /// Returns:
    /// - `Ok(Some(index))` — successfully decoded.
    /// - `Ok(None)` — buffer does not start with the magic header. Callers
    ///   must treat this as an invalid buffer.
    /// - `Err(CsrCheckpointError::UnsupportedVersion)` — magic matches but the
    ///   version byte is not `CSR_FORMAT_VERSION`.
    pub fn from_checkpoint(
        bytes: &[u8],
        memory: ScopedMemory,
    ) -> Result<Option<Self>, CsrCheckpointError> {
        let header_len = RKYV_MAGIC.len() + 1; // magic + version byte
        if bytes.len() > header_len && &bytes[..RKYV_MAGIC.len()] == RKYV_MAGIC {
            let version = bytes[RKYV_MAGIC.len()];
            if version != CSR_FORMAT_VERSION {
                return Err(CsrCheckpointError::UnsupportedVersion {
                    found: version,
                    expected: CSR_FORMAT_VERSION,
                });
            }
            return Ok(Self::from_rkyv_checkpoint(&bytes[header_len..], memory));
        }
        Ok(None)
    }

    /// Restore from rkyv-serialized bytes.
    ///
    /// On little-endian platforms (x86_64, ARM), dense arrays (targets, labels,
    /// weights) are zero-copy: DenseArray points directly into the archived
    /// buffer with no per-element parsing. On big-endian, falls back to full
    /// deserialization.
    fn from_rkyv_checkpoint(bytes: &[u8], memory: ScopedMemory) -> Option<Self> {
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(bytes.len());
        aligned.extend_from_slice(bytes);

        #[cfg(target_endian = "little")]
        {
            Self::from_rkyv_zero_copy(aligned, memory)
        }
        #[cfg(not(target_endian = "little"))]
        {
            let snap: CsrSnapshotRkyv =
                rkyv::from_bytes::<CsrSnapshotRkyv, rkyv::rancor::Error>(&aligned).ok()?;
            Some(Self::from_snapshot_fields(snap, memory))
        }
    }

    /// Zero-copy restore on little-endian platforms.
    ///
    /// SAFETY: On little-endian, rkyv's `u32_le`/`u16_le`/`f64_le` have
    /// identical memory layout to native `u32`/`u16`/`f64`. The pointer
    /// casts are sound because `ArchivedVec<T>` stores contiguous `T_le`
    /// values, and the `Arc<AlignedVec>` keeps the buffer alive.
    #[cfg(target_endian = "little")]
    fn from_rkyv_zero_copy(aligned: rkyv::util::AlignedVec, memory: ScopedMemory) -> Option<Self> {
        use super::dense_array::DenseArray;

        let backing = std::sync::Arc::new(aligned);

        // Access archived data (zero-copy reference into the buffer).
        let archived =
            rkyv::access::<rkyv::Archived<CsrSnapshotRkyv>, rkyv::rancor::Error>(&backing).ok()?;

        // Zero-copy DenseArrays for dense CSR arrays.
        let out_targets = unsafe {
            let s = archived.out_targets.as_slice();
            DenseArray::zero_copy(backing.clone(), s.as_ptr().cast::<u32>(), s.len())
        };
        let out_labels = unsafe {
            let s = archived.out_labels.as_slice();
            DenseArray::zero_copy(backing.clone(), s.as_ptr().cast::<u32>(), s.len())
        };
        let in_targets = unsafe {
            let s = archived.in_targets.as_slice();
            DenseArray::zero_copy(backing.clone(), s.as_ptr().cast::<u32>(), s.len())
        };
        let in_labels = unsafe {
            let s = archived.in_labels.as_slice();
            DenseArray::zero_copy(backing.clone(), s.as_ptr().cast::<u32>(), s.len())
        };
        let out_weights = archived.out_weights.as_ref().map(|w| unsafe {
            let s = w.as_slice();
            DenseArray::zero_copy(backing.clone(), s.as_ptr().cast::<f64>(), s.len())
        });
        let in_weights = archived.in_weights.as_ref().map(|w| unsafe {
            let s = w.as_slice();
            DenseArray::zero_copy(backing.clone(), s.as_ptr().cast::<f64>(), s.len())
        });
        let out_edge_ids = archived.out_edge_ids.as_ref().map(|e| unsafe {
            let s = e.as_slice();
            DenseArray::zero_copy(backing.clone(), s.as_ptr().cast::<u32>(), s.len())
        });
        let in_edge_ids = archived.in_edge_ids.as_ref().map(|e| unsafe {
            let s = e.as_slice();
            DenseArray::zero_copy(backing.clone(), s.as_ptr().cast::<u32>(), s.len())
        });

        // Deserialize mutable/small fields (strings, buffers, offsets).
        let snap: CsrSnapshotRkyv =
            rkyv::from_bytes::<CsrSnapshotRkyv, rkyv::rancor::Error>(&backing).ok()?;
        Some(Self::assemble_restored(
            snap,
            out_targets,
            out_labels,
            in_targets,
            in_labels,
            out_weights,
            in_weights,
            out_edge_ids,
            in_edge_ids,
            memory,
        ))
    }

    /// Rebuild edge-id interning maps (always keeping `0 => ""`).
    fn restore_edge_id_interning(persisted: Vec<String>) -> (HashMap<String, u32>, Vec<String>) {
        let mut id_to_edge_id = if persisted.is_empty() {
            vec![String::new()]
        } else {
            persisted
        };
        if !id_to_edge_id[0].is_empty() {
            id_to_edge_id.insert(0, String::new());
        }
        let edge_id_to_id = id_to_edge_id
            .iter()
            .enumerate()
            .map(|(i, s)| (s.clone(), i as u32))
            .collect();
        (edge_id_to_id, id_to_edge_id)
    }

    fn normalize_node_buffers<T>(bufs: Vec<Vec<T>>, node_count: usize) -> Vec<Vec<T>> {
        if bufs.len() == node_count {
            bufs
        } else {
            (0..node_count).map(|_| Vec::new()).collect()
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn assemble_restored(
        snap: CsrSnapshotRkyv,
        out_targets: super::dense_array::DenseArray<u32>,
        out_labels: super::dense_array::DenseArray<u32>,
        in_targets: super::dense_array::DenseArray<u32>,
        in_labels: super::dense_array::DenseArray<u32>,
        out_weights: Option<super::dense_array::DenseArray<f64>>,
        in_weights: Option<super::dense_array::DenseArray<f64>>,
        out_edge_ids: Option<super::dense_array::DenseArray<u32>>,
        in_edge_ids: Option<super::dense_array::DenseArray<u32>>,
        memory: ScopedMemory,
    ) -> Self {
        let node_to_id: HashMap<String, u32> = snap
            .nodes
            .iter()
            .enumerate()
            .map(|(i, n)| (n.clone(), i as u32))
            .collect();
        let label_to_id: HashMap<String, u32> = snap
            .labels
            .iter()
            .enumerate()
            .map(|(i, l)| (l.clone(), i as u32))
            .collect();
        let collection_to_id: HashMap<String, u32> = snap
            .collections
            .iter()
            .enumerate()
            .map(|(i, c)| (c.clone(), i as u32))
            .collect();
        let (edge_id_to_id, id_to_edge_id) = Self::restore_edge_id_interning(snap.edge_ids);
        let node_count = snap.nodes.len();
        let access_counts = (0..node_count)
            .map(|_| std::sync::atomic::AtomicU32::new(0))
            .collect();
        let buffer_out_weights = Self::normalize_node_buffers(snap.buffer_out_weights, node_count);
        let buffer_in_weights = Self::normalize_node_buffers(snap.buffer_in_weights, node_count);
        let buffer_out_edge_ids =
            Self::normalize_node_buffers(snap.buffer_out_edge_ids, node_count);
        let buffer_in_edge_ids = Self::normalize_node_buffers(snap.buffer_in_edge_ids, node_count);
        let buffer_out_collections =
            Self::normalize_node_buffers(snap.buffer_out_collections, node_count);
        let buffer_in_collections =
            Self::normalize_node_buffers(snap.buffer_in_collections, node_count);
        let collection_count = snap.collections.len();
        let RestoredSurrogates {
            collection_surrogates,
            surrogate_to_local,
        } = Self::restore_surrogates(snap.collection_surrogates, collection_count, node_count);

        Self {
            node_to_id,
            id_to_node: snap.nodes,
            label_to_id,
            id_to_label: snap.labels,
            collection_to_id,
            id_to_collection: snap.collections,
            edge_id_to_id,
            id_to_edge_id,
            out_offsets: snap.out_offsets,
            out_targets,
            out_labels,
            out_collections: snap.out_collections,
            out_weights,
            out_edge_ids,
            in_offsets: snap.in_offsets,
            in_targets,
            in_labels,
            in_collections: snap.in_collections,
            in_weights,
            in_edge_ids,
            buffer_out: snap.buffer_out,
            buffer_in: snap.buffer_in,
            buffer_out_weights,
            buffer_in_weights,
            buffer_out_edge_ids,
            buffer_in_edge_ids,
            buffer_out_collections,
            buffer_in_collections,
            deleted_edges: snap.deleted.into_iter().collect(),
            has_weights: snap.has_weights,
            has_edge_ids: snap.has_edge_ids,
            node_label_bits: vec![0; node_count],
            node_label_to_id: HashMap::new(),
            node_label_names: Vec::new(),
            collection_surrogates,
            surrogate_to_local,
            access_counts,
            query_epoch: 0,
            partition_tag: crate::csr::local_node_id::next_partition_tag(),
            memory,
            rebuild_journal: None,
        }
    }

    /// Rebuild the per-collection surrogate map and its reverse index from a
    /// snapshot, dropping any zero or out-of-range entries.
    fn restore_surrogates(
        persisted: Vec<(u32, u32, u32)>,
        collection_count: usize,
        node_count: usize,
    ) -> RestoredSurrogates {
        let mut collection_surrogates = HashMap::with_capacity(persisted.len());
        let mut surrogate_to_local = HashMap::with_capacity(persisted.len());
        for (cid, local, raw) in persisted {
            if raw == 0 || (cid as usize) >= collection_count || (local as usize) >= node_count {
                continue;
            }
            collection_surrogates.insert((cid, local), raw);
            surrogate_to_local.insert(raw, (cid, local));
        }
        RestoredSurrogates {
            collection_surrogates,
            surrogate_to_local,
        }
    }

    /// Reconstruct CsrIndex from deserialized snapshot fields.
    #[cfg(not(target_endian = "little"))]
    fn from_snapshot_fields(mut snap: CsrSnapshotRkyv, memory: ScopedMemory) -> Self {
        let out_targets = std::mem::take(&mut snap.out_targets).into();
        let out_labels = std::mem::take(&mut snap.out_labels).into();
        let in_targets = std::mem::take(&mut snap.in_targets).into();
        let in_labels = std::mem::take(&mut snap.in_labels).into();
        let out_weights = snap.out_weights.take().map(Into::into);
        let in_weights = snap.in_weights.take().map(Into::into);
        let out_edge_ids = snap.out_edge_ids.take().map(Into::into);
        let in_edge_ids = snap.in_edge_ids.take().map(Into::into);
        Self::assemble_restored(
            snap,
            out_targets,
            out_labels,
            in_targets,
            in_labels,
            out_weights,
            in_weights,
            out_edge_ids,
            in_edge_ids,
            memory,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::csr::index::Direction;
    use crate::test_support::test_memory;

    #[test]
    fn checkpoint_roundtrip_unweighted() {
        let mut csr = CsrIndex::new(test_memory());
        csr.add_edge("a", "KNOWS", "b").unwrap();
        csr.add_edge("b", "KNOWS", "c").unwrap();
        csr.compact()
            .expect("test governor ceiling covers this reservation");

        let bytes = csr
            .checkpoint_to_bytes()
            .expect("test governor ceiling covers this reservation");
        let restored = CsrIndex::from_checkpoint(&bytes, test_memory())
            .expect("roundtrip")
            .unwrap();
        assert_eq!(restored.node_count(), 3);
        assert_eq!(restored.edge_count(), 2);
        assert!(!restored.has_weights());

        let n = restored.neighbors("a", &["KNOWS"], Direction::Out);
        assert_eq!(n.len(), 1);
        assert_eq!(n[0].1, "b");
    }

    #[test]
    fn checkpoint_roundtrip_weighted() {
        let mut csr = CsrIndex::new(test_memory());
        csr.add_edge_weighted("a", "R", "b", 2.5).unwrap();
        csr.add_edge_weighted("b", "R", "c", 7.0).unwrap();
        csr.add_edge("c", "R", "d").unwrap();
        csr.compact()
            .expect("test governor ceiling covers this reservation");

        let bytes = csr
            .checkpoint_to_bytes()
            .expect("test governor ceiling covers this reservation");
        let restored = CsrIndex::from_checkpoint(&bytes, test_memory())
            .expect("roundtrip")
            .unwrap();
        assert!(restored.has_weights());
        assert_eq!(restored.edge_weight("a", "R", "b"), Some(2.5));
        assert_eq!(restored.edge_weight("b", "R", "c"), Some(7.0));
        assert_eq!(restored.edge_weight("c", "R", "d"), Some(1.0));
    }

    #[test]
    fn checkpoint_roundtrip_with_buffer() {
        let mut csr = CsrIndex::new(test_memory());
        csr.add_edge("a", "L", "b").unwrap();
        // Don't compact — edges in buffer.
        let bytes = csr
            .checkpoint_to_bytes()
            .expect("test governor ceiling covers this reservation");
        let restored = CsrIndex::from_checkpoint(&bytes, test_memory())
            .expect("roundtrip")
            .unwrap();
        assert_eq!(restored.edge_count(), 1);
    }

    #[test]
    fn golden_header_layout() {
        let mut csr = CsrIndex::new(test_memory());
        csr.add_edge("a", "KNOWS", "b").unwrap();
        let bytes = csr
            .checkpoint_to_bytes()
            .expect("test governor ceiling covers this reservation");
        // Magic at bytes[0..6].
        assert_eq!(&bytes[0..6], b"RKCS1\0");
        // Version byte at bytes[6].
        assert_eq!(bytes[6], super::CSR_FORMAT_VERSION);
        // rkyv payload follows immediately.
        assert!(bytes.len() > 7);
    }

    #[test]
    fn version_mismatch_returns_error() {
        let mut csr = CsrIndex::new(test_memory());
        csr.add_edge("a", "KNOWS", "b").unwrap();
        let mut bytes = csr
            .checkpoint_to_bytes()
            .expect("test governor ceiling covers this reservation");
        // Corrupt the version byte to an unsupported value.
        bytes[6] = 0;
        match CsrIndex::from_checkpoint(&bytes, test_memory()) {
            Err(CsrCheckpointError::UnsupportedVersion { found, expected }) => {
                assert_eq!(found, 0);
                assert_eq!(expected, super::CSR_FORMAT_VERSION);
            }
            Err(other) => panic!("unexpected error: {other}"),
            Ok(_) => panic!("expected UnsupportedVersion error, got Ok"),
        }
    }

    #[test]
    fn checkpoint_v2_roundtrips_per_collection_surrogates() {
        use nodedb_types::Surrogate;

        let mut csr = CsrIndex::new(test_memory());
        csr.add_edge_in_collection("a", "LINK", "c", "x1").unwrap();
        csr.add_edge_in_collection("a", "LINK", "c", "x2").unwrap();
        csr.set_node_surrogate("x1", "a", Surrogate::new(10));
        csr.set_node_surrogate("x1", "c", Surrogate::new(20));
        csr.set_node_surrogate("x2", "a", Surrogate::new(110));
        csr.set_node_surrogate("x2", "c", Surrogate::new(120));
        csr.compact()
            .expect("test governor ceiling covers this reservation");

        let bytes = csr
            .checkpoint_to_bytes()
            .expect("test governor ceiling covers this reservation");
        assert_eq!(bytes[6], CSR_FORMAT_VERSION);

        let restored = CsrIndex::from_checkpoint(&bytes, test_memory())
            .expect("roundtrip")
            .unwrap();
        assert_eq!(restored.node_surrogate("x1", "a"), Some(Surrogate::new(10)));
        assert_eq!(restored.node_surrogate("x1", "c"), Some(Surrogate::new(20)));
        assert_eq!(
            restored.node_surrogate("x2", "a"),
            Some(Surrogate::new(110))
        );
        assert_eq!(
            restored.node_surrogate("x2", "c"),
            Some(Surrogate::new(120))
        );
        assert_eq!(
            restored.node_id_for_surrogate("x1", Surrogate::new(10)),
            Some("a")
        );
        assert_eq!(
            restored.node_id_for_surrogate("x2", Surrogate::new(10)),
            None
        );
        assert_eq!(
            restored.node_id_for_surrogate("x2", Surrogate::new(110)),
            Some("a")
        );
        assert_eq!(
            restored.node_id_for_surrogate("x1", Surrogate::new(110)),
            None
        );
    }
}
