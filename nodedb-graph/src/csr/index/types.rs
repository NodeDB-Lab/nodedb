// SPDX-License-Identifier: Apache-2.0

//! `CsrIndex` struct definition and constructor.
//!
//! Memory layout at scale (1B edges):
//! - Old: `Vec<Vec<(String, u32)>>` ≈ 60 GB (heap String per edge)
//! - New: contiguous `Vec<u32>` offsets + targets + `Vec<u32>` labels ≈ 12 GB
//!
//! Writes accumulate in a mutable buffer (`buffer_out`/`buffer_in`).
//! Reads check both the dense CSR arrays and the mutable buffer.
//! `compact()` merges the buffer into the dense arrays (double-buffered swap).
//!
//! ## Edge Weights
//!
//! Optional `f64` weight per edge stored in parallel arrays. `None` when the
//! graph is entirely unweighted (zero memory overhead). Populated from the
//! `"weight"` edge property at insertion time. Unweighted edges default to 1.0.

use std::collections::{HashMap, HashSet};

use nodedb_mem::ScopedMemory;

use crate::csr::dense_array::DenseArray;

// Re-export shared Direction from nodedb-types.
pub use nodedb_types::graph::Direction;

/// Dense integer CSR adjacency index with interned node IDs and labels.
pub struct CsrIndex {
    // ── Node interning ──
    pub(crate) node_to_id: HashMap<String, u32>,
    pub(crate) id_to_node: Vec<String>,

    // ── Label interning ──
    pub(crate) label_to_id: HashMap<String, u32>,
    pub(crate) id_to_label: Vec<String>,

    // ── Collection interning ──
    //
    // Every edge and every surrogate binding carries the id of the collection
    // it was inserted under. Nodes (and their label bitsets) are shared across
    // collections within a `(database, tenant)` partition while edges and
    // surrogates are collection-scoped. `""` (the empty string) is the reserved
    // "unscoped" collection used by throwaway CSRs built for algorithms / tests
    // via the collection-less `add_edge` / `add_edge_weighted` entry points.
    pub(crate) collection_to_id: HashMap<String, u32>,
    pub(crate) id_to_collection: Vec<String>,

    // ── Dense CSR (read-only between compactions) ──
    //
    // Offsets are `Vec<u32>` (mutable — extended on node creation).
    // Targets/labels/weights use `DenseArray<T>` for zero-copy mmap support:
    // after cold start from rkyv checkpoint, these point directly into the
    // archived buffer with no deserialization. Compaction replaces them with
    // owned Vecs.
    /// `out_offsets[i]..out_offsets[i+1]` = range in `out_targets`/`out_labels`.
    /// Length: `num_nodes + 1`.
    pub(crate) out_offsets: Vec<u32>,
    pub(crate) out_targets: DenseArray<u32>,
    pub(crate) out_labels: DenseArray<u32>,
    /// Parallel outbound edge collection-id array. Same length/order as
    /// `out_targets` / `out_labels`: `out_collections[i]` is the collection id
    /// of the edge whose target/label live at index `i`. Plain `Vec` (not a
    /// zero-copy `DenseArray`) because it is small relative to targets and is
    /// only read on the collection-scoped MATCH / RAG paths.
    pub(crate) out_collections: Vec<u32>,
    /// Parallel edge weight array. `None` if graph has no weighted edges.
    pub(crate) out_weights: Option<DenseArray<f64>>,
    /// Parallel outbound edge-id index array. `None` if all edges have `""`.
    pub(crate) out_edge_ids: Option<DenseArray<u32>>,

    pub(crate) in_offsets: Vec<u32>,
    pub(crate) in_targets: DenseArray<u32>,
    pub(crate) in_labels: DenseArray<u32>,
    /// Parallel inbound edge collection-id array (see `out_collections`).
    pub(crate) in_collections: Vec<u32>,
    /// Parallel inbound edge weight array. `None` if graph has no weighted edges.
    pub(crate) in_weights: Option<DenseArray<f64>>,
    /// Parallel inbound edge-id index array. `None` if all edges have `""`.
    pub(crate) in_edge_ids: Option<DenseArray<u32>>,

    // ── Edge-ID interning ──
    //
    // `id_to_edge_id[0]` is always `""` (the default simple edge). Interned
    // strings map non-empty parallel edge IDs to compact u32 indices.
    pub(crate) edge_id_to_id: HashMap<String, u32>,
    pub(crate) id_to_edge_id: Vec<String>,

    // ── Mutable write buffer ──
    /// Per-node outbound buffer: `buffer_out[node_id]` = `[(label_id, dst_id)]`.
    pub(crate) buffer_out: Vec<Vec<(u32, u32)>>,
    pub(crate) buffer_in: Vec<Vec<(u32, u32)>>,
    /// Per-node outbound weight buffer (parallel to `buffer_out`).
    /// Only populated when `has_weights` is true.
    pub(crate) buffer_out_weights: Vec<Vec<f64>>,
    /// Per-node inbound weight buffer (parallel to `buffer_in`).
    pub(crate) buffer_in_weights: Vec<Vec<f64>>,
    /// Per-node outbound edge-id buffer (parallel to `buffer_out`).
    /// Only populated when `has_edge_ids` is true.
    pub(crate) buffer_out_edge_ids: Vec<Vec<u32>>,
    /// Per-node inbound edge-id buffer (parallel to `buffer_in`).
    /// Only populated when `has_edge_ids` is true.
    pub(crate) buffer_in_edge_ids: Vec<Vec<u32>>,
    /// Per-node outbound collection-id buffer (parallel to `buffer_out`):
    /// `buffer_out_collections[node][k]` is the collection id of the edge
    /// `buffer_out[node][k]`. Always maintained (unlike weights, which are
    /// gated on `has_weights`).
    pub(crate) buffer_out_collections: Vec<Vec<u32>>,
    /// Per-node inbound collection-id buffer (parallel to `buffer_in`).
    pub(crate) buffer_in_collections: Vec<Vec<u32>>,

    /// Edges deleted since last compaction, keyed by full edge identity
    /// `(src, label, dst, collection, edge_id)`. Including collection and
    /// edge_id lets parallel edges and cross-collection copies tombstone
    /// independently.
    pub(crate) deleted_edges: HashSet<(u32, u32, u32, u32, u32)>,

    /// Whether any edge has a non-default weight. When false, weight arrays
    /// are `None` and weight buffers are empty — zero overhead for unweighted graphs.
    pub(crate) has_weights: bool,

    /// Whether any edge has a non-empty parallel edge ID. When false,
    /// `out_edge_ids` / `in_edge_ids` are `None` and buffers stay empty — zero
    /// memory or traversal overhead for simple graphs.
    pub(crate) has_edge_ids: bool,

    // ── Node labels (bitset) ──
    //
    // Each node has a `u64` bitset where bit `i` corresponds to label ID `i`.
    // Supports up to 64 distinct node labels. Labels are interned in
    // `node_label_to_id` / `node_label_names` (separate from edge labels).
    // Used by MATCH pattern `(a:Person)` — filters nodes by label membership.
    pub(crate) node_label_bits: Vec<u64>,
    pub(crate) node_label_to_id: HashMap<String, u8>,
    pub(crate) node_label_names: Vec<String>,

    // ── Surrogate storage ──
    /// Per-collection node surrogate: `(collection_id, local_id)` → global `Surrogate.as_u32()`.
    ///
    /// Populated at `EdgePut` time from the surrogates resolved by the Control
    /// Plane. Absent entries correspond to `Surrogate::ZERO` (unset) and are
    /// treated as not present in any prefilter bitmap.
    pub(crate) collection_surrogates: HashMap<(u32, u32), u32>,
    /// Reverse map: `Surrogate.as_u32()` → `(collection_id, local_id)`. Maintained
    /// in step with `collection_surrogates` by `set_node_surrogate`. Excludes the
    /// zero sentinel. Used by cross-engine fusion (graph RAG) to resolve a
    /// vector-side surrogate to the corresponding graph node name within a
    /// collection.
    pub(crate) surrogate_to_local: HashMap<u32, (u32, u32)>,

    // ── Hot/cold access tracking ──
    /// Per-node access counter: incremented on each neighbor/BFS/path query.
    /// Uses `AtomicU32` so access can be tracked through shared `&self`
    /// references across threads without locking.
    pub(crate) access_counts: Vec<std::sync::atomic::AtomicU32>,
    /// Total queries served since last access counter reset.
    pub(crate) query_epoch: u64,

    /// Unique partition tag assigned at construction. Embedded into
    /// every `LocalNodeId` this index produces; cross-partition use is
    /// caught by comparing tags at API boundaries.
    pub(crate) partition_tag: u32,

    /// Memory scope for budget tracking.
    ///
    /// `compact()`, `checkpoint_to_bytes()`, and `compute_statistics()`
    /// reserve bytes against the bound database, tenant, and `EngineId::Graph`
    /// before allocating and release them on drop via `ReservationToken`.
    pub(crate) memory: ScopedMemory,

    /// Running byte count of buffered edge elements across `buffer_out*`
    /// and `buffer_in*`. Maintained in lockstep with buffer mutations so
    /// [`Self::estimated_memory_bytes`] runs in O(1).
    pub(crate) buffer_bytes: usize,
    /// Running byte count of interned strings across `id_to_node`,
    /// `id_to_label`, `id_to_collection`, `id_to_edge_id`, and `node_label_names`.
    pub(crate) interned_string_bytes: usize,

    /// Mutations recorded while a rebuild of this index runs. `None` when
    /// no rebuild runs. See [`crate::csr::rebuild`].
    pub(crate) rebuild_journal: Option<crate::csr::rebuild::CsrJournal>,
}

/// Estimated memory cost of a single interned `String` entry.
#[inline]
pub(crate) const fn interned_string_entry_bytes(s: &str) -> usize {
    std::mem::size_of::<String>() + s.len()
}

impl CsrIndex {
    /// Create a new `CsrIndex` wired to `memory`.
    ///
    /// Subsequent calls to `compact()`, `checkpoint_to_bytes()`, and
    /// `compute_statistics()` reserve bytes against the bound database,
    /// tenant, and `EngineId::Graph` before allocating and return
    /// `Err(GraphError::MemoryBudget(_))` if the budget is exhausted.
    pub fn new(memory: ScopedMemory) -> Self {
        Self {
            node_to_id: HashMap::new(),
            id_to_node: Vec::new(),
            label_to_id: HashMap::new(),
            id_to_label: Vec::new(),
            collection_to_id: HashMap::new(),
            id_to_collection: Vec::new(),
            out_offsets: vec![0],
            out_targets: DenseArray::default(),
            out_labels: DenseArray::default(),
            out_collections: Vec::new(),
            out_weights: None,
            out_edge_ids: None,
            in_offsets: vec![0],
            in_targets: DenseArray::default(),
            in_labels: DenseArray::default(),
            in_collections: Vec::new(),
            in_weights: None,
            in_edge_ids: None,
            edge_id_to_id: HashMap::from([(String::new(), 0)]),
            id_to_edge_id: vec![String::new()],
            buffer_out: Vec::new(),
            buffer_in: Vec::new(),
            buffer_out_weights: Vec::new(),
            buffer_in_weights: Vec::new(),
            buffer_out_edge_ids: Vec::new(),
            buffer_in_edge_ids: Vec::new(),
            buffer_out_collections: Vec::new(),
            buffer_in_collections: Vec::new(),
            deleted_edges: HashSet::new(),
            has_weights: false,
            has_edge_ids: false,
            node_label_bits: Vec::new(),
            node_label_to_id: HashMap::new(),
            node_label_names: Vec::new(),
            collection_surrogates: HashMap::new(),
            surrogate_to_local: HashMap::new(),
            access_counts: Vec::new(),
            query_epoch: 0,
            partition_tag: crate::csr::local_node_id::next_partition_tag(),
            memory,
            buffer_bytes: 0,
            interned_string_bytes: interned_string_entry_bytes(""),
            rebuild_journal: None,
        }
    }

    #[inline]
    pub(crate) fn record_interned_string(&mut self, s: &str) {
        self.interned_string_bytes += interned_string_entry_bytes(s);
    }

    #[inline]
    pub(crate) fn remove_interned_string(&mut self, s: &str) {
        let bytes = interned_string_entry_bytes(s);
        debug_assert!(self.interned_string_bytes >= bytes);
        self.interned_string_bytes = self.interned_string_bytes.saturating_sub(bytes);
    }

    pub(crate) fn recompute_buffer_bytes(&self) -> usize {
        use std::mem::size_of;
        let pair_bytes: usize = self
            .buffer_out
            .iter()
            .chain(self.buffer_in.iter())
            .map(|b| b.len() * size_of::<(u32, u32)>())
            .sum();
        let coll_eid_bytes: usize = self
            .buffer_out_collections
            .iter()
            .chain(self.buffer_in_collections.iter())
            .chain(self.buffer_out_edge_ids.iter())
            .chain(self.buffer_in_edge_ids.iter())
            .map(|b| b.len() * size_of::<u32>())
            .sum();
        let weight_bytes: usize = self
            .buffer_out_weights
            .iter()
            .chain(self.buffer_in_weights.iter())
            .map(|b| b.len() * size_of::<f64>())
            .sum();
        pair_bytes + coll_eid_bytes + weight_bytes
    }

    pub(crate) fn recompute_interned_string_bytes(&self) -> usize {
        self.id_to_node
            .iter()
            .chain(self.id_to_label.iter())
            .chain(self.id_to_collection.iter())
            .chain(self.id_to_edge_id.iter())
            .chain(self.node_label_names.iter())
            .map(|s| interned_string_entry_bytes(s))
            .sum()
    }

    /// Whether any edge in this index has a non-default (1.0) weight.
    pub fn has_weighted_edges(&self) -> bool {
        self.has_weights
    }

    /// Whether any edge in this index carries a non-empty parallel edge ID.
    pub fn has_parallel_edge_ids(&self) -> bool {
        self.has_edge_ids
    }
}
