// SPDX-License-Identifier: BUSL-1.1

//! How the rows of a KV read name their key in a clone read.
//!
//! A plain KV scan row carries a `key` cell. When the stored body holds its
//! own `key` field, the cell is that field, not the real KV key. A native put
//! stores its body raw, so the two can differ. A clone read therefore names
//! each KV row through a channel no body writes. That channel is an envelope
//! `id`, or the key a point read names in its plan.

use nodedb_physical::physical_plan::{KvOp, PhysicalPlan, QueryOp, SortKeySpec};
use nodedb_types::{QualifiedCollection, SystemTimeScope};

/// The fields of a KV scan that answers bare rows.
pub(super) struct PlainKvScan<'a> {
    pub collection: &'a QualifiedCollection,
    pub cursor: &'a [u8],
    pub count: usize,
    pub filters: &'a [u8],
    pub rls_filters: &'a [u8],
    pub projection: &'a [String],
    pub computed_columns: &'a [u8],
    pub match_pattern: Option<&'a String>,
    pub sort_keys: &'a [SortKeySpec],
    pub surrogate_ceiling: Option<u32>,
    pub system_time: SystemTimeScope,
}

/// The rows one KV op answers, by the channel that names their key.
pub(super) enum KvRead<'a> {
    /// Bare rows. Their `key` cell can be a body field.
    PlainScan(PlainKvScan<'a>),
    /// Stamped envelopes. Each envelope `id` is the entry's own key.
    EnvelopeScan,
    /// The one row of the key the plan names.
    Point(&'a [u8]),
    /// `{key, value}` rows. The response shaper pairs each with a plan key.
    Batch,
    /// No keyed rows: a write, an index op, or a counter read.
    Unkeyed,
}

/// The KV op `plan` reads, seen through its gather and post-process
/// wrappers. `None` when the plan reads another engine.
pub(super) fn kv_leaf(plan: &PhysicalPlan) -> Option<&KvOp> {
    match plan {
        PhysicalPlan::Kv(op) => Some(op),
        PhysicalPlan::Query(QueryOp::Exchange(op)) => kv_leaf(&op.child),
        PhysicalPlan::Query(QueryOp::PostProcess { input, .. }) => kv_leaf(input),
        PhysicalPlan::Query(_)
        | PhysicalPlan::Vector(_)
        | PhysicalPlan::Graph(_)
        | PhysicalPlan::Document(_)
        | PhysicalPlan::Text(_)
        | PhysicalPlan::Columnar(_)
        | PhysicalPlan::Timeseries(_)
        | PhysicalPlan::Spatial(_)
        | PhysicalPlan::Crdt(_)
        | PhysicalPlan::Meta(_)
        | PhysicalPlan::Array(_)
        | PhysicalPlan::ClusterArray(_)
        | PhysicalPlan::ClusterEvent(_) => None,
    }
}

/// Classify the rows `op` answers.
pub(super) fn kv_read(op: &KvOp) -> KvRead<'_> {
    match op {
        KvOp::Scan {
            collection,
            cursor,
            count,
            filters,
            rls_filters,
            projection,
            computed_columns,
            match_pattern,
            sort_keys,
            surrogate_ceiling,
            system_time,
            sync_envelopes: false,
        } => KvRead::PlainScan(PlainKvScan {
            collection,
            cursor,
            count: *count,
            filters,
            rls_filters,
            projection,
            computed_columns,
            match_pattern: match_pattern.as_ref(),
            sort_keys,
            surrogate_ceiling: *surrogate_ceiling,
            system_time: *system_time,
        }),
        KvOp::Scan {
            sync_envelopes: true,
            ..
        } => KvRead::EnvelopeScan,
        KvOp::Get { key, .. } => KvRead::Point(key),
        KvOp::BatchGet { .. } => KvRead::Batch,
        KvOp::Put { .. }
        | KvOp::Insert { .. }
        | KvOp::InsertIfAbsent { .. }
        | KvOp::InsertOnConflictUpdate { .. }
        | KvOp::Delete { .. }
        | KvOp::Expire { .. }
        | KvOp::Persist { .. }
        | KvOp::GetTtl { .. }
        | KvOp::BatchPut { .. }
        | KvOp::RegisterIndex { .. }
        | KvOp::DropIndex { .. }
        | KvOp::FieldGet { .. }
        | KvOp::FieldSet { .. }
        | KvOp::Truncate { .. }
        | KvOp::Incr { .. }
        | KvOp::IncrFloat { .. }
        | KvOp::Cas { .. }
        | KvOp::GetSet { .. }
        | KvOp::Transfer { .. }
        | KvOp::TransferItem { .. }
        | KvOp::RegisterSortedIndex { .. }
        | KvOp::DropSortedIndex { .. }
        | KvOp::SortedIndexRank { .. }
        | KvOp::SortedIndexTopK { .. }
        | KvOp::SortedIndexRange { .. }
        | KvOp::SortedIndexCount { .. }
        | KvOp::SortedIndexScore { .. }
        | KvOp::SortedIndexTxnRead { .. }
        | KvOp::MaterializeScan { .. }
        | KvOp::ResolveWrite(_)
        | KvOp::ResolvedWrite { .. }
        | KvOp::PredicateUpdate { .. }
        | KvOp::PredicateDelete { .. } => KvRead::Unkeyed,
    }
}

/// How the tombstone filters name the rows of one source read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SourceRows<'a> {
    /// Rows of a non-KV engine. A hex `id` names the storage surrogate.
    Surrogate,
    /// KV envelopes, named by their `id`.
    KvEnvelope,
    /// One KV row, named by the plan key.
    KvPoint(&'a [u8]),
    /// KV `{key, value}` rows, named by the `key` the shaper pairs.
    KvBatch,
}

/// How the rows of the source read `plan` are named.
///
/// # Errors
///
/// A KV source read whose rows carry no reliable key. The clone read turns
/// every plain KV scan into an envelope scan first, so this is a broken plan.
pub(super) fn source_rows(plan: &PhysicalPlan) -> crate::Result<SourceRows<'_>> {
    let Some(op) = kv_leaf(plan) else {
        return Ok(SourceRows::Surrogate);
    };
    match kv_read(op) {
        KvRead::EnvelopeScan => Ok(SourceRows::KvEnvelope),
        KvRead::Point(key) => Ok(SourceRows::KvPoint(key)),
        KvRead::Batch => Ok(SourceRows::KvBatch),
        KvRead::PlainScan(_) | KvRead::Unkeyed => Err(crate::Error::Internal {
            detail: "clone read: a KV source read names no row key; a plain KV scan reads \
                     through the clone as an envelope scan"
                .into(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_physical::physical_plan::{ExchangeMode, ExchangeOp};

    fn scan(sync_envelopes: bool) -> PhysicalPlan {
        PhysicalPlan::Kv(KvOp::Scan {
            collection: QualifiedCollection::new(nodedb_types::DatabaseId::new(1025), "kv"),
            cursor: Vec::new(),
            count: usize::MAX,
            filters: Vec::new(),
            rls_filters: Vec::new(),
            projection: Vec::new(),
            computed_columns: Vec::new(),
            match_pattern: None,
            sort_keys: Vec::new(),
            surrogate_ceiling: None,
            system_time: SystemTimeScope::Current,
            sync_envelopes,
        })
    }

    fn gather(child: PhysicalPlan) -> PhysicalPlan {
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child: Box::new(child),
            mode: ExchangeMode::Gather {
                as_aggregate: false,
            },
        }))
    }

    /// A KV source never takes the document surrogate filter, gathered or
    /// not. Its envelope rows name themselves by `id`.
    #[test]
    fn a_kv_source_is_never_read_by_surrogate() {
        assert_eq!(
            source_rows(&gather(scan(true))).expect("rows"),
            SourceRows::KvEnvelope
        );
        assert_eq!(
            source_rows(&scan(true)).expect("rows"),
            SourceRows::KvEnvelope
        );
    }

    /// A plain KV scan as a source is refused: its `key` cell can be a body
    /// field.
    #[test]
    fn a_plain_kv_scan_source_is_refused() {
        assert!(source_rows(&gather(scan(false))).is_err());
    }
}
