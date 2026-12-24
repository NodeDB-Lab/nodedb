// SPDX-License-Identifier: BUSL-1.1

//! Decode `ReplicatedWrite` variants that produce `PhysicalPlan::Kv`.
//!
//! Every surrogate is rebuilt verbatim from the record; `entry.rs` binds the
//! whole plan afterwards.

use std::sync::Arc;

use crate::bridge::envelope::PhysicalPlan;
use crate::types::DatabaseId;
use nodedb_physical::physical_plan::{
    DeclaredColumn, KvBatchIntent, KvCounterShape, KvDeclaredColumns, KvOp, KvTtlMode,
    ReturningSpec,
};
use nodedb_types::sync::wire::SyncProvenance;
use nodedb_types::{QualifiedCollection, RlsWriteCheck};

/// The collection a replicated KV write lands in, and the declared columns
/// the proposer resolved for it.
pub(super) struct Target<'a> {
    pub collection: &'a str,
    pub declared_columns: &'a Arc<Vec<DeclaredColumn>>,
}

impl Target<'_> {
    /// The stored collection name, qualified by `database_id`.
    pub(super) fn qualified(&self, database_id: DatabaseId) -> crate::Result<QualifiedCollection> {
        Ok(QualifiedCollection::from_stored(
            database_id,
            self.collection.to_owned(),
        )?)
    }

    /// The proposer's columns, resolved. The applying replica re-types
    /// under them and never consults its own catalog.
    pub(super) fn columns(&self) -> KvDeclaredColumns {
        KvDeclaredColumns::Resolved(Arc::clone(self.declared_columns))
    }
}

/// A decoded RETURNING projection spec plus the read filters gating it — see
/// `ReplicatedWrite::KvPut::returning`. Bundled — plain positional arguments
/// exceed clippy's arity lint once every KV write function carries it.
pub(super) struct ReturningFields<'a> {
    pub returning: Option<ReturningSpec>,
    pub rls_filters: &'a [u8],
}

/// The row a replicated KV put writes, and the identity it is written under.
pub(super) struct PutFields<'a> {
    pub target: Target<'a>,
    pub key: &'a [u8],
    pub value: &'a [u8],
    pub ttl_ms: u64,
    pub surrogate: u32,
}

pub(super) fn put(
    database_id: DatabaseId,
    put: PutFields<'_>,
    returning: ReturningFields<'_>,
    provenance: Option<SyncProvenance>,
    rls_write_check: &RlsWriteCheck,
) -> crate::Result<PhysicalPlan> {
    let PutFields {
        target,
        key,
        value,
        ttl_ms,
        surrogate,
    } = put;
    let surrogate = nodedb_types::Surrogate::new(surrogate);
    Ok(PhysicalPlan::Kv(KvOp::Put {
        collection: target.qualified(database_id)?,
        declared_columns: target.columns(),
        key: key.to_vec(),
        value: value.to_vec(),
        ttl_ms,
        surrogate,
        rls_write_check: rls_write_check.clone(),
        // Carried on the record — a replay re-executes for the originating request.
        returning: returning.returning,
        rls_filters: returning.rls_filters.to_vec(),
        // Every replica gates the write on the same stream mark.
        provenance,
    }))
}

/// Every plan reconstructed here carries `RlsWriteCheck::already_decided_elsewhere()`
/// — the writing identity isn't available on this node, so re-deciding at
/// recovery time makes it non-deterministic.
pub(super) fn delete(
    database_id: DatabaseId,
    collection: &str,
    keys: &[Vec<u8>],
    returning: ReturningFields<'_>,
    provenance: Option<SyncProvenance>,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Kv(KvOp::Delete {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        keys: keys.to_vec(),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        returning: returning.returning,
        rls_filters: returning.rls_filters.to_vec(),
        provenance,
    }))
}

pub(super) fn insert(
    database_id: DatabaseId,
    row: PutFields<'_>,
    returning: ReturningFields<'_>,
    rls_write_check: &RlsWriteCheck,
) -> crate::Result<PhysicalPlan> {
    let PutFields {
        target,
        key,
        value,
        ttl_ms,
        surrogate,
    } = row;
    let surrogate = nodedb_types::Surrogate::new(surrogate);
    Ok(PhysicalPlan::Kv(KvOp::Insert {
        collection: target.qualified(database_id)?,
        declared_columns: target.columns(),
        key: key.to_vec(),
        value: value.to_vec(),
        ttl_ms,
        surrogate,
        rls_write_check: rls_write_check.clone(),
        // Carried on the record — see `put`.
        returning: returning.returning,
        rls_filters: returning.rls_filters.to_vec(),
    }))
}

/// The stored entry an `INSERT ... ON CONFLICT DO UPDATE` record carries.
pub(super) struct ConflictEntry<'a> {
    pub key: &'a [u8],
    pub value: &'a [u8],
    pub ttl_ms: u64,
    pub zero_ttl: nodedb_physical::physical_plan::KvZeroTtl,
    pub updates: &'a [(String, nodedb_physical::physical_plan::UpdateValue)],
    pub surrogate: u32,
}

pub(super) fn insert_on_conflict_update(
    database_id: DatabaseId,
    target: Target<'_>,
    entry: ConflictEntry<'_>,
    returning: ReturningFields<'_>,
) -> crate::Result<PhysicalPlan> {
    let ConflictEntry {
        key,
        value,
        ttl_ms,
        zero_ttl,
        updates,
        surrogate,
    } = entry;
    let surrogate = nodedb_types::Surrogate::new(surrogate);
    Ok(PhysicalPlan::Kv(KvOp::InsertOnConflictUpdate {
        collection: target.qualified(database_id)?,
        declared_columns: target.columns(),
        key: key.to_vec(),
        value: value.to_vec(),
        ttl_ms,
        zero_ttl,
        updates: updates.to_vec(),
        surrogate,
        // No predicate on replay — see `delete`.
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        // Carried on the record — see `put`.
        returning: returning.returning,
        rls_filters: returning.rls_filters.to_vec(),
    }))
}

/// Decoded batch put payload carried off the replication wire.
pub(super) struct BatchPutFields<'a> {
    pub target: Target<'a>,
    pub entries: &'a [(Vec<u8>, Vec<u8>)],
    pub entry_ttls_ms: Vec<u64>,
    pub intent: KvBatchIntent,
    pub surrogates: &'a [u32],
    pub returning: ReturningFields<'a>,
    pub rls_write_check: &'a RlsWriteCheck,
}

pub(super) fn batch_put(
    database_id: DatabaseId,
    fields: BatchPutFields<'_>,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Kv(KvOp::BatchPut {
        collection: fields.target.qualified(database_id)?,
        declared_columns: fields.target.columns(),
        entries: fields.entries.to_vec(),
        entry_ttls_ms: fields.entry_ttls_ms,
        intent: fields.intent,
        surrogates: fields
            .surrogates
            .iter()
            .map(|&raw| nodedb_types::Surrogate::new(raw))
            .collect(),
        rls_write_check: fields.rls_write_check.clone(),
        // Carried on the record — see `put`.
        returning: fields.returning.returning,
        rls_filters: fields.returning.rls_filters.to_vec(),
    }))
}

pub(super) fn expire(
    database_id: DatabaseId,
    collection: &str,
    key: &[u8],
    ttl_ms: u64,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Kv(KvOp::Expire {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        key: key.to_vec(),
        ttl_ms,
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
    }))
}

pub(super) fn persist(
    database_id: DatabaseId,
    collection: &str,
    key: &[u8],
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Kv(KvOp::Persist {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        key: key.to_vec(),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
    }))
}

pub(super) fn incr(
    database_id: DatabaseId,
    target: Target<'_>,
    key: &[u8],
    delta: i64,
    (ttl_ms, ttl_mode): (u64, KvTtlMode),
    surrogate: u32,
    shape: &KvCounterShape,
) -> crate::Result<PhysicalPlan> {
    let surrogate = nodedb_types::Surrogate::new(surrogate);
    Ok(PhysicalPlan::Kv(KvOp::Incr {
        collection: target.qualified(database_id)?,
        declared_columns: target.columns(),
        key: key.to_vec(),
        delta,
        ttl_ms,
        surrogate,
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        shape: shape.clone(),
        ttl_mode,
    }))
}

pub(super) fn incr_float(
    database_id: DatabaseId,
    target: Target<'_>,
    key: &[u8],
    delta: &str,
    surrogate: u32,
    shape: &KvCounterShape,
) -> crate::Result<PhysicalPlan> {
    let surrogate = nodedb_types::Surrogate::new(surrogate);
    Ok(PhysicalPlan::Kv(KvOp::IncrFloat {
        collection: target.qualified(database_id)?,
        declared_columns: target.columns(),
        key: key.to_vec(),
        delta: delta.to_owned(),
        surrogate,
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        shape: shape.clone(),
    }))
}

pub(super) fn cas(
    database_id: DatabaseId,
    target: Target<'_>,
    key: &[u8],
    expected: &[u8],
    new_value: &[u8],
    surrogate: u32,
) -> crate::Result<PhysicalPlan> {
    let surrogate = nodedb_types::Surrogate::new(surrogate);
    Ok(PhysicalPlan::Kv(KvOp::Cas {
        collection: target.qualified(database_id)?,
        declared_columns: target.columns(),
        key: key.to_vec(),
        expected: expected.to_vec(),
        new_value: new_value.to_vec(),
        surrogate,
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
    }))
}

pub(super) fn get_set(
    database_id: DatabaseId,
    target: Target<'_>,
    key: &[u8],
    new_value: &[u8],
    surrogate: u32,
    rls_filters: &[u8],
) -> crate::Result<PhysicalPlan> {
    let surrogate = nodedb_types::Surrogate::new(surrogate);
    Ok(PhysicalPlan::Kv(KvOp::GetSet {
        collection: target.qualified(database_id)?,
        declared_columns: target.columns(),
        key: key.to_vec(),
        new_value: new_value.to_vec(),
        surrogate,
        // Carried on the record — gated by the originating request's read filters.
        rls_filters: rls_filters.to_vec(),
        // No predicate on replay — see `delete`.
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
    }))
}

/// Fields of the `KvRegisterSortedIndex` wire variant, bundled so
/// [`register_sorted_index`] stays under the `too_many_arguments` clippy
/// threshold.
pub(super) struct RegisterSortedIndexFields<'a> {
    pub(super) collection: &'a str,
    pub(super) index_name: &'a str,
    pub(super) sort_columns: &'a [(String, String)],
    pub(super) key_column: &'a str,
    pub(super) window_type: &'a str,
    pub(super) window_timestamp_column: &'a str,
    pub(super) window_start_ms: u64,
    pub(super) window_end_ms: u64,
}

pub(super) fn register_sorted_index(
    database_id: DatabaseId,
    f: RegisterSortedIndexFields,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Kv(KvOp::RegisterSortedIndex {
        collection: QualifiedCollection::from_stored(database_id, f.collection.to_owned())?,
        index_name: f.index_name.to_owned(),
        sort_columns: f.sort_columns.to_vec(),
        key_column: f.key_column.to_owned(),
        window_type: f.window_type.to_owned(),
        window_timestamp_column: f.window_timestamp_column.to_owned(),
        window_start_ms: f.window_start_ms,
        window_end_ms: f.window_end_ms,
    }))
}

pub(super) fn drop_sorted_index(index_name: &str) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::DropSortedIndex {
        index_name: index_name.to_owned(),
    })
}

/// Reconstruct a `RegisterIndex` plan. No surrogate binding — apply re-runs
/// registration (and, if `backfill`, the scan) live on the follower.
pub(super) fn register_index(
    database_id: DatabaseId,
    collection: &str,
    field: &str,
    field_position: usize,
    backfill: bool,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Kv(KvOp::RegisterIndex {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        field: field.to_owned(),
        field_position,
        backfill,
    }))
}

/// Reconstruct a `DropIndex` plan. Same surrogate-free contract as
/// [`register_index`].
pub(super) fn drop_index(
    database_id: DatabaseId,
    collection: &str,
    field: &str,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Kv(KvOp::DropIndex {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        field: field.to_owned(),
    }))
}

pub(super) fn field_set(
    database_id: DatabaseId,
    target: Target<'_>,
    key: &[u8],
    updates: &[(String, nodedb_physical::physical_plan::UpdateValue)],
    surrogate: u32,
    if_present: bool,
    returning: ReturningFields<'_>,
) -> crate::Result<PhysicalPlan> {
    let surrogate = nodedb_types::Surrogate::new(surrogate);
    Ok(PhysicalPlan::Kv(KvOp::FieldSet {
        collection: target.qualified(database_id)?,
        declared_columns: target.columns(),
        key: key.to_vec(),
        updates: updates.to_vec(),
        surrogate,
        if_present,
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        returning: returning.returning,
        rls_filters: returning.rls_filters.to_vec(),
    }))
}

/// Reconstruct a `Truncate` plan. Same idempotent-replay contract as
/// `document::truncate` — no surrogate binding, whole-collection clear.
pub(super) fn truncate(
    database_id: DatabaseId,
    collection: &str,
    restart_identity: bool,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Kv(KvOp::Truncate {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        restart_identity,
    }))
}

#[cfg(test)]
#[path = "kv_tests.rs"]
mod tests;
