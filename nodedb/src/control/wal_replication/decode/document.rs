// SPDX-License-Identifier: BUSL-1.1

//! Decode `ReplicatedWrite` variants that produce `PhysicalPlan::Document`.
//!
//! Materialized-sum resolution is read off the record, never re-derived: the
//! pk → surrogate binding needs an async round-trip to another node's leader,
//! and asking twice can get different answers.
//!
//! Every surrogate is rebuilt verbatim from the record; `entry.rs` binds the
//! whole plan afterwards.

use crate::bridge::envelope::PhysicalPlan;
use crate::control::wal_replication::types::{BalanceDeltaFields, ReplicatedSumTarget};
use crate::types::DatabaseId;
use nodedb_physical::physical_plan::{
    DocumentOp, ResolvedSumTarget, ReturningSpec, UpdateValue, ValidTimeBounds, ValidTimeChange,
};
use nodedb_types::QualifiedCollection;

/// A decoded RETURNING projection spec plus the read filters gating it.
/// Bundled to stay under clippy's arity lint once every point op carries it.
pub(super) struct ReturningFields<'a> {
    pub returning: Option<ReturningSpec>,
    pub rls_filters: &'a [u8],
}

/// Projection and authenticated materialized-row policy carried by a put.
pub(super) struct PutFields<'a> {
    pub returning: ReturningFields<'a>,
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
}

/// Lift the wire resolution back into plan shape.
pub(super) fn plan_targets(wire: &[ReplicatedSumTarget]) -> Vec<ResolvedSumTarget> {
    wire.iter()
        .map(|entry| {
            ResolvedSumTarget::new(
                &entry.target_collection,
                &entry.join_value,
                nodedb_types::Surrogate::new(entry.surrogate),
            )
        })
        .collect()
}

/// A put's body and its valid-time change, bundled for the arity lint.
pub(super) struct PutBody<'a> {
    pub value: &'a [u8],
    pub valid_time: ValidTimeChange,
    pub expected_version: Option<u64>,
}

pub(super) fn point_put(
    database_id: DatabaseId,
    collection: &str,
    document_id: &str,
    body: PutBody<'_>,
    surrogate: u32,
    resolved_sum_targets: &[ReplicatedSumTarget],
    fields: PutFields<'_>,
) -> crate::Result<PhysicalPlan> {
    let pk_bytes = document_id.as_bytes().to_vec();
    Ok(PhysicalPlan::Document(DocumentOp::PointPut {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        document_id: document_id.to_owned(),
        value: body.value.to_vec(),
        valid_time: body.valid_time,
        expected_version: body.expected_version,
        surrogate: nodedb_types::Surrogate::new(surrogate),
        pk_bytes,
        // Carried on the record — a replay re-executes for the originating request.
        returning: fields.returning.returning,
        rls_filters: fields.returning.rls_filters.to_vec(),
        rls_write_check: fields.rls_write_check.clone(),
        // Read off the record — see this module's doc.
        resolved_sum_targets: plan_targets(resolved_sum_targets),
    }))
}

/// The materialized-sum decisions the proposer made, carried on the record.
/// Travel together: the proposer resolved-and-folds or deferred to a sibling
/// task per binding; splitting these risks a double-counted or dropped balance.
pub(super) struct SumDecisions<'a> {
    /// `(target collection, join value)` → target surrogate, resolved by the
    /// node that accepted the statement. Never re-resolved here — see this
    /// module's doc.
    pub resolved: &'a [ReplicatedSumTarget],
    /// Bindings whose delta a sibling task owns, so the inline fold skips them.
    pub deferred: &'a [String],
}

/// `point_insert`'s materialized-sum decisions plus its RETURNING pair,
/// bundled together — plain positional arguments there exceed clippy's arity
/// lint once `returning` joins the signature.
pub(super) struct PointInsertOptions<'a> {
    pub sums: SumDecisions<'a>,
    pub fields: PutFields<'a>,
    /// The valid interval the inserted version takes.
    pub valid_time: ValidTimeBounds,
}

pub(super) fn point_insert(
    database_id: DatabaseId,
    collection: &str,
    document_id: &str,
    value: &[u8],
    if_absent: bool,
    surrogate: u32,
    options: PointInsertOptions<'_>,
) -> crate::Result<PhysicalPlan> {
    let PointInsertOptions {
        sums,
        fields,
        valid_time,
    } = options;
    let SumDecisions {
        resolved: resolved_sum_targets,
        deferred: deferred_sum_targets,
    } = sums;
    Ok(PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        document_id: document_id.to_owned(),
        value: value.to_vec(),
        if_absent,
        surrogate: nodedb_types::Surrogate::new(surrogate),
        // Carried on the record — see `point_put`.
        returning: fields.returning.returning,
        rls_filters: fields.returning.rls_filters.to_vec(),
        rls_write_check: fields.rls_write_check.clone(),
        // Read off the record — see this module's doc.
        resolved_sum_targets: plan_targets(resolved_sum_targets),
        deferred_sum_targets: deferred_sum_targets.to_vec(),
        // Read off the record, so every replica stores the same interval.
        valid_time,
    }))
}

pub(super) fn point_delete(
    database_id: DatabaseId,
    collection: &str,
    document_id: &str,
    surrogate: Option<u32>,
    resolved_sum_targets: &[ReplicatedSumTarget],
    returning: ReturningFields<'_>,
) -> crate::Result<PhysicalPlan> {
    let pk_bytes = document_id.as_bytes().to_vec();
    Ok(PhysicalPlan::Document(DocumentOp::PointDelete {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        document_id: document_id.to_owned(),
        surrogate: surrogate.map(nodedb_types::Surrogate::new),
        pk_bytes,
        // Carried on the record — see `point_put`.
        returning: returning.returning,
        rls_filters: returning.rls_filters.to_vec(),
        // No predicate: writing identity isn't available on a follower; the
        // leader enforces RLS before proposing.
        rls_write_check: nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
        // Read off the record — see this module's doc.
        resolved_sum_targets: plan_targets(resolved_sum_targets),
    }))
}

/// `point_update`'s materialized-sum resolution, its RETURNING pair, and the
/// target's declared primary key, bundled together — plain positional
/// arguments exceed clippy's arity lint.
pub(super) struct PointUpdateExtras<'a> {
    pub resolved_sum_targets: &'a [ReplicatedSumTarget],
    pub returning: ReturningFields<'a>,
    pub declared_primary_key: Option<String>,
    /// The valid-time change of the SET clause.
    pub valid_time: ValidTimeChange,
}

pub(super) fn point_update(
    database_id: DatabaseId,
    collection: &str,
    document_id: &str,
    updates: &[(String, UpdateValue)],
    surrogate: Option<u32>,
    extras: PointUpdateExtras<'_>,
) -> crate::Result<PhysicalPlan> {
    let PointUpdateExtras {
        resolved_sum_targets,
        returning,
        declared_primary_key,
        valid_time,
    } = extras;
    let pk_bytes = document_id.as_bytes().to_vec();
    Ok(PhysicalPlan::Document(DocumentOp::PointUpdate {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        document_id: document_id.to_owned(),
        surrogate: surrogate.map(nodedb_types::Surrogate::new),
        pk_bytes,
        updates: updates.to_vec(),
        // Carried on the record — see `point_put`.
        returning: returning.returning,
        rls_filters: returning.rls_filters.to_vec(),
        // No predicate on replay — see `point_delete`.
        rls_write_check: nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
        // Read off the record — see this module's doc.
        resolved_sum_targets: plan_targets(resolved_sum_targets),
        // Read off the record so this apply enforces NOT NULL on the
        // computed post-image, the same as the proposer's own apply.
        declared_primary_key,
        // Read off the record — see `point_insert`.
        valid_time,
    }))
}

/// `doc_upsert`'s materialized-sum resolution plus its RETURNING pair,
/// bundled together — plain positional arguments there exceed clippy's arity
/// lint once `returning` joins the signature.
pub(super) struct UpsertExtras<'a> {
    pub resolved_sum_targets: &'a [ReplicatedSumTarget],
    pub returning: ReturningFields<'a>,
    /// See `DocumentOp::Upsert::on_conflict_valid_time`.
    pub on_conflict_valid_time: ValidTimeChange,
}

/// The one row a replicated upsert carries: its key, body, surrogate and
/// the valid interval it names.
pub(super) struct UpsertRow<'a> {
    pub document_id: &'a str,
    pub value: &'a [u8],
    pub surrogate: u32,
    pub valid_time: Option<ValidTimeBounds>,
}

pub(super) fn doc_upsert(
    database_id: DatabaseId,
    collection: &str,
    row: UpsertRow<'_>,
    on_conflict_updates: &[(String, UpdateValue)],
    extras: UpsertExtras<'_>,
) -> crate::Result<PhysicalPlan> {
    let UpsertRow {
        document_id,
        value,
        surrogate,
        valid_time,
    } = row;
    let UpsertExtras {
        resolved_sum_targets,
        returning,
        on_conflict_valid_time,
    } = extras;
    Ok(PhysicalPlan::Document(DocumentOp::Upsert {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        document_id: document_id.to_owned(),
        value: value.to_vec(),
        on_conflict_updates: on_conflict_updates.to_vec(),
        surrogate: nodedb_types::Surrogate::new(surrogate),
        // No predicate on replay — see `point_delete`.
        rls_write_check: nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
        // Carried on the record — see `point_put`.
        returning: returning.returning,
        rls_filters: returning.rls_filters.to_vec(),
        // Read off the record — see this module's doc.
        resolved_sum_targets: plan_targets(resolved_sum_targets),
        // Read off the record — see `point_insert`.
        valid_time,
        on_conflict_valid_time,
    }))
}

/// Reconstruct a `BatchUpsert` plan with each row's carried surrogate and
/// valid interval.
pub(super) fn batch_upsert(
    database_id: DatabaseId,
    collection: &str,
    rows: BatchUpsertRows<'_>,
    on_conflict_updates: &[(String, UpdateValue)],
    extras: UpsertExtras<'_>,
) -> crate::Result<PhysicalPlan> {
    let BatchUpsertRows {
        documents,
        surrogates,
        valid_times,
    } = rows;
    // `zip` stops at the shorter side, silently truncating rows with no
    // identity. Refuse here, where the record is visibly malformed.
    if documents.len() != surrogates.len() || documents.len() != valid_times.len() {
        return Err(crate::Error::Serialization {
            format: "replicated_write".into(),
            detail: format!(
                "batch upsert record for '{collection}' carries {} documents, {} \
                 surrogates and {} valid times; every row must carry its own",
                documents.len(),
                surrogates.len(),
                valid_times.len(),
            ),
        });
    }
    let UpsertExtras {
        resolved_sum_targets,
        returning,
        on_conflict_valid_time,
    } = extras;
    Ok(PhysicalPlan::Document(DocumentOp::BatchUpsert {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        documents: documents.to_vec(),
        surrogates: surrogates
            .iter()
            .map(|&raw| nodedb_types::Surrogate::new(raw))
            .collect(),
        on_conflict_updates: on_conflict_updates.to_vec(),
        // No predicate on replay — see `point_delete`.
        rls_write_check: nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
        // Carried on the record — see `point_put`.
        returning: returning.returning,
        rls_filters: returning.rls_filters.to_vec(),
        // Read off the record — see this module's doc.
        resolved_sum_targets: plan_targets(resolved_sum_targets),
        // Read off the record — see `point_insert`.
        valid_times: valid_times.to_vec(),
        on_conflict_valid_time,
    }))
}

/// The rows a replicated batch upsert carries, each with its surrogate and
/// the valid interval it names.
pub(super) struct BatchUpsertRows<'a> {
    pub documents: &'a [(String, Vec<u8>)],
    pub surrogates: &'a [u32],
    pub valid_times: &'a [Option<ValidTimeBounds>],
}

/// The materialized-sum targets a replicated batch insert carries, with the
/// valid interval of each of its rows.
pub(super) struct BatchInsertExtras<'a> {
    pub resolved: &'a [ReplicatedSumTarget],
    pub deferred: &'a [String],
    pub valid_times: &'a [ValidTimeBounds],
}

/// Reconstruct a `BatchInsert` plan with each row's carried surrogate
/// (mirrors `kv::batch_put`).
pub(super) fn batch_insert(
    database_id: DatabaseId,
    collection: &str,
    documents: &[(String, Vec<u8>)],
    surrogates: &[u32],
    if_absent: bool,
    extras: BatchInsertExtras<'_>,
    fields: PutFields<'_>,
) -> crate::Result<PhysicalPlan> {
    let BatchInsertExtras {
        resolved,
        deferred,
        valid_times,
    } = extras;
    // `zip` stops at the shorter side, silently truncating rows with no identity.
    // Refuse here, where the discrepancy is still visibly a malformed record.
    if documents.len() != surrogates.len() || documents.len() != valid_times.len() {
        return Err(crate::Error::Serialization {
            format: "replicated_write".into(),
            detail: format!(
                "batch insert record for '{collection}' carries {} documents, {} \
                 surrogates and {} valid times; every row must carry its own",
                documents.len(),
                surrogates.len(),
                valid_times.len(),
            ),
        });
    }
    Ok(PhysicalPlan::Document(DocumentOp::BatchInsert {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        documents: documents.to_vec(),
        if_absent,
        surrogates: surrogates
            .iter()
            .map(|&raw| nodedb_types::Surrogate::new(raw))
            .collect(),
        // Carried on the record — see `point_put`.
        returning: fields.returning.returning,
        rls_filters: fields.returning.rls_filters.to_vec(),
        rls_write_check: fields.rls_write_check.clone(),
        // Read off the record — see this module's doc.
        resolved_sum_targets: plan_targets(resolved),
        deferred_sum_targets: deferred.to_vec(),
        // Read off the record — see `point_insert`.
        valid_times: valid_times.to_vec(),
    }))
}

/// `bulk_dml`'s materialized-sum resolution, RETURNING pair, and declared
/// primary key, bundled to stay under clippy's arity lint.
pub(super) struct BulkDmlExtras<'a> {
    pub resolved_sum_targets: &'a [ReplicatedSumTarget],
    pub returning: ReturningFields<'a>,
    pub declared_primary_key: Option<String>,
    /// The valid-time change of an update. Unchanged on the delete arm.
    pub valid_time: ValidTimeChange,
}

/// Reconstruct the bulk plan in its plain (non-OLLP) form. `ollp_predicted_surrogates
/// = None` selects the local-scan path — deterministic since Raft log order gives
/// identical prior state across replicas. No surrogate binding needed.
pub(super) fn bulk_dml(
    database_id: DatabaseId,
    collection: &str,
    filters: &[u8],
    is_update: bool,
    updates: &[(String, UpdateValue)],
    extras: BulkDmlExtras<'_>,
) -> crate::Result<PhysicalPlan> {
    let BulkDmlExtras {
        resolved_sum_targets,
        returning,
        declared_primary_key,
        valid_time,
    } = extras;
    // Matches are re-derived locally; target identity is read off the record.
    let resolved_sum_targets = plan_targets(resolved_sum_targets);
    let collection = QualifiedCollection::from_stored(database_id, collection.to_owned())?;
    if is_update {
        Ok(PhysicalPlan::Document(DocumentOp::BulkUpdate {
            collection,
            filters: filters.to_vec(),
            updates: updates.to_vec(),
            // Carried on the record — see `point_put`.
            returning: returning.returning,
            ollp_predicted_surrogates: None,
            ollp_predicted_edges: None,
            rls_filters: returning.rls_filters.to_vec(),
            // No predicate on replay — see `point_delete`.
            rls_write_check: nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
            resolved_sum_targets,
            // Read off the record — see `point_update`.
            declared_primary_key,
            system_time: nodedb_types::SystemTimeScope::Current,
            // Read off the record — see `point_insert`.
            valid_time,
        }))
    } else {
        Ok(PhysicalPlan::Document(DocumentOp::BulkDelete {
            collection,
            filters: filters.to_vec(),
            // Carried on the record — see `point_put`.
            returning: returning.returning,
            ollp_predicted_surrogates: None,
            ollp_predicted_edges: None,
            rls_filters: returning.rls_filters.to_vec(),
            // No predicate on replay — see `point_delete`.
            rls_write_check: nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
            resolved_sum_targets,
            // Read off the record — see `point_update`.
            declared_primary_key,
            system_time: nodedb_types::SystemTimeScope::Current,
            limit: None,
        }))
    }
}

/// Reconstruct a `Truncate` plan. Autocommit-only, idempotent, deterministic —
/// no surrogate binding since there's no per-row identity.
pub(super) fn truncate(
    database_id: DatabaseId,
    collection: &str,
    restart_identity: bool,
    resolved_sum_targets: &[ReplicatedSumTarget],
    declared_primary_key: Option<String>,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Document(DocumentOp::Truncate {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        restart_identity,
        // Read off the record — see this module's doc.
        resolved_sum_targets: plan_targets(resolved_sum_targets),
        declared_primary_key,
    }))
}

/// Reconstruct an `ApplyBalanceDelta` plan. No surrogate binding: the document
/// id here IS the hex surrogate, not a primary key. Idempotent like `KvIncr`.
pub(super) fn apply_balance_delta(
    database_id: DatabaseId,
    fields: BalanceDeltaFields<'_>,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta {
        collection: QualifiedCollection::from_stored(database_id, fields.collection.to_owned())?,
        document_id: fields.document_id.to_owned(),
        surrogate: nodedb_types::Surrogate::new(fields.surrogate),
        column: fields.column.to_owned(),
        delta: fields.delta.to_owned(),
        join_column: fields.join_column.to_owned(),
        join_value: fields.join_value.to_owned(),
        declared_primary_key: fields.declared_primary_key.map(str::to_owned),
    }))
}

#[cfg(test)]
#[path = "document_tests.rs"]
mod tests;
