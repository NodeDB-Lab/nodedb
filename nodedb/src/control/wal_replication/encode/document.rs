// SPDX-License-Identifier: BUSL-1.1

//! Encode `PhysicalPlan::Document` variants into `ReplicatedWrite`.
//!
//! A document write that maintains a derived total carries the join-key →
//! target-surrogate resolution, copied onto the record so no applier re-derives it.

use super::super::types::{BalanceDeltaFields, ReplicatedSumTarget, ReplicatedWrite};
use nodedb_physical::physical_plan::{
    DocumentResolvedMutation, ResolvedSumTarget, UpdateValue, ValidTimeBounds, ValidTimeChange,
};
use nodedb_types::Surrogate;

/// `resolved_sum_targets` + `deferred_sum_targets` bundled for `point_insert`
/// — plain positional arguments there exceed clippy's arity lint once
/// `returning` joins the signature.
pub(super) struct SumFields<'a> {
    pub resolved: &'a [ResolvedSumTarget],
    pub deferred: &'a [String],
}

/// The RETURNING wire pair, already msgpack-encoded by `encode_returning` /
/// left raw for `rls_filters` — see `ReplicatedWrite::PointPut::returning`.
/// Bundled for the same arity reason as `SumFields`.
pub(super) struct WireReturning<'a> {
    pub returning: Option<Vec<u8>>,
    pub rls_filters: &'a [u8],
}

/// Public projection and authenticated policy of a materialized document write.
pub(super) struct WirePut<'a> {
    pub returning: WireReturning<'a>,
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
}

/// Flatten a plan's resolution into the authoritative wire shape (`Surrogate`
/// travels as bare `u32`, like every other identity on this wire).
pub(super) fn wire_target_bindings(resolved: &[ResolvedSumTarget]) -> Vec<ReplicatedSumTarget> {
    resolved
        .iter()
        .map(|entry| ReplicatedSumTarget {
            target_collection: entry.target_collection.clone(),
            join_value: entry.join_value.clone(),
            surrogate: entry.surrogate.as_u32(),
        })
        .collect()
}

/// The body a put stores and the valid-time change it makes. Bundled for
/// the same arity reason as `SumFields`.
pub(super) struct PutBody<'a> {
    pub value: &'a [u8],
    pub valid_time: ValidTimeChange,
    pub expected_version: Option<u64>,
}

pub(super) fn point_put(
    collection: &str,
    document_id: &str,
    body: PutBody<'_>,
    surrogate: u32,
    resolved_sum_targets: &[ResolvedSumTarget],
    fields: WirePut<'_>,
) -> ReplicatedWrite {
    match body.expected_version {
        Some(expected_version) => ReplicatedWrite::PointPutIfVersion {
            collection: collection.to_owned(),
            document_id: document_id.to_owned(),
            value: body.value.to_vec(),
            surrogate,
            resolved_sum_targets: wire_target_bindings(resolved_sum_targets),
            returning: fields.returning.returning,
            rls_filters: fields.returning.rls_filters.to_vec(),
            rls_write_check: fields.rls_write_check.clone(),
            valid_time: body.valid_time,
            expected_version,
        },
        None => ReplicatedWrite::PointPut {
            collection: collection.to_owned(),
            document_id: document_id.to_owned(),
            value: body.value.to_vec(),
            surrogate,
            resolved_sum_targets: wire_target_bindings(resolved_sum_targets),
            returning: fields.returning.returning,
            rls_filters: fields.returning.rls_filters.to_vec(),
            rls_write_check: fields.rls_write_check.clone(),
            valid_time: body.valid_time,
        },
    }
}

/// How an inserted row meets a present key, and the valid interval its
/// version takes. Bundled for the same arity reason as `SumFields`.
pub(super) struct InsertIntent {
    pub if_absent: bool,
    pub valid_time: ValidTimeBounds,
}

pub(super) fn point_insert(
    collection: &str,
    document_id: &str,
    value: &[u8],
    intent: InsertIntent,
    surrogate: u32,
    sums: SumFields<'_>,
    fields: WirePut<'_>,
) -> ReplicatedWrite {
    ReplicatedWrite::PointInsert {
        collection: collection.to_owned(),
        document_id: document_id.to_owned(),
        value: value.to_vec(),
        if_absent: intent.if_absent,
        surrogate,
        resolved_sum_targets: wire_target_bindings(sums.resolved),
        deferred_sum_targets: sums.deferred.to_vec(),
        returning: fields.returning.returning,
        rls_filters: fields.returning.rls_filters.to_vec(),
        rls_write_check: fields.rls_write_check.clone(),
        valid_time: intent.valid_time,
    }
}

pub(super) fn point_delete(
    collection: &str,
    document_id: &str,
    surrogate: Option<u32>,
    resolved_sum_targets: &[ResolvedSumTarget],
    returning: Option<Vec<u8>>,
    rls_filters: &[u8],
) -> ReplicatedWrite {
    ReplicatedWrite::PointDelete {
        collection: collection.to_owned(),
        document_id: document_id.to_owned(),
        surrogate,
        resolved_sum_targets: wire_target_bindings(resolved_sum_targets),
        returning,
        rls_filters: rls_filters.to_vec(),
    }
}

/// The SET clause of an update record: field assignments and the
/// valid-time change apart from them.
pub(super) struct UpdateFields<'a> {
    pub updates: &'a [(String, UpdateValue)],
    pub valid_time: ValidTimeChange,
}

pub(super) fn point_update(
    collection: &str,
    document_id: &str,
    set: UpdateFields<'_>,
    surrogate: Option<u32>,
    resolved_sum_targets: &[ResolvedSumTarget],
    returning: WireReturning<'_>,
    declared_primary_key: Option<&str>,
) -> ReplicatedWrite {
    ReplicatedWrite::PointUpdate {
        collection: collection.to_owned(),
        document_id: document_id.to_owned(),
        updates: set.updates.to_vec(),
        surrogate,
        resolved_sum_targets: wire_target_bindings(resolved_sum_targets),
        returning: returning.returning,
        rls_filters: returning.rls_filters.to_vec(),
        declared_primary_key: declared_primary_key.map(str::to_owned),
        valid_time: set.valid_time,
    }
}

/// What an upsert record does on a present key, and the valid time of each
/// branch.
pub(super) struct UpsertConflict<'a> {
    pub on_conflict_updates: &'a [(String, UpdateValue)],
    pub valid_time: Option<ValidTimeBounds>,
    pub on_conflict_valid_time: ValidTimeChange,
}

pub(super) fn upsert(
    collection: &str,
    document_id: &str,
    value: &[u8],
    conflict: UpsertConflict<'_>,
    surrogate: u32,
    resolved_sum_targets: &[ResolvedSumTarget],
    returning: WireReturning<'_>,
) -> ReplicatedWrite {
    ReplicatedWrite::DocUpsert {
        collection: collection.to_owned(),
        document_id: document_id.to_owned(),
        value: value.to_vec(),
        on_conflict_updates: conflict.on_conflict_updates.to_vec(),
        surrogate,
        resolved_sum_targets: wire_target_bindings(resolved_sum_targets),
        returning: returning.returning,
        rls_filters: returning.rls_filters.to_vec(),
        valid_time: conflict.valid_time,
        on_conflict_valid_time: conflict.on_conflict_valid_time,
    }
}

/// The rows of a page record: `(document_id, value)` pairs, one surrogate
/// per row, and the valid interval each row names.
pub(super) struct PageRows<'a> {
    pub documents: &'a [(String, Vec<u8>)],
    pub surrogates: &'a [Surrogate],
    pub valid_times: &'a [Option<ValidTimeBounds>],
}

pub(super) fn batch_upsert(
    collection: &str,
    rows: PageRows<'_>,
    on_conflict_updates: &[(String, UpdateValue)],
    on_conflict_valid_time: ValidTimeChange,
    resolved_sum_targets: &[ResolvedSumTarget],
    returning: WireReturning<'_>,
) -> ReplicatedWrite {
    ReplicatedWrite::DocBatchUpsert {
        collection: collection.to_owned(),
        documents: rows.documents.to_vec(),
        surrogates: rows.surrogates.iter().map(|s| s.as_u32()).collect(),
        on_conflict_updates: on_conflict_updates.to_vec(),
        resolved_sum_targets: wire_target_bindings(resolved_sum_targets),
        returning: returning.returning,
        rls_filters: returning.rls_filters.to_vec(),
        valid_times: rows.valid_times.to_vec(),
        on_conflict_valid_time,
    }
}

/// The rows of a batch insert record, how a present key is judged, and the
/// valid interval of each row.
pub(super) struct BatchRows<'a> {
    pub documents: &'a [(String, Vec<u8>)],
    pub surrogates: &'a [Surrogate],
    pub if_absent: bool,
    pub valid_times: &'a [ValidTimeBounds],
}

pub(super) fn batch_insert(
    collection: &str,
    rows: BatchRows<'_>,
    resolved_sum_targets: &[ResolvedSumTarget],
    deferred_sum_targets: &[String],
    fields: WirePut<'_>,
) -> ReplicatedWrite {
    let BatchRows {
        documents,
        surrogates,
        if_absent,
        valid_times,
    } = rows;
    ReplicatedWrite::DocBatchInsert {
        collection: collection.to_owned(),
        documents: documents.to_vec(),
        surrogates: surrogates.iter().map(|s| s.as_u32()).collect(),
        if_absent,
        resolved_sum_targets: wire_target_bindings(resolved_sum_targets),
        deferred_sum_targets: deferred_sum_targets.to_vec(),
        returning: fields.returning.returning,
        rls_filters: fields.returning.rls_filters.to_vec(),
        rls_write_check: fields.rls_write_check.clone(),
        valid_times: valid_times.to_vec(),
    }
}

/// Replicates as a plain `DocTruncate` entry: clearing is idempotent, so every
/// replica safely re-executes it. The balance cleared rows fed isn't re-derivable,
/// so its resolution rides along.
pub(super) fn truncate(
    collection: &str,
    restart_identity: bool,
    resolved_sum_targets: &[ResolvedSumTarget],
    declared_primary_key: Option<&str>,
) -> ReplicatedWrite {
    ReplicatedWrite::DocTruncate {
        collection: collection.to_owned(),
        restart_identity,
        resolved_sum_targets: wire_target_bindings(resolved_sum_targets),
        declared_primary_key: declared_primary_key.map(str::to_owned),
    }
}

/// Single-shard bulk predicate writes replicate as a plain `BulkDml` entry: each
/// replica re-scans local state at the committed log position and applies the
/// predicate deterministically. An OLLP-prepared plan is Calvin's, not encoded here.
pub(super) fn bulk_delete(
    collection: &str,
    filters: &[u8],
    resolved_sum_targets: &[ResolvedSumTarget],
    returning: Option<Vec<u8>>,
    rls_filters: &[u8],
    declared_primary_key: Option<&str>,
) -> ReplicatedWrite {
    ReplicatedWrite::BulkDml {
        collection: collection.to_owned(),
        filters: filters.to_vec(),
        is_update: false,
        updates: Vec::new(),
        resolved_sum_targets: wire_target_bindings(resolved_sum_targets),
        returning,
        rls_filters: rls_filters.to_vec(),
        declared_primary_key: declared_primary_key.map(str::to_owned),
        valid_time: ValidTimeChange::default(),
    }
}

pub(super) fn bulk_update(
    collection: &str,
    filters: &[u8],
    set: UpdateFields<'_>,
    resolved_sum_targets: &[ResolvedSumTarget],
    returning: Option<Vec<u8>>,
    rls_filters: &[u8],
    declared_primary_key: Option<&str>,
) -> ReplicatedWrite {
    ReplicatedWrite::BulkDml {
        collection: collection.to_owned(),
        filters: filters.to_vec(),
        is_update: true,
        updates: set.updates.to_vec(),
        resolved_sum_targets: wire_target_bindings(resolved_sum_targets),
        returning,
        rls_filters: rls_filters.to_vec(),
        declared_primary_key: declared_primary_key.map(str::to_owned),
        valid_time: set.valid_time,
    }
}

/// Encode a resolved document write: every row mutation the Control Plane
/// decided, plus the reply. Nothing is re-derived — bodies are pre-encode
/// MessagePack and preconditions are raw stored bytes, so every replica agrees.
pub(super) fn resolved_write(
    mutations: &[DocumentResolvedMutation],
    response_payload: &[u8],
) -> ReplicatedWrite {
    use super::super::types::DocumentResolvedMutationWire as W;

    ReplicatedWrite::DocumentResolvedWrite {
        mutations: mutations
            .iter()
            .map(|m| match m {
                DocumentResolvedMutation::Put {
                    collection,
                    document_id,
                    surrogate,
                    // Decode re-derives this from `document_id.as_bytes()`.
                    pk_bytes: _,
                    value,
                    precondition,
                    precondition_valid_time,
                    resolved_sum_targets,
                    valid_time,
                } => W::Put {
                    collection: collection.as_str().to_owned(),
                    document_id: document_id.clone(),
                    surrogate: surrogate.as_u32(),
                    value: value.clone(),
                    precondition: precondition.clone(),
                    precondition_valid_time: *precondition_valid_time,
                    resolved_sum_targets: wire_target_bindings(resolved_sum_targets),
                    valid_time: *valid_time,
                },
                DocumentResolvedMutation::Delete {
                    collection,
                    document_id,
                    surrogate,
                    // Decode re-derives this from `document_id.as_bytes()`.
                    pk_bytes: _,
                    precondition,
                    precondition_valid_time,
                    resolved_sum_targets,
                } => W::Delete {
                    collection: collection.as_str().to_owned(),
                    document_id: document_id.clone(),
                    surrogate: surrogate.as_u32(),
                    precondition: precondition.clone(),
                    precondition_valid_time: *precondition_valid_time,
                    resolved_sum_targets: wire_target_bindings(resolved_sum_targets),
                },
            })
            .collect(),
        response_payload: response_payload.to_vec(),
    }
}

/// Replicates as the delta it is, modelled on `KvIncr`: each replica applies it
/// once in log order onto its own prior balance. The decimal travels as a
/// string because `f64` is lossy past 15 significant digits.
pub(super) fn apply_balance_delta(fields: BalanceDeltaFields<'_>) -> ReplicatedWrite {
    ReplicatedWrite::ApplyBalanceDelta {
        collection: fields.collection.to_owned(),
        document_id: fields.document_id.to_owned(),
        surrogate: fields.surrogate,
        column: fields.column.to_owned(),
        delta: fields.delta.to_owned(),
        join_column: fields.join_column.to_owned(),
        join_value: fields.join_value.to_owned(),
        declared_primary_key: fields.declared_primary_key.map(str::to_owned),
    }
}
