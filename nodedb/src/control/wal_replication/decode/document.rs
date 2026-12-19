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
mod tests {
    use super::*;
    use crate::control::wal_replication::decode;
    use crate::control::wal_replication::types::{ReplicatedEntry, ReplicatedWrite};
    use crate::types::{DatabaseId, TenantId, VShardId};
    use nodedb_types::{QualifiedCollection, Surrogate};

    /// Decide + encode in one call, so each test names only the plan it encodes.
    fn to_replicated_entry(
        tenant_id: TenantId,
        database_id: DatabaseId,
        vshard_id: VShardId,
        plan: &PhysicalPlan,
    ) -> crate::Result<Option<ReplicatedEntry>> {
        let write = crate::control::wal_replication::ReplicableWrite::decide_for_replication(plan)?;
        crate::control::wal_replication::encode::to_replicated_entry(
            tenant_id,
            database_id,
            vshard_id,
            &write,
        )
    }

    #[test]
    fn materialized_document_write_checks_survive_replication() {
        let check = nodedb_types::RlsWriteCheck::from_injected(vec![1, 2, 3]);
        let collection = QualifiedCollection::new(DatabaseId::DEFAULT, "orders");
        let plans = [
            PhysicalPlan::Document(DocumentOp::PointPut {
                collection: collection.clone(),
                document_id: "a".into(),
                value: vec![0x80],
                surrogate: Surrogate::new(1),
                pk_bytes: b"a".to_vec(),
                returning: None,
                rls_filters: Vec::new(),
                rls_write_check: check.clone(),
                resolved_sum_targets: Vec::new(),
                valid_time: Default::default(),
                expected_version: None,
            }),
            PhysicalPlan::Document(DocumentOp::PointInsert {
                collection: collection.clone(),
                document_id: "a".into(),
                value: vec![0x80],
                surrogate: Surrogate::new(1),
                if_absent: false,
                returning: None,
                rls_filters: Vec::new(),
                rls_write_check: check.clone(),
                resolved_sum_targets: Vec::new(),
                deferred_sum_targets: Vec::new(),
                valid_time: Default::default(),
            }),
            PhysicalPlan::Document(DocumentOp::BatchInsert {
                collection,
                documents: vec![("a".into(), vec![0x80])],
                surrogates: vec![Surrogate::new(1)],
                if_absent: false,
                returning: None,
                rls_filters: Vec::new(),
                rls_write_check: check.clone(),
                resolved_sum_targets: Vec::new(),
                deferred_sum_targets: Vec::new(),
                valid_times: vec![Default::default()],
            }),
        ];
        for plan in plans {
            let committed =
                crate::control::wal_replication::ReplicableWrite::for_already_committed_entry(
                    &plan,
                );
            let entry = crate::control::wal_replication::encode::to_replicated_entry(
                TenantId::new(1),
                DatabaseId::DEFAULT,
                VShardId::new(0),
                &committed,
            )
            .expect("encode materialized write")
            .expect("replicated document write");
            let (_, _, decoded, _) = decode::decode_replicated_entry(&entry.to_bytes())
                .expect("decode materialized write")
                .expect("document plan");
            assert_eq!(decoded.sole_rls_write_check(), Some(&check));
        }
    }

    /// The materialized-sum resolution survives the wire on the insert and
    /// predicate shapes. A lost resolution fails the fold silently; a lost
    /// deferral double-counts against the sibling `ApplyBalanceDelta` entry.
    #[test]
    fn materialized_sum_resolution_roundtrips() {
        let tenant = TenantId::new(1);
        let vshard = VShardId::new(0);

        let plan = PhysicalPlan::Document(DocumentOp::PointInsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
            document_id: "e1".into(),
            value: vec![1, 2, 3],
            if_absent: false,
            surrogate: Surrogate::new(900),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: vec![
                ResolvedSumTarget::new("accounts", "acc-1", Surrogate::new(4242)),
                ResolvedSumTarget::new("accounts", "acc-2", Surrogate::new(4243)),
                // A second binding on the same join column, different target.
                ResolvedSumTarget::new("audit_totals", "acc-1", Surrogate::new(9001)),
            ],
            deferred_sum_targets: vec!["accounts_elsewhere".to_string()],
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: ValidTimeBounds {
                from_ms: 100,
                until_ms: 200,
            },
        });
        let bytes = to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &plan)
            .expect("encode must not error")
            .expect("a document insert must replicate")
            .to_bytes();
        let (_, _, decoded, _) = decode::decode_replicated_entry(&bytes)
            .expect("decode_replicated_entry error")
            .expect("decode_replicated_entry returned None");
        match decoded {
            PhysicalPlan::Document(DocumentOp::PointInsert {
                resolved_sum_targets,
                deferred_sum_targets,
                valid_time,
                ..
            }) => {
                assert_eq!(
                    valid_time,
                    ValidTimeBounds {
                        from_ms: 100,
                        until_ms: 200
                    },
                    "every replica stores the interval the leader stored"
                );
                assert_eq!(
                    resolved_sum_targets,
                    vec![
                        ResolvedSumTarget::new("accounts", "acc-1", Surrogate::new(4242)),
                        ResolvedSumTarget::new("accounts", "acc-2", Surrogate::new(4243)),
                        ResolvedSumTarget::new("audit_totals", "acc-1", Surrogate::new(9001)),
                    ],
                    "a replica cannot resolve a join key itself — the table must arrive with \
                     the write, and each entry must arrive with the TARGET it was resolved \
                     against"
                );
                assert_eq!(
                    deferred_sum_targets,
                    vec!["accounts_elsewhere".to_string()],
                    "a lost deferral is a double count, not a missing one"
                );
            }
            other => panic!("expected PointInsert, got {other:?}"),
        }

        let bulk = PhysicalPlan::Document(DocumentOp::BulkDelete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
            filters: vec![7, 7],
            returning: None,
            ollp_predicted_surrogates: None,
            ollp_predicted_edges: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: vec![ResolvedSumTarget::new(
                "accounts",
                "acc-1",
                Surrogate::new(4242),
            )],
            declared_primary_key: Some("sku".to_string()),
            system_time: nodedb_types::SystemTimeScope::Current,
            limit: None,
        });
        let bytes = to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &bulk)
            .expect("encode must not error")
            .expect("a single-shard bulk delete must replicate")
            .to_bytes();
        let (_, _, decoded, _) = decode::decode_replicated_entry(&bytes)
            .expect("decode_replicated_entry error")
            .expect("decode_replicated_entry returned None");
        match decoded {
            PhysicalPlan::Document(DocumentOp::BulkDelete {
                resolved_sum_targets,
                declared_primary_key,
                ..
            }) => {
                assert_eq!(
                    resolved_sum_targets,
                    vec![ResolvedSumTarget::new(
                        "accounts",
                        "acc-1",
                        Surrogate::new(4242)
                    )],
                    "a replica re-derives which rows matched, never which target they credit"
                );
                assert_eq!(
                    declared_primary_key.as_deref(),
                    Some("sku"),
                    "the declared primary key travels on the record"
                );
            }
            other => panic!("expected BulkDelete, got {other:?}"),
        }
    }

    /// Two bindings on one join column into different targets travel as two
    /// entries, and each decodes with its own target collection.
    #[test]
    fn a_record_carries_each_binding_with_its_target() {
        let plan = PhysicalPlan::Document(DocumentOp::PointDelete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
            document_id: "e1".into(),
            surrogate: Some(Surrogate::new(900)),
            pk_bytes: b"e1".to_vec(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: vec![
                ResolvedSumTarget::new("accounts", "acc-1", Surrogate::new(4242)),
                ResolvedSumTarget::new("audit_totals", "acc-1", Surrogate::new(9001)),
            ],
        });
        let entry = to_replicated_entry(
            TenantId::new(1),
            DatabaseId::DEFAULT,
            VShardId::new(0),
            &plan,
        )
        .expect("encode must not error")
        .expect("a point delete must replicate");
        match &entry.write {
            ReplicatedWrite::PointDelete {
                resolved_sum_targets,
                ..
            } => {
                assert_eq!(resolved_sum_targets.len(), 2, "both bindings must travel");
            }
            other => panic!("expected PointDelete, got {other:?}"),
        }

        let (_, _, decoded, _) = decode::decode_replicated_entry(&entry.to_bytes())
            .expect("decode_replicated_entry error")
            .expect("decode_replicated_entry returned None");
        match decoded {
            PhysicalPlan::Document(DocumentOp::PointDelete {
                resolved_sum_targets,
                ..
            }) => assert_eq!(
                resolved_sum_targets,
                vec![
                    ResolvedSumTarget::new("accounts", "acc-1", Surrogate::new(4242)),
                    ResolvedSumTarget::new("audit_totals", "acc-1", Surrogate::new(9001)),
                ],
                "the second binding keeps its own target row"
            ),
            other => panic!("expected PointDelete, got {other:?}"),
        }
    }

    #[test]
    fn doc_batch_insert_roundtrip() {
        let tenant = TenantId::new(1);
        let vshard = VShardId::new(0);

        let documents = vec![
            ("d1".to_string(), vec![1u8, 2, 3]),
            ("d2".to_string(), vec![4u8, 5]),
            ("d3".to_string(), vec![6u8, 7, 8, 9]),
        ];
        let surrogates = vec![Surrogate::new(11), Surrogate::new(22), Surrogate::new(33)];

        let plan = PhysicalPlan::Document(DocumentOp::BatchInsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            documents: documents.clone(),
            // A replica must skip the rows the leader skipped.
            if_absent: true,
            surrogates: surrogates.clone(),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_times: vec![ValidTimeBounds::default(); 3],
        });
        let entry = to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &plan)
            .expect("encode must not error")
            .expect("DocumentOp::BatchInsert should produce a ReplicatedEntry");
        let bytes = entry.to_bytes();
        // No assigner: carried surrogates fall through verbatim.
        let (_, _, decoded_plan, _) = decode::decode_replicated_entry(&bytes)
            .expect("decode_replicated_entry error")
            .expect("decode_replicated_entry returned None");
        match decoded_plan {
            PhysicalPlan::Document(DocumentOp::BatchInsert {
                collection,
                documents: decoded_docs,
                surrogates: decoded_surrogates,
                if_absent,
                ..
            }) => {
                assert!(if_absent, "the skip mode must round-trip");
                assert_eq!(collection.as_str(), "docs");
                assert_eq!(
                    decoded_docs, documents,
                    "every (doc_id, body) pair must round-trip"
                );
                assert_eq!(
                    decoded_surrogates, surrogates,
                    "every surrogate must round-trip in order, none dropped"
                );
            }
            other => panic!("expected Document(BatchInsert), got {other:?}"),
        }
    }

    #[test]
    fn doc_truncate_roundtrip() {
        let tenant = TenantId::new(1);
        let vshard = VShardId::new(0);

        let plan = PhysicalPlan::Document(DocumentOp::Truncate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            restart_identity: true,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: Some("sku".to_string()),
        });
        let entry = to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &plan)
            .expect("encode must not error")
            .expect("DocumentOp::Truncate should produce a ReplicatedEntry");
        let bytes = entry.to_bytes();
        let (_, _, decoded_plan, _) = decode::decode_replicated_entry(&bytes)
            .expect("decode_replicated_entry error")
            .expect("decode_replicated_entry returned None");
        match decoded_plan {
            PhysicalPlan::Document(DocumentOp::Truncate {
                collection,
                restart_identity,
                resolved_sum_targets: _,
                declared_primary_key,
            }) => {
                assert_eq!(collection.as_str(), "docs");
                assert!(restart_identity, "restart_identity must round-trip");
                assert_eq!(
                    declared_primary_key.as_deref(),
                    Some("sku"),
                    "declared_primary_key must round-trip"
                );
            }
            other => panic!("expected Document(Truncate), got {other:?}"),
        }
    }

    /// Encode must not drop `returning` / `rls_filters` on a document write —
    /// the leader re-derives its own plan from the committed entry, so this
    /// drops `RETURNING` for the originating request too.
    #[test]
    fn document_point_put_returning_and_rls_filters_roundtrip() {
        let spec = ReturningSpec {
            columns: nodedb_physical::physical_plan::ReturningColumns::Star,
            precommit: None,
        };
        let plan = PhysicalPlan::Document(DocumentOp::PointPut {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
            document_id: "u1".into(),
            value: b"alice".to_vec(),
            surrogate: Surrogate::new(1),
            pk_bytes: b"u1".to_vec(),
            returning: Some(spec.clone()),
            rls_filters: b"rls-predicate".to_vec(),
            resolved_sum_targets: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: ValidTimeChange::replace_with(
                ValidTimeBounds::new(100, 200).expect("non-empty"),
            ),
            expected_version: None,
        });
        let entry = to_replicated_entry(
            TenantId::new(1),
            DatabaseId::DEFAULT,
            VShardId::new(0),
            &plan,
        )
        .expect("encode must not error")
        .expect("PointPut should produce a ReplicatedEntry");
        let bytes = entry.to_bytes();
        let (_, _, decoded_plan, _) = decode::decode_replicated_entry(&bytes)
            .expect("decode_replicated_entry error")
            .expect("decode_replicated_entry returned None");
        match decoded_plan {
            PhysicalPlan::Document(DocumentOp::PointPut {
                returning,
                rls_filters,
                valid_time,
                ..
            }) => {
                assert_eq!(
                    valid_time,
                    ValidTimeChange {
                        from_ms: Some(100),
                        until_ms: Some(200),
                    },
                    "every replica stores the put's interval"
                );
                assert_eq!(
                    returning,
                    Some(spec),
                    "a RETURNING insert must not silently yield no rows on replication"
                );
                assert_eq!(
                    rls_filters,
                    b"rls-predicate".to_vec(),
                    "the RETURNING read-policy filter must survive replication"
                );
            }
            other => panic!("expected Document(PointPut), got {other:?}"),
        }
    }

    /// See `document_point_put_returning_and_rls_filters_roundtrip`; same bug,
    /// `DocumentOp::PointUpdate`.
    #[test]
    fn document_point_update_returning_and_rls_filters_roundtrip() {
        let spec = ReturningSpec {
            columns: nodedb_physical::physical_plan::ReturningColumns::Named(vec![
                nodedb_physical::physical_plan::ReturningItem::Column {
                    name: "balance".into(),
                    alias: None,
                },
            ]),
            precommit: None,
        };
        let plan = PhysicalPlan::Document(DocumentOp::PointUpdate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
            document_id: "a1".into(),
            surrogate: Some(Surrogate::new(2)),
            pk_bytes: b"a1".to_vec(),
            updates: vec![("balance".into(), UpdateValue::Literal(b"5".to_vec()))],
            returning: Some(spec.clone()),
            rls_filters: b"rls-predicate".to_vec(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
            valid_time: ValidTimeChange {
                from_ms: None,
                until_ms: Some(500),
            },
        });
        let entry = to_replicated_entry(
            TenantId::new(1),
            DatabaseId::DEFAULT,
            VShardId::new(0),
            &plan,
        )
        .expect("encode must not error")
        .expect("PointUpdate should produce a ReplicatedEntry");
        let bytes = entry.to_bytes();
        let (_, _, decoded_plan, _) = decode::decode_replicated_entry(&bytes)
            .expect("decode_replicated_entry error")
            .expect("decode_replicated_entry returned None");
        match decoded_plan {
            PhysicalPlan::Document(DocumentOp::PointUpdate {
                returning,
                rls_filters,
                valid_time,
                ..
            }) => {
                assert_eq!(
                    valid_time,
                    ValidTimeChange {
                        from_ms: None,
                        until_ms: Some(500)
                    },
                    "a partial valid-time change survives replication"
                );
                assert_eq!(
                    returning,
                    Some(spec),
                    "a RETURNING update must not silently yield no rows on replication"
                );
                assert_eq!(
                    rls_filters,
                    b"rls-predicate".to_vec(),
                    "the RETURNING read-policy filter must survive replication"
                );
            }
            other => panic!("expected Document(PointUpdate), got {other:?}"),
        }
    }

    /// See `document_point_put_returning_and_rls_filters_roundtrip`; same bug,
    /// `DocumentOp::PointDelete`.
    #[test]
    fn document_point_delete_returning_and_rls_filters_roundtrip() {
        let spec = ReturningSpec {
            columns: nodedb_physical::physical_plan::ReturningColumns::Star,
            precommit: None,
        };
        let plan = PhysicalPlan::Document(DocumentOp::PointDelete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
            document_id: "a1".into(),
            surrogate: Some(Surrogate::new(3)),
            pk_bytes: b"a1".to_vec(),
            returning: Some(spec.clone()),
            rls_filters: b"rls-predicate".to_vec(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
        });
        let entry = to_replicated_entry(
            TenantId::new(1),
            DatabaseId::DEFAULT,
            VShardId::new(0),
            &plan,
        )
        .expect("encode must not error")
        .expect("PointDelete should produce a ReplicatedEntry");
        let bytes = entry.to_bytes();
        let (_, _, decoded_plan, _) = decode::decode_replicated_entry(&bytes)
            .expect("decode_replicated_entry error")
            .expect("decode_replicated_entry returned None");
        match decoded_plan {
            PhysicalPlan::Document(DocumentOp::PointDelete {
                returning,
                rls_filters,
                ..
            }) => {
                assert_eq!(
                    returning,
                    Some(spec),
                    "a RETURNING delete must not silently yield no rows on replication"
                );
                assert_eq!(
                    rls_filters,
                    b"rls-predicate".to_vec(),
                    "the RETURNING read-policy filter must survive replication"
                );
            }
            other => panic!("expected Document(PointDelete), got {other:?}"),
        }
    }

    /// See `document_point_put_returning_and_rls_filters_roundtrip`; same bug,
    /// `DocumentOp::Upsert` (`INSERT ... ON CONFLICT DO UPDATE`).
    #[test]
    fn document_upsert_returning_and_rls_filters_roundtrip() {
        let spec = ReturningSpec {
            columns: nodedb_physical::physical_plan::ReturningColumns::Star,
            precommit: None,
        };
        let plan = PhysicalPlan::Document(DocumentOp::Upsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
            document_id: "a1".into(),
            value: b"{}".to_vec(),
            on_conflict_updates: vec![("balance".into(), UpdateValue::Literal(b"5".to_vec()))],
            surrogate: Surrogate::new(4),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            returning: Some(spec.clone()),
            rls_filters: b"rls-predicate".to_vec(),
            resolved_sum_targets: Vec::new(),
            valid_time: None,
            on_conflict_valid_time: ValidTimeChange::default(),
        });
        let entry = to_replicated_entry(
            TenantId::new(1),
            DatabaseId::DEFAULT,
            VShardId::new(0),
            &plan,
        )
        .expect("encode must not error")
        .expect("Upsert should produce a ReplicatedEntry");
        let bytes = entry.to_bytes();
        let (_, _, decoded_plan, _) = decode::decode_replicated_entry(&bytes)
            .expect("decode_replicated_entry error")
            .expect("decode_replicated_entry returned None");
        match decoded_plan {
            PhysicalPlan::Document(DocumentOp::Upsert {
                returning,
                rls_filters,
                ..
            }) => {
                assert_eq!(
                    returning,
                    Some(spec),
                    "a RETURNING upsert must not silently yield no rows on replication"
                );
                assert_eq!(
                    rls_filters,
                    b"rls-predicate".to_vec(),
                    "the RETURNING read-policy filter must survive replication"
                );
            }
            other => panic!("expected Document(Upsert), got {other:?}"),
        }
    }

    /// The config pins the proposer stamps travel with the entry's bytes,
    /// and the entry's write still decodes.
    #[test]
    fn config_pins_roundtrip_with_the_entry() {
        use std::sync::Arc;

        use nodedb_physical::physical_plan::{ConfigPin, ConfigPinKey, CrsPin, RedoPins};

        let plan = PhysicalPlan::Document(DocumentOp::PointPut {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
            document_id: "u1".into(),
            value: b"alice".to_vec(),
            surrogate: Surrogate::new(1),
            pk_bytes: b"u1".to_vec(),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
            expected_version: None,
        });
        let mut entry = to_replicated_entry(
            TenantId::new(1),
            DatabaseId::DEFAULT,
            VShardId::new(0),
            &plan,
        )
        .expect("encode must not error")
        .expect("PointPut produces a ReplicatedEntry");
        assert!(entry.config_pins.is_empty(), "a fresh entry carries no pin");
        let pins = RedoPins {
            configs: vec![Arc::new(ConfigPin {
                key: ConfigPinKey {
                    database_id: DatabaseId::DEFAULT,
                    tenant_id: TenantId::new(1),
                    collection: "users".into(),
                },
                digest: 11,
                wire: vec![0x80].into(),
            })],
            crs: Some(Arc::new(CrsPin {
                digest: 12,
                bytes: vec![0x90].into(),
            })),
        };
        entry.config_pins = pins.clone();

        let bytes = entry.to_bytes();
        let decoded = ReplicatedEntry::from_bytes(&bytes).expect("decode entry");
        assert_eq!(decoded.config_pins, pins);
        let (_, _, decoded_plan, _) = decode::decode_replicated_entry(&bytes)
            .expect("decode_replicated_entry error")
            .expect("decode_replicated_entry returned None");
        assert!(matches!(
            decoded_plan,
            PhysicalPlan::Document(DocumentOp::PointPut { .. })
        ));
    }
}
