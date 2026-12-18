// SPDX-License-Identifier: BUSL-1.1

//! Entry point: encode a decided [`ReplicableWrite`] into a `ReplicatedEntry`
//! for Raft proposal, plus the shared provenance-encoding helper.
//!
//! `to_replicated_entry` is the single oracle deciding which `PhysicalPlan`
//! variants are proposed over Raft; exhaustive so a new variant is a compile error.

#![deny(clippy::wildcard_enum_match_arm)]

use nodedb_physical::physical_plan::MetaOp;

use super::super::replicable_write::ReplicableWrite;
use super::super::types::{ReplicatedEntry, ReplicatedWrite};
use super::{
    crdt, entry_array, entry_columnar_family, entry_document, entry_graph, entry_kv, vector,
};
use crate::bridge::envelope::PhysicalPlan;
use crate::types::{DatabaseId, TenantId, VShardId};

/// Serialize optional sync provenance into the cross-node wire shape.
/// `.expect()`, not `.ok()`: losing provenance on a follower defeats the
/// idempotency gate and risks double-apply.
pub(super) fn encode_provenance(
    provenance: &Option<nodedb_types::sync::wire::SyncProvenance>,
) -> Option<Vec<u8>> {
    provenance
        .as_ref()
        .map(|p| zerompk::to_msgpack_vec(p).expect("SyncProvenance serialization is infallible"))
}

/// Serialize an optional RETURNING projection spec, same infallible-encode
/// contract as `encode_provenance`: failure must fail loud, not silently
/// degrade a RETURNING request to an empty result.
pub(super) fn encode_returning(
    returning: &Option<nodedb_physical::physical_plan::ReturningSpec>,
) -> Option<Vec<u8>> {
    returning
        .as_ref()
        .map(|r| zerompk::to_msgpack_vec(r).expect("ReturningSpec serialization is infallible"))
}

/// Encode a [`ReplicableWrite`] into a `ReplicatedEntry`, or `Ok(None)` for a
/// non-replicated plan. Live-predicate refusal lives in
/// `ReplicableWrite::decide_for_replication` — nothing to re-check here.
pub fn to_replicated_entry(
    tenant_id: TenantId,
    database_id: DatabaseId,
    vshard_id: VShardId,
    write: &ReplicableWrite<'_>,
) -> crate::Result<Option<ReplicatedEntry>> {
    let plan = write.plan();
    let encoded = match plan {
        PhysicalPlan::Document(op) => entry_document::document_write(op),
        // Fallible: a governed predicate DML refuses rather than encode it bare.
        PhysicalPlan::Kv(op) => entry_kv::kv_write(op)?,
        // Fallible: a row predicate or a patch expression refuses the write.
        PhysicalPlan::Vector(op) => vector::encode(op)?,
        // Exhaustive over their op enums — see their module docs.
        PhysicalPlan::Crdt(op) => crdt::encode(op),
        PhysicalPlan::Graph(op) => entry_graph::graph_write(op),
        // Fallible for the same reason as the Kv arm above.
        PhysicalPlan::Columnar(op) => entry_columnar_family::columnar_write(op)?,
        PhysicalPlan::Timeseries(op) => entry_columnar_family::timeseries_write(op),
        PhysicalPlan::Text(op) => entry_columnar_family::text_write(op),
        // Fallible: a geometry that does not encode refuses the write.
        PhysicalPlan::Spatial(op) => entry_columnar_family::spatial_write(op)?,
        PhysicalPlan::Array(op) => entry_array::array_write(op),
        // Cluster-fanned array ops execute entirely on the Control Plane (`ArrayCoordinator`).
        PhysicalPlan::ClusterArray(_) => None,
        // Reads / query operators / metadata ops are never replicated writes.
        PhysicalPlan::Query(_) => None,
        // A sync refusal is the one replicated meta op: every replica
        // consumes the refused frame's sequence at its log position.
        PhysicalPlan::Meta(MetaOp::SyncRefuse {
            collection,
            provenance,
            violation,
        }) => Some(ReplicatedWrite::SyncRefuse {
            collection: collection.as_str().to_owned(),
            provenance: provenance.clone(),
            violation: violation.clone(),
        }),
        PhysicalPlan::Meta(_) | PhysicalPlan::ClusterEvent(_) => None,
    };

    // Array cell writes route by the array's own incarnation. A sync refusal
    // names no incarnation: it writes only the stream mark, so a collection
    // dropped or missing on a replica never supersedes it.
    let collections = match plan {
        PhysicalPlan::Array(_) | PhysicalPlan::ClusterArray(_) => Vec::new(),
        PhysicalPlan::Meta(MetaOp::SyncRefuse { .. }) => Vec::new(),
        PhysicalPlan::Vector(_)
        | PhysicalPlan::Graph(_)
        | PhysicalPlan::Document(_)
        | PhysicalPlan::Kv(_)
        | PhysicalPlan::Text(_)
        | PhysicalPlan::Columnar(_)
        | PhysicalPlan::Timeseries(_)
        | PhysicalPlan::Spatial(_)
        | PhysicalPlan::Crdt(_)
        | PhysicalPlan::Query(_)
        | PhysicalPlan::Meta(_)
        | PhysicalPlan::ClusterEvent(_) => plan.named_collections(),
    };
    Ok(encoded.map(|write| {
        ReplicatedEntry::new(
            tenant_id.as_u64(),
            database_id.as_u64(),
            vshard_id.as_u32(),
            write,
        )
        .naming(collections)
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_physical::physical_plan::{CrdtOp, DocumentOp, KvOp};
    use nodedb_types::{QualifiedCollection, Surrogate};

    /// Decide + encode in one call, so each test names only the plan it encodes.
    /// Shadows this file's `to_replicated_entry`, which takes a decided
    /// [`ReplicableWrite`].
    fn to_replicated_entry(
        tenant_id: TenantId,
        database_id: DatabaseId,
        vshard_id: VShardId,
        plan: &PhysicalPlan,
    ) -> crate::Result<Option<ReplicatedEntry>> {
        let write = ReplicableWrite::decide_for_replication(plan)?;
        super::to_replicated_entry(tenant_id, database_id, vshard_id, &write)
    }

    #[test]
    fn to_replicated_entry_writes_only() {
        let tenant = TenantId::new(1);
        let vshard = VShardId::new(0);

        let plan = PhysicalPlan::Document(DocumentOp::PointPut {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
            document_id: "d".into(),
            value: vec![],
            surrogate: nodedb_types::Surrogate::new(1),
            pk_bytes: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
            expected_version: None,
        });
        assert!(
            to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &plan)
                .expect("encode must not error")
                .is_some()
        );

        let plan = PhysicalPlan::Document(DocumentOp::PointGet {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
            document_id: "d".into(),
            surrogate: None,
            pk_bytes: Vec::new(),
            rls_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_at_ms: None,
            include_version: false,
        });
        assert!(
            to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &plan)
                .expect("encode must not error")
                .is_none()
        );
    }

    // ---- Pinned non-replicated shapes: `to_replicated_entry` returns `None`
    // on purpose. An unresolved `INSERT ... SELECT` / MERGE / `UPDATE ... FROM`
    // is intercepted by its orchestrator, which proposes the resolved shape
    // instead;
    // `Crdt::RestoreToVersion` has no `ReplicatedWrite` shape yet. Each
    // assertion is a tripwire — wiring one must fail loudly and update this list.

    #[test]
    fn known_write_gaps_are_not_replicated() {
        let tenant = TenantId::new(1);
        let vshard = VShardId::new(0);

        let staging = || {
            nodedb_physical::physical_plan::RowSource::whole_collection(QualifiedCollection::new(
                DatabaseId::DEFAULT,
                "staging",
            ))
        };
        let gaps: Vec<(&str, PhysicalPlan)> = vec![
            (
                "Document::InsertSelect (unresolved)",
                PhysicalPlan::Document(DocumentOp::InsertSelect {
                    target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
                    source: staging(),
                    returning: None,
                    rls_filters: Vec::new(),
                }),
            ),
            (
                "Document::Merge (unresolved)",
                PhysicalPlan::Document(DocumentOp::Merge {
                    target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
                    source: staging(),
                    source_alias: "s".into(),
                    target_join_col: "id".into(),
                    source_join_col: "id".into(),
                    clauses: Vec::new(),
                    returning: None,
                    resolved_inserts: None,
                    resolved_insert_identities: Vec::new(),
                    source_rows: None,
                    rls_filters: Vec::new(),
                    rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
                    resolved_sum_targets: Vec::new(),
                    declared_primary_key: None,
                    target_system_time: nodedb_types::SystemTimeScope::Current,
                }),
            ),
            (
                "Document::UpdateFromJoin (unresolved)",
                PhysicalPlan::Document(DocumentOp::UpdateFromJoin {
                    target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
                    source: staging(),
                    source_alias: "s".into(),
                    target_join_col: "id".into(),
                    source_join_col: "id".into(),
                    updates: Vec::new(),
                    target_filters: Vec::new(),
                    returning: None,
                    source_rows: None,
                    rls_filters: Vec::new(),
                    rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
                    resolved_sum_targets: Vec::new(),
                    declared_primary_key: None,
                    target_system_time: nodedb_types::SystemTimeScope::Current,
                }),
            ),
            (
                "Crdt::RestoreToVersion",
                PhysicalPlan::Crdt(CrdtOp::RestoreToVersion {
                    collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
                    document_id: "id1".into(),
                    target_version_json: "{}".into(),
                    surrogate: Surrogate::new(1),
                }),
            ),
        ];

        for (name, plan) in &gaps {
            assert!(
                to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, plan)
                    .expect("encode must not error")
                    .is_none(),
                "{name} never replicates in this shape; wiring it must update this list"
            );
        }
    }

    /// A sync refusal is the one meta op on the Raft wire. Every replica
    /// decodes the same refusal of the same frame.
    #[test]
    fn a_sync_refusal_replicates_and_decodes_to_itself() {
        let plan = PhysicalPlan::Meta(MetaOp::SyncRefuse {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
            provenance: nodedb_types::sync::wire::SyncProvenance {
                producer_id: 4,
                epoch: 2,
                stream_id: 9,
                seq: 17,
            },
            violation: nodedb_types::sync::violation::ViolationType::PermissionDenied,
        });
        let entry = to_replicated_entry(
            TenantId::new(1),
            DatabaseId::DEFAULT,
            VShardId::new(0),
            &plan,
        )
        .expect("encode must not error")
        .expect("a sync refusal replicates");
        assert!(matches!(entry.write, ReplicatedWrite::SyncRefuse { .. }));

        let (_, (tenant, _, decoded, _)) =
            crate::control::wal_replication::decode::decode_parsed_entry(&entry)
                .expect("decode must not error")
                .expect("the entry carries a plan");
        assert_eq!(tenant, TenantId::new(1));
        assert_eq!(decoded, plan);
    }

    #[test]
    fn representative_handled_writes_still_replicate() {
        let tenant = TenantId::new(1);
        let vshard = VShardId::new(0);

        // Guard: a live document/KV write must still return `Some`.
        let point_put = PhysicalPlan::Document(DocumentOp::PointPut {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            document_id: "d1".into(),
            value: vec![1, 2, 3],
            surrogate: Surrogate::new(1),
            pk_bytes: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
            expected_version: None,
        });
        assert!(
            to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &point_put)
                .expect("encode must not error")
                .is_some(),
            "Document::PointPut must still replicate"
        );

        let kv_put = PhysicalPlan::Kv(KvOp::Put {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "kv"),
            key: vec![1],
            value: vec![2],
            ttl_ms: 0,
            surrogate: Surrogate::new(7),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        });
        assert!(
            to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &kv_put)
                .expect("encode must not error")
                .is_some(),
            "Kv::Put must still replicate"
        );
    }
}
