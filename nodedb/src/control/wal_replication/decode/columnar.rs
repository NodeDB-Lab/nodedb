// SPDX-License-Identifier: BUSL-1.1

//! Decode `ReplicatedWrite` variants that produce `PhysicalPlan::Columnar`.

use crate::bridge::envelope::PhysicalPlan;
use crate::types::DatabaseId;
use nodedb_physical::physical_plan::{
    ColumnarOp, RefreshCut, ReturningSpec, TimeseriesOp, UpdateValue,
};
use nodedb_types::RlsWriteCheck;

/// Wire fields needed to reconstruct a `ColumnarOp::Update` or `Delete`.
pub(super) struct ColumnarBulkDmlWire<'a> {
    pub collection: &'a str,
    pub filters: &'a [u8],
    pub is_update: bool,
    pub updates: &'a [(String, UpdateValue)],
    pub returning: Option<ReturningSpec>,
    pub rls_filters: &'a [u8],
}

/// Wire fields needed to reconstruct a `ColumnarOp::ResolvedUpdate` or
/// `ResolvedDelete`.
pub(super) struct ColumnarBulkDmlResolvedWire<'a> {
    pub collection: &'a str,
    pub is_update: bool,
    pub rows: &'a [super::super::types::ColumnarResolvedRow],
    pub expected_versions: &'a [i64],
    pub provenance: Option<nodedb_types::sync::wire::SyncProvenance>,
    pub returning: Option<ReturningSpec>,
    pub rls_filters: &'a [u8],
}

/// Reconstruct a `ColumnarOp::Truncate` plan. Same idempotent-replay
/// contract as `kv::truncate`: whole-collection clear, no surrogate binding.
///
/// `provenance` is a sync truncate's frame provenance. Every replica gates
/// the truncate on it.
pub(super) fn truncate(
    database_id: DatabaseId,
    collection: &str,
    restart_identity: bool,
    erase_history: bool,
    provenance: Option<nodedb_types::sync::wire::SyncProvenance>,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Columnar(ColumnarOp::Truncate {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            collection.to_owned(),
        )?,
        restart_identity,
        // The data group's leader stamps the entry
        // (`ReplicatedEntry::system_ordinal`), and every replica's funnel
        // stamps it.
        system_from: None,
        erase_history,
        provenance,
    }))
}

/// Reconstruct a `TimeseriesOp::Truncate` plan. Same contract as
/// [`truncate`].
pub(super) fn timeseries_truncate(
    database_id: DatabaseId,
    collection: &str,
    restart_identity: bool,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            collection.to_owned(),
        )?,
        restart_identity,
    }))
}

/// Reconstruct a `TimeseriesOp::RefreshAggregate` plan: the refresh cut,
/// applied at this committed log position on every replica.
pub(super) fn timeseries_aggregate_refresh(
    database_id: DatabaseId,
    collection: &str,
    cut: RefreshCut,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Timeseries(TimeseriesOp::RefreshAggregate {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            collection.to_owned(),
        )?,
        cut,
    }))
}

/// Reconstruct the columnar predicate-DML plan. The apply re-scans local
/// columnar state at this committed log position and mutates the predicate
/// matches — deterministic across replicas by Raft log order (identical
/// prior state ⇒ identical matching set).
///
/// No RLS predicate travels here: this shape only ever carries a collection
/// with NO write policy attached — `entry_columnar_family::columnar_write`
/// refuses to encode `ColumnarBulkDml` for a governed collection, so a
/// governed predicate DML never reaches this decoder. A collection that DOES
/// carry a write policy goes through [`bulk_dml_resolved`] instead, which
/// carries the already-decided rows rather than a predicate.
pub(super) fn bulk_dml(
    database_id: DatabaseId,
    wire: ColumnarBulkDmlWire<'_>,
) -> crate::Result<PhysicalPlan> {
    let collection =
        nodedb_types::QualifiedCollection::from_stored(database_id, wire.collection.to_owned())?;
    if wire.is_update {
        Ok(PhysicalPlan::Columnar(ColumnarOp::Update {
            collection,
            filters: wire.filters.to_vec(),
            updates: wire.updates.to_vec(),
            system_from: None,
            rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
            system_time: nodedb_types::SystemTimeScope::Current,
            returning: wire.returning,
            rls_filters: wire.rls_filters.to_vec(),
        }))
    } else {
        Ok(PhysicalPlan::Columnar(ColumnarOp::Delete {
            collection,
            filters: wire.filters.to_vec(),
            system_from: None,
            rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
            system_time: nodedb_types::SystemTimeScope::Current,
            returning: wire.returning,
            rls_filters: wire.rls_filters.to_vec(),
            limit: None,
        }))
    }
}

/// Reconstruct the columnar resolved-row-set DML plan
/// (`ColumnarOp::ResolvedUpdate` / `ColumnarOp::ResolvedDelete`).
///
/// Stamps `RlsWriteCheck::decided_earlier_in_request()`, not
/// `already_decided_elsewhere()`: the identity that authored this write
/// decided these exact rows against the write policy upstream, in the
/// Control Plane, and shipped the verdict — it did not go missing the way a
/// follower's own writing identity does. `decided_earlier_in_request` is the
/// tag for "a live identity already decided this row image"; every replica
/// applying this entry, including the leader that proposed it, is in that
/// same position.
///
/// `provenance` is a sync delete's frame provenance. Every replica gates the
/// delete on it. An update never carries one.
pub(super) fn bulk_dml_resolved(
    database_id: DatabaseId,
    wire: ColumnarBulkDmlResolvedWire<'_>,
) -> crate::Result<PhysicalPlan> {
    let collection = wire.collection;
    let provenance = wire.provenance;
    let decode_value = |bytes: &[u8]| -> crate::Result<nodedb_types::Value> {
        nodedb_types::value_from_msgpack(bytes).map_err(|e| crate::Error::Internal {
            detail: format!("columnar resolved dml row decode failed: {e}"),
        })
    };
    if wire.is_update {
        if provenance.is_some() {
            return Err(crate::Error::Internal {
                detail: format!(
                    "columnar resolved update of '{collection}' carries sync provenance; \
                     only a sync delete does"
                ),
            });
        }
        let mut decoded = Vec::with_capacity(wire.rows.len());
        for row in wire.rows {
            let pk = decode_value(&row.pk_msgpack)?;
            let new_row = match decode_value(&row.new_row_msgpack)? {
                nodedb_types::Value::Array(values) => values,
                other => {
                    return Err(crate::Error::Internal {
                        detail: format!(
                            "columnar resolved dml row: expected an array post-image, got {other:?}"
                        ),
                    });
                }
            };
            decoded.push((pk, new_row));
        }
        Ok(PhysicalPlan::Columnar(ColumnarOp::ResolvedUpdate {
            collection: nodedb_types::QualifiedCollection::from_stored(
                database_id,
                collection.to_owned(),
            )?,
            rows: decoded,
            expected_versions: wire.expected_versions.to_vec(),
            system_from: None,
            rls_write_check: RlsWriteCheck::decided_earlier_in_request(),
            returning: wire.returning,
            rls_filters: wire.rls_filters.to_vec(),
        }))
    } else {
        let pks = wire
            .rows
            .iter()
            .map(|row| decode_value(&row.pk_msgpack))
            .collect::<crate::Result<Vec<_>>>()?;
        Ok(PhysicalPlan::Columnar(ColumnarOp::ResolvedDelete {
            collection: nodedb_types::QualifiedCollection::from_stored(
                database_id,
                collection.to_owned(),
            )?,
            pks,
            expected_versions: wire.expected_versions.to_vec(),
            system_from: None,
            rls_write_check: RlsWriteCheck::decided_earlier_in_request(),
            provenance,
            returning: wire.returning,
            rls_filters: wire.rls_filters.to_vec(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::wal_replication::decode;
    use crate::control::wal_replication::types::ReplicatedEntry;
    use crate::types::{DatabaseId, TenantId, VShardId};
    use nodedb_types::QualifiedCollection;

    /// Decide + encode in one call, so each test names only the plan it encodes.
    fn to_replicated_entry(plan: &PhysicalPlan) -> crate::Result<Option<ReplicatedEntry>> {
        let write = crate::control::wal_replication::ReplicableWrite::decide_for_replication(plan)?;
        crate::control::wal_replication::encode::to_replicated_entry(
            TenantId::new(1),
            DatabaseId::DEFAULT,
            VShardId::new(0),
            &write,
        )
    }

    fn round_trip(plan: &PhysicalPlan) -> PhysicalPlan {
        let entry = to_replicated_entry(plan)
            .expect("encode must not error")
            .expect("a truncate must replicate");
        let (_, _, decoded, _) = decode::decode_replicated_entry(&entry.to_bytes())
            .expect("decode")
            .expect("a replicated entry");
        decoded
    }

    /// A columnar truncate replicates with its `restart_identity` flag, so
    /// every applying node resets the same sequences.
    #[test]
    fn columnar_truncate_round_trips_with_restart_identity() {
        let plan = PhysicalPlan::Columnar(ColumnarOp::Truncate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cols"),
            restart_identity: true,
            system_from: None,
            erase_history: false,
            provenance: None,
        });
        let PhysicalPlan::Columnar(ColumnarOp::Truncate {
            collection,
            restart_identity,
            ..
        }) = round_trip(&plan)
        else {
            panic!("decoded to the wrong shape");
        };
        assert_eq!(collection.as_str(), "cols");
        assert!(restart_identity);
    }

    #[test]
    fn timeseries_truncate_round_trips_with_restart_identity() {
        let plan = PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "ts"),
            restart_identity: true,
        });
        let PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
            collection,
            restart_identity,
        }) = round_trip(&plan)
        else {
            panic!("decoded to the wrong shape");
        };
        assert_eq!(collection.as_str(), "ts");
        assert!(restart_identity);
    }
    #[test]
    fn timeseries_aggregate_refresh_round_trips_its_cut() {
        let sent = RefreshCut {
            aggregate: "ts_1m".to_owned(),
            incarnation: nodedb_types::Hlc::new(7, 1),
            refresh_id: 42,
            periodic: true,
        };
        let plan = PhysicalPlan::Timeseries(TimeseriesOp::RefreshAggregate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "ts"),
            cut: sent.clone(),
        });
        let PhysicalPlan::Timeseries(TimeseriesOp::RefreshAggregate { collection, cut }) =
            round_trip(&plan)
        else {
            panic!("decoded to the wrong shape");
        };
        assert_eq!(collection.as_str(), "ts");
        assert_eq!(cut, sent);
    }

    fn sync_provenance() -> nodedb_types::sync::wire::SyncProvenance {
        nodedb_types::sync::wire::SyncProvenance {
            producer_id: 5,
            epoch: 2,
            stream_id: 77,
            seq: 13,
        }
    }

    /// A sync delete replicates its keys and its provenance, so every
    /// replica gates it on the same stream mark.
    #[test]
    fn sync_resolved_delete_round_trips_with_provenance() {
        let pks = vec![
            nodedb_types::Value::Integer(1),
            nodedb_types::Value::Array(vec![
                nodedb_types::Value::String("eu".into()),
                nodedb_types::Value::Integer(2),
            ]),
        ];
        let plan = PhysicalPlan::Columnar(ColumnarOp::ResolvedDelete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cols"),
            pks: pks.clone(),
            expected_versions: Vec::new(),
            system_from: None,
            rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
            provenance: Some(sync_provenance()),
            returning: None,
            rls_filters: Vec::new(),
        });
        let PhysicalPlan::Columnar(ColumnarOp::ResolvedDelete {
            pks: decoded_pks,
            provenance,
            ..
        }) = round_trip(&plan)
        else {
            panic!("decoded to the wrong shape");
        };
        assert_eq!(decoded_pks, pks);
        assert_eq!(provenance, Some(sync_provenance()));
    }

    #[test]
    fn columnar_bulk_dml_round_trips_returning_and_rls_filters() {
        let spec = ReturningSpec {
            columns: nodedb_physical::physical_plan::ReturningColumns::Named(vec![
                nodedb_physical::physical_plan::ReturningItem::Column {
                    name: "id".to_string(),
                    alias: None,
                },
            ]),
            precommit: None,
        };
        let rls_filters = vec![10, 20, 30];

        let update = PhysicalPlan::Columnar(ColumnarOp::Update {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cols"),
            filters: vec![1, 2],
            updates: Vec::new(),
            system_from: None,
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            system_time: nodedb_types::SystemTimeScope::Current,
            returning: Some(spec.clone()),
            rls_filters: rls_filters.clone(),
        });
        let PhysicalPlan::Columnar(ColumnarOp::Update {
            returning,
            rls_filters: decoded_filters,
            ..
        }) = round_trip(&update)
        else {
            panic!("decoded to the wrong shape");
        };
        assert_eq!(returning, Some(spec.clone()));
        assert_eq!(decoded_filters, rls_filters);

        let delete = PhysicalPlan::Columnar(ColumnarOp::Delete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cols"),
            filters: vec![3, 4],
            system_from: None,
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            system_time: nodedb_types::SystemTimeScope::Current,
            returning: Some(spec.clone()),
            rls_filters: rls_filters.clone(),
            limit: None,
        });
        let PhysicalPlan::Columnar(ColumnarOp::Delete {
            returning,
            rls_filters: decoded_filters,
            ..
        }) = round_trip(&delete)
        else {
            panic!("decoded to the wrong shape");
        };
        assert_eq!(returning, Some(spec.clone()));
        assert_eq!(decoded_filters, rls_filters);

        let resolved_update = PhysicalPlan::Columnar(ColumnarOp::ResolvedUpdate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cols"),
            rows: vec![(
                nodedb_types::Value::Integer(1),
                vec![
                    nodedb_types::Value::Integer(1),
                    nodedb_types::Value::String("x".into()),
                ],
            )],
            expected_versions: vec![42],
            system_from: None,
            rls_write_check: RlsWriteCheck::decided_earlier_in_request(),
            returning: Some(spec.clone()),
            rls_filters: rls_filters.clone(),
        });
        let PhysicalPlan::Columnar(ColumnarOp::ResolvedUpdate {
            expected_versions,
            returning,
            rls_filters: decoded_filters,
            ..
        }) = round_trip(&resolved_update)
        else {
            panic!("decoded to the wrong shape");
        };
        assert_eq!(expected_versions, vec![42]);
        assert_eq!(returning, Some(spec.clone()));
        assert_eq!(decoded_filters, rls_filters);

        let resolved_delete = PhysicalPlan::Columnar(ColumnarOp::ResolvedDelete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cols"),
            pks: vec![nodedb_types::Value::Integer(1)],
            expected_versions: vec![77],
            system_from: None,
            rls_write_check: RlsWriteCheck::decided_earlier_in_request(),
            provenance: None,
            returning: Some(spec.clone()),
            rls_filters: rls_filters.clone(),
        });
        let PhysicalPlan::Columnar(ColumnarOp::ResolvedDelete {
            expected_versions,
            returning,
            rls_filters: decoded_filters,
            ..
        }) = round_trip(&resolved_delete)
        else {
            panic!("decoded to the wrong shape");
        };
        assert_eq!(expected_versions, vec![77]);
        assert_eq!(returning, Some(spec));
        assert_eq!(decoded_filters, rls_filters);
    }

    #[test]
    fn sync_truncate_round_trips_with_provenance() {
        let plan = PhysicalPlan::Columnar(ColumnarOp::Truncate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cols"),
            restart_identity: false,
            system_from: None,
            erase_history: false,
            provenance: Some(sync_provenance()),
        });
        let PhysicalPlan::Columnar(ColumnarOp::Truncate { provenance, .. }) = round_trip(&plan)
        else {
            panic!("decoded to the wrong shape");
        };
        assert_eq!(provenance, Some(sync_provenance()));
    }
}
