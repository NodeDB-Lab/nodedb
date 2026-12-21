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
    let PhysicalPlan::Columnar(ColumnarOp::Truncate { provenance, .. }) = round_trip(&plan) else {
        panic!("decoded to the wrong shape");
    };
    assert_eq!(provenance, Some(sync_provenance()));
}
