use nodedb_physical::physical_plan::TimeseriesOp;

use super::super::plan::test_support::{
    apply, cache_with_tree, injected_resources, readable, sorted,
};
use crate::bridge::envelope::PhysicalPlan;

/// A timeseries scan over a governed collection narrows to the readable
/// subtree instead of returning every series.
#[test]
fn timeseries_scan_is_narrowed_to_the_readable_subtree() {
    let cache = cache_with_tree("metrics");
    let mut plan = PhysicalPlan::Timeseries(TimeseriesOp::Scan {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "metrics",
        ),
        time_range: (0, 1),
        projection: Vec::new(),
        limit: 0,
        filters: Vec::new(),
        sort_keys: Vec::new(),
        bucket_interval_ms: 0,
        group_by: Vec::new(),
        aggregates: Vec::new(),
        gap_fill: String::new(),
        computed_columns: Vec::new(),
        rls_filters: Vec::new(),
        system_time: Default::default(),
        valid_at_ms: None,
        having: Vec::new(),
        tiering: None,
        output_columns: Vec::new(),
    });
    assert!(apply(&mut plan, &cache).is_ok());
    match &plan {
        PhysicalPlan::Timeseries(TimeseriesOp::Scan { rls_filters, .. }) => {
            assert_eq!(sorted(injected_resources(rls_filters)), readable());
        }
        other => panic!("plan shape changed: {other:?}"),
    }
}

fn write_predicate_bytes(check: &nodedb_types::RlsWriteCheck) -> &[u8] {
    match check {
        nodedb_types::RlsWriteCheck::Predicate(bytes) => bytes.as_slice(),
        other => panic!("expected Predicate check, got {other:?}"),
    }
}

#[test]
fn columnar_and_timeseries_writes_inject_subtree_write_check_and_truncate_refuses() {
    use nodedb_physical::physical_plan::{ColumnarInsertIntent, ColumnarOp};

    use super::super::plan::test_support::{apply_as, assert_refused, superuser_auth};

    let cache = cache_with_tree("events");
    let coll = nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "events");

    let mut insert = PhysicalPlan::Columnar(ColumnarOp::Insert {
        collection: coll.clone(),
        payload: Vec::new(),
        format: "msgpack".into(),
        intent: ColumnarInsertIntent::Insert,
        on_conflict_updates: Vec::new(),
        surrogates: Vec::new(),
        schema_bytes: Vec::new(),
        provenance: None,
        wal_lsn: None,
        system_from: None,
        restored_versions: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(apply(&mut insert, &cache).is_ok());
    match &insert {
        PhysicalPlan::Columnar(ColumnarOp::Insert {
            rls_write_check, ..
        }) => {
            assert_eq!(
                sorted(injected_resources(write_predicate_bytes(rls_write_check))),
                vec!["doc_a".to_owned()]
            );
        }
        other => panic!("unexpected plan: {other:?}"),
    }

    let mut resolved_update = PhysicalPlan::Columnar(ColumnarOp::ResolvedUpdate {
        collection: coll.clone(),
        rows: Vec::new(),
        expected_versions: Vec::new(),
        system_from: None,
        rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
        returning: None,
        rls_filters: Vec::new(),
        new_surrogates: Vec::new(),
    });
    assert!(apply(&mut resolved_update, &cache).is_ok());
    match &resolved_update {
        PhysicalPlan::Columnar(ColumnarOp::ResolvedUpdate {
            rls_write_check, ..
        }) => {
            assert_eq!(
                sorted(injected_resources(write_predicate_bytes(rls_write_check))),
                vec!["doc_a".to_owned()]
            );
        }
        other => panic!("unexpected plan: {other:?}"),
    }

    let mut resolved_delete = PhysicalPlan::Columnar(ColumnarOp::ResolvedDelete {
        collection: coll.clone(),
        pks: vec![nodedb_types::Value::Integer(1)],
        expected_versions: Vec::new(),
        system_from: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        provenance: None,
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(apply(&mut resolved_delete, &cache).is_ok());
    match &resolved_delete {
        PhysicalPlan::Columnar(ColumnarOp::ResolvedDelete {
            rls_write_check, ..
        }) => {
            assert_eq!(
                sorted(injected_resources(write_predicate_bytes(rls_write_check))),
                vec!["doc_a".to_owned()]
            );
        }
        other => panic!("unexpected plan: {other:?}"),
    }

    let mut col_trunc = PhysicalPlan::Columnar(ColumnarOp::Truncate {
        collection: coll.clone(),
        restart_identity: false,
        system_from: None,
        erase_history: false,
        provenance: None,
    });
    assert_refused(apply(&mut col_trunc, &cache), "events");
    assert!(apply_as(&mut col_trunc, &cache, &superuser_auth()).is_ok());

    let mut ts_ingest = PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
        collection: coll.clone(),
        payload: Vec::new(),
        format: "msgpack".into(),
        wal_lsn: None,
        surrogates: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(apply(&mut ts_ingest, &cache).is_ok());
    match &ts_ingest {
        PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
            rls_write_check, ..
        }) => {
            assert_eq!(
                sorted(injected_resources(write_predicate_bytes(rls_write_check))),
                vec!["doc_a".to_owned()]
            );
        }
        other => panic!("unexpected plan: {other:?}"),
    }

    let mut ts_trunc = PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
        collection: coll,
        restart_identity: false,
    });
    assert_refused(apply(&mut ts_trunc, &cache), "events");
    assert!(apply_as(&mut ts_trunc, &cache, &superuser_auth()).is_ok());
}
