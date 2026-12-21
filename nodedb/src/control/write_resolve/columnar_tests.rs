use nodedb_types::{
    DatabaseId, QualifiedCollection, ReturningColumns, ReturningItem, SystemTimeScope,
};

use super::*;

#[test]
fn resolver_preserves_returning_and_rls_filters_on_resolved_ops() {
    let spec = ReturningSpec {
        columns: ReturningColumns::Named(vec![ReturningItem::Column {
            name: "id".to_string(),
            alias: None,
        }]),
        precommit: None,
    };
    let rls_filters = vec![1, 2, 3];
    let write_check = RlsWriteCheck::Predicate(vec![4, 5, 6]);
    let collection = QualifiedCollection::new(DatabaseId::DEFAULT, "items");

    let update_op = ColumnarOp::Update {
        collection: collection.clone(),
        filters: Vec::new(),
        updates: Vec::new(),
        system_from: None,
        rls_write_check: write_check.clone(),
        system_time: SystemTimeScope::Current,
        returning: Some(spec.clone()),
        rls_filters: rls_filters.clone(),
    };
    let resolver = resolver_for_columnar_op(&update_op).expect("update resolver");
    let resolved = resolver
        .apply(ResolvedRows::Update {
            rows: Vec::new(),
            expected_versions: vec![7],
        })
        .expect("apply update");
    match resolved {
        PhysicalPlan::Columnar(ColumnarOp::ResolvedUpdate {
            expected_versions,
            returning,
            rls_filters: filters,
            rls_write_check,
            ..
        }) => {
            assert_eq!(expected_versions, vec![7]);
            assert_eq!(returning, Some(spec.clone()));
            assert_eq!(filters, rls_filters);
            assert_eq!(rls_write_check, RlsWriteCheck::decided_earlier_in_request());
        }
        other => panic!("expected ResolvedUpdate, got {other:?}"),
    }

    let delete_op = ColumnarOp::Delete {
        collection,
        filters: Vec::new(),
        system_from: None,
        rls_write_check: write_check,
        system_time: SystemTimeScope::Current,
        returning: Some(spec.clone()),
        rls_filters: rls_filters.clone(),
        limit: None,
    };
    let resolver = resolver_for_columnar_op(&delete_op).expect("delete resolver");
    let resolved = resolver
        .apply(ResolvedRows::Delete {
            pks: Vec::new(),
            expected_versions: vec![9],
        })
        .expect("apply delete");
    match resolved {
        PhysicalPlan::Columnar(ColumnarOp::ResolvedDelete {
            expected_versions,
            returning,
            rls_filters: filters,
            rls_write_check,
            ..
        }) => {
            assert_eq!(expected_versions, vec![9]);
            assert_eq!(returning, Some(spec));
            assert_eq!(filters, rls_filters);
            assert_eq!(rls_write_check, RlsWriteCheck::decided_earlier_in_request());
        }
        other => panic!("expected ResolvedDelete, got {other:?}"),
    }
}

#[test]
fn multicore_merged_resolve_dml_payload_round_trips_update_and_delete() {
    use crate::control::server::payload_merge::merge_msgpack_arrays;

    let expected_rows = vec![
        (
            Value::Integer(1),
            vec![Value::Integer(1), Value::String("a".into())],
        ),
        (
            Value::Integer(2),
            vec![Value::Integer(2), Value::String("b".into())],
        ),
    ];
    let expected_update_versions = vec![10_i64, 20_i64];
    let update_entries: Vec<(Value, Vec<Value>, i64)> = expected_rows
        .iter()
        .cloned()
        .zip(expected_update_versions.iter().copied())
        .map(|((pk, values), ver)| (pk, values, ver))
        .collect();
    let populated_update = zerompk::to_msgpack_vec(&update_entries).expect("encode update");
    let empty_update =
        zerompk::to_msgpack_vec(&Vec::<(Value, Vec<Value>, i64)>::new()).expect("encode empty");

    let merged_update =
        merge_msgpack_arrays(&[populated_update, empty_update]).expect("merge update");
    match decode_resolved_payload(true, "items", &merged_update).expect("decode update") {
        ResolvedRows::Update {
            rows,
            expected_versions,
        } => {
            assert_eq!(rows, expected_rows);
            assert_eq!(expected_versions, expected_update_versions);
        }
        _ => panic!("expected ResolvedRows::Update"),
    }

    let expected_pks = vec![Value::Integer(1), Value::Integer(2)];
    let expected_delete_versions = vec![30_i64, 40_i64];
    let delete_entries: Vec<(Value, i64)> = expected_pks
        .iter()
        .cloned()
        .zip(expected_delete_versions.iter().copied())
        .collect();
    let populated_delete = zerompk::to_msgpack_vec(&delete_entries).expect("encode delete");
    let empty_delete = zerompk::to_msgpack_vec(&Vec::<(Value, i64)>::new()).expect("encode empty");

    let merged_delete =
        merge_msgpack_arrays(&[empty_delete, populated_delete]).expect("merge delete");
    match decode_resolved_payload(false, "items", &merged_delete).expect("decode delete") {
        ResolvedRows::Delete {
            pks,
            expected_versions,
        } => {
            assert_eq!(pks, expected_pks);
            assert_eq!(expected_versions, expected_delete_versions);
        }
        _ => panic!("expected ResolvedRows::Delete"),
    }
}
