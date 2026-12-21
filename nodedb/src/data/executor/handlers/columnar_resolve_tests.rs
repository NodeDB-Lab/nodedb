use nodedb_physical::physical_plan::{ColumnarInsertIntent, UpdateValue};
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
use nodedb_types::{DatabaseId, RlsWriteCheck, TenantId};

use super::*;
use crate::bridge::envelope::Status;
use crate::bridge::scan_filter::{FilterOp, ScanFilter};
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::columnar_write::ColumnarInsertParams;

fn bob_predicate() -> RlsWriteCheck {
    RlsWriteCheck::Predicate(
        zerompk::to_msgpack_vec(&vec![ScanFilter {
            field: "owner".into(),
            op: FilterOp::Eq,
            value: Value::String("bob".into()),
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("encode predicate"),
    )
}

#[test]
fn update_resolve_refuses_preimage_and_displaced_pk_takeover() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let coll = "col_upd_takeover";
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::required("owner", ColumnType::String),
    ])
    .expect("schema");
    let schema_bytes = zerompk::to_msgpack_vec(&schema).expect("encode schema");
    let row = |id: &str, owner: &str| {
        Value::Object(std::collections::HashMap::from([
            ("id".to_string(), Value::String(id.into())),
            ("owner".to_string(), Value::String(owner.into())),
        ]))
    };
    let payload = nodedb_types::value_to_msgpack(&Value::Array(vec![
        row("r_bob", "bob"),
        row("r_alice", "alice"),
    ]))
    .expect("payload");
    let seeded = core.execute_columnar_insert(
        &task,
        ColumnarInsertParams {
            collection: coll,
            payload: &payload,
            format: "msgpack",
            intent: ColumnarInsertIntent::Insert,
            on_conflict_updates: &[],
            surrogates: &[],
            schema_bytes: &schema_bytes,
            provenance: None,
            system_from: None,
            restored_versions: &[],
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
            spatial_undo: None,
        },
    );
    assert_eq!(seeded.status, Status::Ok);

    let key = (DatabaseId::DEFAULT, TenantId::new(1), coll.to_string());
    let key_columns = ColumnarKeyColumns::require(&schema, "UPDATE").expect("keys");
    let check = bob_predicate();

    // Pre-image owned by alice cannot be claimed by SET owner = 'bob'.
    let preimage_err = core
        .resolve_columnar_update_rows(ResolveUpdateRowsParams {
            key: &key,
            schema: &schema,
            key_columns: &key_columns,
            filter_predicates: &[ScanFilter {
                field: "id".into(),
                op: FilterOp::Eq,
                value: Value::String("r_alice".into()),
                clauses: Vec::new(),
                expr: None,
            }],
            updates: &[(
                "owner".into(),
                UpdateValue::Literal(
                    nodedb_types::value_to_msgpack(&Value::String("bob".into())).expect("lit"),
                ),
            )],
            rls_write_check: &check,
            tid: 1,
            collection: coll,
        })
        .expect_err("taking over alice row via pre-image must refuse");
    assert!(matches!(preimage_err, crate::Error::RejectedAuthz { .. }));

    // Updating bob's own row's PK onto alice's existing PK must also refuse.
    let displaced_err = core
        .resolve_columnar_update_rows(ResolveUpdateRowsParams {
            key: &key,
            schema: &schema,
            key_columns: &key_columns,
            filter_predicates: &[ScanFilter {
                field: "id".into(),
                op: FilterOp::Eq,
                value: Value::String("r_bob".into()),
                clauses: Vec::new(),
                expr: None,
            }],
            updates: &[(
                "id".into(),
                UpdateValue::Literal(
                    nodedb_types::value_to_msgpack(&Value::String("r_alice".into())).expect("lit"),
                ),
            )],
            rls_write_check: &check,
            tid: 1,
            collection: coll,
        })
        .expect_err("displacing alice row via PK update must refuse");
    assert!(matches!(displaced_err, crate::Error::RejectedAuthz { .. }));

    // Renaming bob's own row onto an unoccupied PK succeeds.
    let moved = core
        .resolve_columnar_update_rows(ResolveUpdateRowsParams {
            key: &key,
            schema: &schema,
            key_columns: &key_columns,
            filter_predicates: &[ScanFilter {
                field: "id".into(),
                op: FilterOp::Eq,
                value: Value::String("r_bob".into()),
                clauses: Vec::new(),
                expr: None,
            }],
            updates: &[(
                "id".into(),
                UpdateValue::Literal(
                    nodedb_types::value_to_msgpack(&Value::String("r_bob_2".into())).expect("lit"),
                ),
            )],
            rls_write_check: &check,
            tid: 1,
            collection: coll,
        })
        .expect("moving own row to unoccupied PK must succeed");
    assert_eq!(moved.len(), 1);
}

#[test]
fn resolve_rejects_duplicate_target_pks_and_unmatched_collisions_with_23505() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let coll = "col_upd_dup_pk";
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("v", ColumnType::Int64),
    ])
    .expect("schema");
    let schema_bytes = zerompk::to_msgpack_vec(&schema).expect("encode schema");
    let row = |id: i64, v: i64| {
        Value::Object(std::collections::HashMap::from([
            ("id".to_string(), Value::Integer(id)),
            ("v".to_string(), Value::Integer(v)),
        ]))
    };
    let payload = nodedb_types::value_to_msgpack(&Value::Array(vec![row(1, 10), row(2, 20)]))
        .expect("payload");
    let seeded = core.execute_columnar_insert(
        &task,
        ColumnarInsertParams {
            collection: coll,
            payload: &payload,
            format: "msgpack",
            intent: ColumnarInsertIntent::Insert,
            on_conflict_updates: &[],
            surrogates: &[],
            schema_bytes: &schema_bytes,
            provenance: None,
            system_from: None,
            restored_versions: &[],
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
            spatial_undo: None,
        },
    );
    assert_eq!(seeded.status, Status::Ok);

    let key = (DatabaseId::DEFAULT, TenantId::new(1), coll.to_string());
    let key_columns = ColumnarKeyColumns::require(&schema, "UPDATE").expect("keys");

    // Duplicate target PK across two matched rows: SET id = 99
    let dup_matched = core
        .resolve_columnar_update_rows(ResolveUpdateRowsParams {
            key: &key,
            schema: &schema,
            key_columns: &key_columns,
            filter_predicates: &[],
            updates: &[(
                "id".into(),
                UpdateValue::Literal(
                    nodedb_types::value_to_msgpack(&Value::Integer(99)).expect("lit"),
                ),
            )],
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            tid: 1,
            collection: coll,
        })
        .expect_err("duplicate target PK across matched rows must reject");
    assert!(matches!(
        dup_matched,
        crate::Error::RejectedConstraint { ref constraint, .. } if constraint == "unique"
    ));

    // Collision with unmatched live row: SET id = 2 WHERE id = 1
    let dup_unmatched = core
        .resolve_columnar_update_rows(ResolveUpdateRowsParams {
            key: &key,
            schema: &schema,
            key_columns: &key_columns,
            filter_predicates: &[ScanFilter {
                field: "id".into(),
                op: FilterOp::Eq,
                value: Value::Integer(1),
                clauses: Vec::new(),
                expr: None,
            }],
            updates: &[(
                "id".into(),
                UpdateValue::Literal(
                    nodedb_types::value_to_msgpack(&Value::Integer(2)).expect("lit"),
                ),
            )],
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            tid: 1,
            collection: coll,
        })
        .expect_err("collision with unmatched live row must reject");
    assert!(matches!(
        dup_unmatched,
        crate::Error::RejectedConstraint { ref constraint, .. } if constraint == "unique"
    ));
}
