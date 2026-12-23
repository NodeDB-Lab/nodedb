use super::*;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::columnar_update_prepare::MovedRowSurrogates;
use nodedb_types::columnar::{ColumnDef, ColumnType};
use nodedb_types::{DatabaseId, Surrogate};

fn schema() -> ColumnarSchema {
    ColumnarSchema {
        columns: vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::required("v", ColumnType::Int64),
        ],
        version: 1,
    }
}

#[test]
fn an_update_of_a_flushed_row_keeps_the_surrogate_its_segment_records() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key: ColumnarEngineKey = (
        DatabaseId::DEFAULT,
        crate::types::TenantId::new(1),
        "m".to_string(),
    );
    let mut engine = nodedb_columnar::MutationEngine::new("m".to_string(), schema());
    engine
        .insert_with_surrogate(
            &[Value::Integer(1), Value::Integer(10)],
            Surrogate::new(42),
            1,
        )
        .expect("insert");
    let segment_id = engine.next_segment_id();
    let sidecar = engine.memtable_surrogates().to_vec();
    let _drained = engine.memtable_mut().drain_optimized();
    engine.on_memtable_flushed(segment_id).expect("flush");
    core.columnar_engines.insert(key.clone(), engine);
    core.columnar_flushed_surrogates
        .insert(key.clone(), vec![sidecar]);

    let outcome = core
        .apply_columnar_update_rows(
            &make_default_task(),
            &key,
            &schema(),
            ColumnarUpdateRows {
                rows: &[(
                    Value::Integer(1),
                    vec![Value::Integer(1), Value::Integer(99)],
                )],
                moved: MovedRowSurrogates::Bound(&[]),
            },
            None,
            None,
        )
        .expect("apply");

    assert_eq!(outcome.affected, 1);
    let live: Vec<(Option<Surrogate>, Vec<Value>)> = core
        .columnar_engines
        .get(&key)
        .expect("engine")
        .scan_memtable_rows_with_surrogates()
        .collect::<Result<_, _>>()
        .expect("read");
    assert_eq!(
        live,
        vec![(
            Some(Surrogate::new(42)),
            vec![Value::Integer(1), Value::Integer(99)]
        )]
    );
}

fn two_row_key(core: &mut CoreLoop) -> ColumnarEngineKey {
    let key: ColumnarEngineKey = (
        DatabaseId::DEFAULT,
        crate::types::TenantId::new(1),
        "m".to_string(),
    );
    let mut engine = nodedb_columnar::MutationEngine::new("m".to_string(), schema());
    engine
        .insert(&[Value::Integer(1), Value::Integer(10)], 1)
        .expect("insert");
    engine
        .insert(&[Value::Integer(2), Value::Integer(20)], 1)
        .expect("insert");
    core.columnar_engines.insert(key.clone(), engine);
    key
}

fn live_rows(core: &CoreLoop, key: &ColumnarEngineKey) -> Vec<Vec<Value>> {
    core.columnar_engines
        .get(key)
        .expect("engine")
        .scan_memtable_rows()
        .collect::<Result<_, _>>()
        .expect("read")
}

fn bound_row(core: &CoreLoop, key: &ColumnarEngineKey, pk: i64) -> Option<RowLocation> {
    core.columnar_engines
        .get(key)
        .expect("engine")
        .pk_index()
        .get(&encode_pk(&Value::Integer(pk)))
        .copied()
}

#[test]
fn an_update_refused_partway_reverses_the_rows_it_already_changed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key = two_row_key(&mut core);

    // Row 2's post-image breaks NOT NULL, after row 1 is already updated.
    let result = core.apply_columnar_update_rows(
        &make_default_task(),
        &key,
        &schema(),
        ColumnarUpdateRows {
            rows: &[
                (
                    Value::Integer(1),
                    vec![Value::Integer(1), Value::Integer(11)],
                ),
                (Value::Integer(2), vec![Value::Integer(2), Value::Null]),
            ],
            moved: MovedRowSurrogates::Bound(&[]),
        },
        None,
        None,
    );

    match result {
        Err(crate::Error::RejectedConstraint { .. }) => {}
        Err(other) => panic!("expected the NOT NULL refusal, got {other:?}"),
        Ok(outcome) => panic!("expected a refusal, {} rows applied", outcome.affected),
    }
    assert_eq!(
        live_rows(&core, &key),
        vec![
            vec![Value::Integer(1), Value::Integer(10)],
            vec![Value::Integer(2), Value::Integer(20)],
        ]
    );
    assert_eq!(
        core.columnar_engines
            .get(&key)
            .expect("engine")
            .memtable()
            .row_count(),
        2
    );
    assert_eq!(bound_row(&core, &key, 1).map(|loc| loc.row_index), Some(0));
}

#[test]
fn a_delete_refused_partway_restores_the_rows_it_already_removed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key = two_row_key(&mut core);

    // PK 99 is unbound, after row 1 is already removed.
    let result = core.apply_columnar_delete_pks(
        &key,
        &schema(),
        &[Value::Integer(1), Value::Integer(99)],
        ColumnarDeleteMode::Close { system_from: None },
        None,
    );

    match result {
        Err(crate::Error::Storage { .. }) => {}
        Err(other) => panic!("expected the unbound-key refusal, got {other:?}"),
        Ok(outcome) => panic!("expected a refusal, {} rows applied", outcome.affected),
    }
    assert_eq!(
        live_rows(&core, &key),
        vec![
            vec![Value::Integer(1), Value::Integer(10)],
            vec![Value::Integer(2), Value::Integer(20)],
        ]
    );
    assert_eq!(bound_row(&core, &key, 1).map(|loc| loc.row_index), Some(0));
}

/// Rejects 101/102/103 on ids 2/3/4: a moved row that keeps the surrogate of
/// its old key. Mutation: store `prep.old_surrogate` in phase 2 of
/// `apply_columnar_update_phases`.
#[test]
fn a_key_shift_stores_each_row_under_the_surrogate_of_its_new_key() {
    use crate::bridge::envelope::Status;
    use crate::data::executor::handlers::columnar_mutation::ColumnarDml;
    use nodedb_physical::physical_plan::UpdateValue;
    use nodedb_query::expr::{BinaryOp, SqlExpr};
    use nodedb_types::RlsWriteCheck;

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key: ColumnarEngineKey = (
        DatabaseId::DEFAULT,
        crate::types::TenantId::new(1),
        "m".to_string(),
    );
    let mut engine = nodedb_columnar::MutationEngine::new("m".to_string(), schema());
    for (id, v, sur) in [(1, 10, 101), (2, 20, 102), (3, 30, 103)] {
        engine
            .insert_with_surrogate(
                &[Value::Integer(id), Value::Integer(v)],
                Surrogate::new(sur),
                1,
            )
            .expect("insert");
    }
    core.columnar_engines.insert(key.clone(), engine);

    let updates = vec![(
        "id".to_string(),
        UpdateValue::Expr(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column("id".to_string())),
            op: BinaryOp::Add,
            right: Box::new(SqlExpr::Literal(Value::Integer(1))),
        }),
    )];
    let resp = core.execute_columnar_update(
        &make_default_task(),
        ColumnarDml {
            collection: "m",
            filter_bytes: &[],
            system_from: None,
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
        },
        &updates,
        MovedRowSurrogates::Bound(&[
            Some(Surrogate::new(102)),
            Some(Surrogate::new(103)),
            Some(Surrogate::new(104)),
        ]),
        None,
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

    let mut rows: Vec<(Option<Surrogate>, i64, i64)> = core
        .columnar_engines
        .get(&key)
        .expect("engine")
        .scan_memtable_rows_with_surrogates()
        .map(|r| {
            let (sur, vals) = r.expect("read");
            let (Value::Integer(id), Value::Integer(v)) = (&vals[0], &vals[1]) else {
                panic!("unexpected row: {vals:?}");
            };
            (sur, *id, *v)
        })
        .collect();
    rows.sort_by_key(|r| r.1);
    assert_eq!(
        rows,
        vec![
            (Some(Surrogate::new(102)), 2, 10),
            (Some(Surrogate::new(103)), 3, 20),
            (Some(Surrogate::new(104)), 4, 30),
        ]
    );
    assert!(bound_row(&core, &key, 1).is_none());
    assert!(bound_row(&core, &key, 4).is_some());
}

/// Rejects 22 on id 1 and 11 on id 2: surrogates that follow the rows and not
/// the keys. Mutation: the same as for the key shift.
#[test]
fn pk_swap_a_and_b_preserves_both_rows_and_bitemporal_history() {
    use crate::bridge::envelope::Status;
    use crate::data::executor::handlers::columnar_mutation::ColumnarDml;
    use nodedb_physical::physical_plan::UpdateValue;
    use nodedb_query::expr::SqlExpr;
    use nodedb_types::RlsWriteCheck;
    use nodedb_types::columnar::schema::{TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL};

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key: ColumnarEngineKey = (
        DatabaseId::DEFAULT,
        crate::types::TenantId::new(1),
        "m".to_string(),
    );
    let mut engine = nodedb_columnar::MutationEngine::new("m".to_string(), schema());
    engine
        .insert_with_surrogate(
            &[Value::Integer(1), Value::Integer(10)],
            Surrogate::new(11),
            1,
        )
        .expect("insert 1");
    engine
        .insert_with_surrogate(
            &[Value::Integer(2), Value::Integer(20)],
            Surrogate::new(22),
            1,
        )
        .expect("insert 2");
    core.columnar_engines.insert(key.clone(), engine);

    let updates = vec![(
        "id".to_string(),
        UpdateValue::Expr(SqlExpr::Case {
            operand: Some(Box::new(SqlExpr::Column("id".to_string()))),
            when_thens: vec![(
                SqlExpr::Literal(Value::Integer(1)),
                SqlExpr::Literal(Value::Integer(2)),
            )],
            else_expr: Some(Box::new(SqlExpr::Literal(Value::Integer(1)))),
        }),
    )];
    let resp = core.execute_columnar_update(
        &make_default_task(),
        ColumnarDml {
            collection: "m",
            filter_bytes: &[],
            system_from: None,
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
        },
        &updates,
        MovedRowSurrogates::Bound(&[Some(Surrogate::new(22)), Some(Surrogate::new(11))]),
        None,
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

    let mut rows: Vec<(Option<Surrogate>, i64, i64)> = core
        .columnar_engines
        .get(&key)
        .expect("engine")
        .scan_memtable_rows_with_surrogates()
        .map(|r| {
            let (sur, vals) = r.expect("read");
            let (Value::Integer(id), Value::Integer(v)) = (&vals[0], &vals[1]) else {
                panic!("unexpected row: {vals:?}");
            };
            (sur, *id, *v)
        })
        .collect();
    rows.sort_by_key(|r| r.1);
    assert_eq!(
        rows,
        vec![
            (Some(Surrogate::new(11)), 1, 20),
            (Some(Surrogate::new(22)), 2, 10),
        ]
    );

    // Bitemporal reverse-order swap (2 -> 1 before 1 -> 2) preserves valid history and restore.
    let bt_key: ColumnarEngineKey = (
        DatabaseId::DEFAULT,
        crate::types::TenantId::new(1),
        "bt".to_string(),
    );
    let bt_schema = ColumnarSchema::new(vec![
        ColumnDef::required(TS_SYSTEM, ColumnType::Int64),
        ColumnDef::required(TS_VALID_FROM, ColumnType::Int64),
        ColumnDef::required(TS_VALID_UNTIL, ColumnType::Int64),
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("v", ColumnType::Int64),
    ])
    .expect("bt schema");
    let mut bt_engine = nodedb_columnar::MutationEngine::new("bt".to_string(), bt_schema.clone());
    bt_engine
        .insert(
            &[
                Value::Integer(100),
                Value::Integer(0),
                Value::Integer(i64::MAX),
                Value::Integer(1),
                Value::Integer(10),
            ],
            0,
        )
        .expect("insert 1");
    bt_engine
        .insert(
            &[
                Value::Integer(200),
                Value::Integer(0),
                Value::Integer(i64::MAX),
                Value::Integer(2),
                Value::Integer(20),
            ],
            0,
        )
        .expect("insert 2");
    core.columnar_engines.insert(bt_key.clone(), bt_engine);

    core.apply_columnar_update_rows(
        &make_default_task(),
        &bt_key,
        &bt_schema,
        ColumnarUpdateRows {
            rows: &[
                (
                    Value::Integer(2),
                    vec![
                        Value::Integer(200),
                        Value::Integer(0),
                        Value::Integer(i64::MAX),
                        Value::Integer(1),
                        Value::Integer(20),
                    ],
                ),
                (
                    Value::Integer(1),
                    vec![
                        Value::Integer(100),
                        Value::Integer(0),
                        Value::Integer(i64::MAX),
                        Value::Integer(2),
                        Value::Integer(10),
                    ],
                ),
            ],
            moved: MovedRowSurrogates::Bound(&[Some(Surrogate::new(31)), Some(Surrogate::new(32))]),
        },
        Some(300),
        None,
    )
    .expect("bitemporal swap");

    let bt_eng = core.columnar_engines.get(&bt_key).expect("bt engine");
    let at_250: Vec<(i64, i64)> = bt_eng
        .scan_memtable_versions(nodedb_columnar::VersionCut::At(250))
        .map(|r| {
            let vals = r.expect("read").2;
            (vals[3].as_i64().unwrap(), vals[4].as_i64().unwrap())
        })
        .collect();
    assert_eq!(at_250, vec![(1, 10), (2, 20)]);

    let stored = bt_eng.stored_versions(&[], &[], None).expect("stored");
    let mut restored = nodedb_columnar::MutationEngine::new("bt".to_string(), bt_schema);
    restored
        .install_versions(stored.iter().map(|v| nodedb_columnar::InstallRow {
            values: &v.values,
            surrogate: v.surrogate,
            sys_from: v.sys_from,
            sys_to: v.sys_to,
            clone_copy: false,
        }))
        .expect("restore bitemporal swap");
    let restored_live: Vec<(i64, i64)> = restored
        .scan_memtable_rows()
        .map(|r| {
            let vals = r.expect("read");
            (vals[3].as_i64().unwrap(), vals[4].as_i64().unwrap())
        })
        .collect();
    assert_eq!(restored_live, vec![(1, 20), (2, 10)]);
}

#[test]
fn duplicate_target_pk_is_rejected_with_23505_without_mutating() {
    use crate::bridge::envelope::ErrorCode;
    use crate::data::executor::handlers::columnar_mutation::ColumnarDml;
    use nodedb_physical::physical_plan::UpdateValue;
    use nodedb_types::RlsWriteCheck;

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key = two_row_key(&mut core);

    let resp = core.execute_columnar_update(
        &make_default_task(),
        ColumnarDml {
            collection: "m",
            filter_bytes: &[],
            system_from: None,
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
        },
        &[(
            "id".to_string(),
            UpdateValue::Literal(nodedb_types::value_to_msgpack(&Value::Integer(1)).expect("lit")),
        )],
        MovedRowSurrogates::Bound(&[]),
        None,
    );
    assert!(
        matches!(
            resp.error_code.as_deref(),
            Some(ErrorCode::RejectedConstraint { constraint, .. }) if constraint == "unique"
        ),
        "expected 23505 unique constraint rejection, got {:?}",
        resp.error_code
    );
    assert_eq!(
        live_rows(&core, &key),
        vec![
            vec![Value::Integer(1), Value::Integer(10)],
            vec![Value::Integer(2), Value::Integer(20)],
        ]
    );
}

/// Rejects a silent move under the old surrogate when the write carries none
/// for the new key. Mutation: return `old_surrogate` in place of
/// `unbound_new_key` in `prepare_columnar_updates`, and the update applies.
#[test]
fn a_moved_row_without_a_bound_surrogate_is_refused_and_changes_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key = two_row_key(&mut core);
    let rows = [(
        Value::Integer(1),
        vec![Value::Integer(3), Value::Integer(10)],
    )];

    let refused = core.apply_columnar_update_rows(
        &make_default_task(),
        &key,
        &schema(),
        ColumnarUpdateRows {
            rows: &rows,
            moved: MovedRowSurrogates::Bound(&[]),
        },
        None,
        None,
    );
    assert!(matches!(refused, Err(crate::Error::Internal { .. })));
    assert!(bound_row(&core, &key, 1).is_some());
    assert!(bound_row(&core, &key, 3).is_none());

    // A log record that names no surrogate still applies its committed move.
    core.apply_columnar_update_rows(
        &make_default_task(),
        &key,
        &schema(),
        ColumnarUpdateRows {
            rows: &rows,
            moved: MovedRowSurrogates::KeepOld,
        },
        None,
        None,
    )
    .expect("replay");
    assert!(bound_row(&core, &key, 1).is_none());
    assert!(bound_row(&core, &key, 3).is_some());
}
