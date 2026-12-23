use nodedb_types::columnar::{ColumnDef, ColumnType};
use nodedb_types::{DatabaseId, TenantId};

use super::*;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::columnar_mutation_apply::ColumnarDeleteMode;

fn schema() -> ColumnarSchema {
    ColumnarSchema::new(vec![
        ColumnDef::required("_ts_system", ColumnType::Int64),
        ColumnDef::required("_ts_valid_from", ColumnType::Int64),
        ColumnDef::required("_ts_valid_until", ColumnType::Int64),
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("v", ColumnType::Int64),
    ])
    .expect("valid")
}

/// Every version the memtable keeps, ended ones included.
fn all_versions(engine: &nodedb_columnar::MutationEngine) -> Vec<Vec<Value>> {
    engine
        .scan_memtable_versions(nodedb_columnar::VersionCut::All)
        .map(|r| r.map(|(_, _, values)| values))
        .collect::<Result<_, _>>()
        .expect("read")
}

fn version(ts: i64, id: i64, v: i64) -> Vec<Value> {
    vec![
        Value::Integer(ts),
        Value::Integer(0),
        Value::Integer(i64::MAX),
        Value::Integer(id),
        Value::Integer(v),
    ]
}

/// A close appends a tombstone with an empty valid interval, keeps the
/// closed version and unbinds the key. Its undo entry cuts the
/// tombstone, drops the closed-key entry and re-binds the key.
#[test]
fn a_close_appends_a_tombstone_and_its_undo_reverses_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key: ColumnarEngineKey = (DatabaseId::DEFAULT, TenantId::new(1), "bt".to_string());
    let mut engine = nodedb_columnar::MutationEngine::new("bt".to_string(), schema());
    engine.insert(&version(100, 1, 10), 0).expect("insert");
    core.columnar_engines.insert(key.clone(), engine);

    let mut undo = Vec::new();
    let outcome = core
        .apply_columnar_delete_pks(
            &key,
            &schema(),
            &[Value::Integer(1)],
            ColumnarDeleteMode::Close {
                system_from: Some(50),
            },
            Some(&mut undo),
        )
        .expect("close");
    assert_eq!(outcome.affected, 1);
    assert_eq!(outcome.closed_from, Some(1));

    let pk = encode_pk(&Value::Integer(1));
    let engine = core.columnar_engines.get(&key).expect("engine");
    let rows = all_versions(engine);
    let tombstone = vec![
        Value::Integer(101),
        Value::Integer(i64::MIN),
        Value::Integer(i64::MIN),
        Value::Integer(1),
        Value::Integer(10),
    ];
    assert_eq!(
        rows,
        vec![version(100, 1, 10), tombstone],
        "the tombstone rises above the version it closes"
    );
    assert!(!engine.pk_index().contains(&pk));
    assert!(engine.closed_location(&pk).is_some());

    undo.push(outcome.undo_entry(key.clone()));
    core.undo_memory_effects(key.0.as_u64(), key.1.as_u64(), undo)
        .expect("undo");
    let engine = core.columnar_engines.get(&key).expect("engine");
    assert_eq!(engine.memtable().row_count(), 1);
    assert_eq!(engine.pk_index().get(&pk).map(|loc| loc.row_index), Some(0));
    assert_eq!(engine.closed_location(&pk), None);
    assert_eq!(
        engine
            .scan_memtable_rows()
            .collect::<Result<Vec<_>, _>>()
            .expect("read"),
        vec![version(100, 1, 10)],
        "the closed version is current again"
    );
}

/// A key-changing update of a bitemporal key closes the old key with a
/// tombstone at the new version's stamp and keeps the old version.
#[test]
fn a_key_changing_update_closes_the_old_key() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key: ColumnarEngineKey = (DatabaseId::DEFAULT, TenantId::new(1), "bt".to_string());
    let mut engine = nodedb_columnar::MutationEngine::new("bt".to_string(), schema());
    engine.insert(&version(100, 1, 10), 0).expect("insert");
    core.columnar_engines.insert(key.clone(), engine);

    core.apply_columnar_update_rows(
        &make_default_task(),
        &key,
        &schema(),
        crate::data::executor::handlers::columnar_update_prepare::ColumnarUpdateRows {
            rows: &[(Value::Integer(1), version(0, 2, 10))],
            moved:
                crate::data::executor::handlers::columnar_update_prepare::MovedRowSurrogates::Bound(
                    &[Some(nodedb_types::Surrogate::new(9))],
                ),
        },
        Some(50),
        None,
    )
    .expect("update");

    let engine = core.columnar_engines.get(&key).expect("engine");
    let rows = all_versions(engine);
    let tombstone = vec![
        Value::Integer(101),
        Value::Integer(i64::MIN),
        Value::Integer(i64::MIN),
        Value::Integer(1),
        Value::Integer(10),
    ];
    assert_eq!(
        rows,
        vec![version(100, 1, 10), tombstone, version(101, 2, 10)]
    );
    let old = encode_pk(&Value::Integer(1));
    assert!(!engine.pk_index().contains(&old));
    assert!(engine.closed_location(&old).is_some());
    assert!(engine.pk_index().contains(&encode_pk(&Value::Integer(2))));
}
