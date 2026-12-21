use std::collections::HashMap;

use nodedb_types::columnar::{ColumnDef, ColumnType};

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::types::VShardId;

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

fn version(ts: i64, id: i64, v: i64) -> Vec<Value> {
    vec![
        Value::Integer(ts),
        Value::Integer(0),
        Value::Integer(i64::MAX),
        Value::Integer(id),
        Value::Integer(v),
    ]
}

fn image(ts: i64, id: i64, v: i64) -> Value {
    let names = ["_ts_system", "_ts_valid_from", "_ts_valid_until", "id", "v"];
    Value::Object(
        names
            .iter()
            .map(|n| n.to_string())
            .zip(version(ts, id, v))
            .collect::<HashMap<_, _>>(),
    )
}

/// A bitemporal install keeps every base row. An image of the same key
/// supersedes its base row, a removed key closes with a tombstone at the
/// row's stamp, and a key-changing image closes the old key and binds
/// the new one.
#[test]
fn a_bitemporal_install_keeps_every_base_row_as_history() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key = (DatabaseId::DEFAULT, TenantId::new(1), "bt".to_string());
    let mut engine = nodedb_columnar::MutationEngine::new("bt".to_string(), schema());
    for (s, (ts, id, v)) in [(100, 1, 10), (200, 2, 20), (300, 3, 30)]
        .into_iter()
        .enumerate()
    {
        engine
            .insert_with_surrogate(&version(ts, id, v), Surrogate::new(s as u32 + 1), ts)
            .expect("seed");
    }
    core.columnar_engines.insert(key.clone(), engine);

    let txn = 1_000;
    let rows = vec![
        ImageRow {
            surrogate: Surrogate::new(1),
            prior_pk: Some(Value::Integer(1)),
            image: Some(image(txn, 1, 11)),
            system_from: Some(txn),
        },
        ImageRow {
            surrogate: Surrogate::new(2),
            prior_pk: Some(Value::Integer(2)),
            image: None,
            system_from: Some(txn),
        },
        ImageRow {
            surrogate: Surrogate::new(3),
            prior_pk: Some(Value::Integer(3)),
            image: Some(image(txn, 4, 30)),
            system_from: Some(txn),
        },
    ];
    let task = CoreLoop::replay_task(
        TenantId::new(1),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        PhysicalPlan::Columnar(ColumnarOp::Truncate {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "bt"),
            restart_identity: false,
            system_from: None,
            erase_history: false,
            provenance: None,
        }),
        None,
    );
    core.install_columnar_images(&task, "bt", &[], &rows)
        .expect("install");

    let engine = core.columnar_engines.get(&key).expect("engine");
    assert_eq!(
        engine.memtable().row_count(),
        7,
        "3 base rows, 2 tombstones, 2 images"
    );
    let bound = |id: i64| engine.pk_index().contains(&encode_pk(&Value::Integer(id)));
    let closed = |id: i64| {
        engine
            .closed_location(&encode_pk(&Value::Integer(id)))
            .is_some()
    };
    assert!(bound(1) && !closed(1));
    assert!(!bound(2) && closed(2));
    assert!(!bound(3) && closed(3));
    assert!(bound(4));

    let read = |cut: nodedb_columnar::VersionCut| -> Vec<(i64, i64)> {
        let mut out: Vec<(i64, i64)> = engine
            .scan_memtable_versions(cut)
            .map(|row| match row.expect("read").2.as_slice() {
                [_, _, _, Value::Integer(id), Value::Integer(v)] => (*id, *v),
                other => panic!("unexpected cells {other:?}"),
            })
            .collect();
        out.sort_unstable();
        out
    };
    assert_eq!(
        read(nodedb_columnar::VersionCut::Current),
        vec![(1, 11), (4, 30)],
        "the state after the commit"
    );
    assert_eq!(
        read(nodedb_columnar::VersionCut::At(txn - 1)),
        vec![(1, 10), (2, 20), (3, 30)],
        "the state before the commit"
    );
}
