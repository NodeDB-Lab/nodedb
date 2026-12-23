use nodedb_types::RowIdentity;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
use nodedb_types::value::Value;

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;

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

fn key_bytes(id: i64) -> Vec<u8> {
    nodedb_types::value_to_msgpack(&Value::Integer(id)).expect("encode key")
}

/// Every staged row takes the transaction's ordinal. A row whose key
/// holds a version at or above it rises one above that version, and a
/// later row on a key an earlier row stamped rises above that stamp.
#[test]
fn each_staged_row_takes_the_txn_ordinal_raised_per_key() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let coll_key = (DatabaseId::DEFAULT, TenantId::new(1), "bt".to_string());
    let txn = 1_000;
    let mut engine = nodedb_columnar::MutationEngine::new("bt".to_string(), schema());
    engine.insert(&version(100, 1, 10), 0).expect("insert");
    engine.insert(&version(200, 2, 20), 0).expect("insert");
    engine.insert(&version(txn + 50, 3, 30), 0).expect("insert");
    core.columnar_engines.insert(coll_key.clone(), engine);

    let mut overlay = TxnOverlay::new();
    // Surrogate 1: an update of id 1.
    overlay.note_base_pk(&coll_key, 1, key_bytes(1)).unwrap();
    let body = nodedb_types::value_to_msgpack(&Value::Array(version(0, 1, 11)))
        .expect("encode staged row");
    overlay
        .insert_put(coll_key.clone(), 1, &RowIdentity::from_user_key("1"), body)
        .unwrap();
    // Surrogate 2: a delete of id 2.
    overlay.note_base_pk(&coll_key, 2, key_bytes(2)).unwrap();
    overlay
        .insert_tombstone(coll_key.clone(), 2, &RowIdentity::from_user_key("2"))
        .unwrap();
    // Surrogate 3: a delete of id 3, whose version sits above the txn.
    overlay.note_base_pk(&coll_key, 3, key_bytes(3)).unwrap();
    overlay
        .insert_tombstone(coll_key.clone(), 3, &RowIdentity::from_user_key("3"))
        .unwrap();
    // Surrogate 4: another staged row on id 1's key.
    let again = nodedb_types::value_to_msgpack(&Value::Array(version(0, 1, 12)))
        .expect("encode staged row");
    overlay
        .insert_put(
            coll_key.clone(),
            4,
            &RowIdentity::from_user_key("1b"),
            again,
        )
        .unwrap();

    let stamps = core
        .columnar_txn_stamps(
            &overlay,
            &coll_key,
            core.columnar_engines.get(&coll_key).map(|e| e.schema()),
            txn,
        )
        .expect("stamps")
        .expect("bitemporal");
    assert_eq!(
        stamps.into_iter().collect::<Vec<_>>(),
        vec![(1, txn), (2, txn), (3, txn + 51), (4, txn + 1)]
    );
}

/// After a staged truncate, a row on a key with a stored version rises
/// above the tombstone the truncate closes it with, and a row on a new
/// key takes the transaction's ordinal.
#[test]
fn a_row_after_a_staged_truncate_rises_above_its_keys_tombstone() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let coll_key = (DatabaseId::DEFAULT, TenantId::new(1), "bt".to_string());
    let txn = 1_000;
    let mut engine = nodedb_columnar::MutationEngine::new("bt".to_string(), schema());
    engine.insert(&version(100, 1, 10), 0).expect("insert");
    engine.insert(&version(txn + 50, 2, 20), 0).expect("insert");
    core.columnar_engines.insert(coll_key.clone(), engine);

    let mut overlay = TxnOverlay::new();
    overlay.mark_truncated(coll_key.clone()).unwrap();
    for (surrogate, id) in [(1, 1), (2, 2), (3, 3)] {
        let body = nodedb_types::value_to_msgpack(&Value::Array(version(0, id, 7)))
            .expect("encode staged row");
        overlay
            .insert_put(
                coll_key.clone(),
                surrogate,
                &RowIdentity::from_user_key(id.to_string()),
                body,
            )
            .unwrap();
    }

    let stamps = core
        .columnar_txn_stamps(
            &overlay,
            &coll_key,
            core.columnar_engines.get(&coll_key).map(|e| e.schema()),
            txn,
        )
        .expect("stamps")
        .expect("bitemporal");
    // id 1's tombstone takes the txn ordinal, id 2's rises above its
    // version, and id 3 has no stored version.
    assert_eq!(
        stamps.into_iter().collect::<Vec<_>>(),
        vec![(1, txn + 1), (2, txn + 52), (3, txn)]
    );
}
