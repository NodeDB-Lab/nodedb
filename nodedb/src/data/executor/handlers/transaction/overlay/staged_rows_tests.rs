// SPDX-License-Identifier: BUSL-1.1

use nodedb_types::columnar::{ColumnDef, ColumnType};
use nodedb_types::{DatabaseId, RowIdentity, Surrogate, TenantId};

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::handlers::transaction::stage_write::kv_row_identity;

const TXN: TxnId = TxnId::new(7);

fn coll_key() -> CollKey {
    (DatabaseId::DEFAULT, TenantId::new(1), "docs".to_string())
}

fn text(value: &str) -> Value {
    Value::String(value.to_string())
}

fn hold_columnar_engine(core: &mut CoreLoop) {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("body", ColumnType::String),
        ColumnDef::nullable("emb", ColumnType::Vector(2)),
    ])
    .expect("valid schema");
    core.columnar_engines.insert(
        coll_key(),
        nodedb_columnar::MutationEngine::new("docs".to_string(), schema),
    );
}

fn stage(core: &mut CoreLoop, slot: u32, identity: &RowIdentity, body: Vec<u8>) {
    core.txn_overlay_mut(TXN)
        .insert_put(coll_key(), slot, identity, body)
        .expect("stage");
}

fn key(slot: u32) -> StorageKey {
    StorageKey::for_surrogate(Surrogate::new(slot))
}

/// The row a read of `slot` returns, as a value.
fn read_value(core: &CoreLoop, slot: u32) -> Value {
    let rows = core
        .staged_rows(TXN, &coll_key())
        .expect("staged rows")
        .expect("the collection has staged rows");
    match rows.read_msgpack(&key(slot)).expect("read") {
        StagedRead::Row(row) => nodedb_types::value_from_msgpack(&row).expect("a msgpack row"),
        other => panic!("slot {slot} must read its staged row, got {other:?}"),
    }
}

#[test]
fn a_staged_columnar_row_reads_as_a_map_by_column_name() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    hold_columnar_engine(&mut core);
    let row = Value::Array(vec![
        text("b"),
        text("red hen"),
        Value::Array(vec![Value::Float(0.0), Value::Float(1.0)]),
    ]);
    let body = nodedb_types::value_to_msgpack(&row).expect("encode");
    stage(
        &mut core,
        2,
        &RowIdentity::for_surrogate(Surrogate::new(2)),
        body.clone(),
    );

    let Value::Object(read) = read_value(&core, 2) else {
        panic!("a columnar row must read as a map");
    };
    assert_eq!(read.get("id"), Some(&text("b")));
    assert_eq!(read.get("body"), Some(&text("red hen")));

    let rows = core
        .staged_rows(TXN, &coll_key())
        .expect("staged rows")
        .expect("staged");
    let doc = core
        .staged_indexed_doc(&rows, 2, &body)
        .expect("decode")
        .expect("a columnar row is indexed");
    assert_eq!(doc["body"], "red hen");
    assert_eq!(doc["emb"].as_array().map(Vec::len), Some(2));
}

#[test]
fn a_staged_kv_value_reads_with_its_key_before_the_engine_holds_a_table() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let value = Value::Object(std::collections::HashMap::from([(
        "body".to_string(),
        text("red hen"),
    )]));
    stage(
        &mut core,
        3,
        &kv_row_identity(b"k1"),
        nodedb_types::value_to_msgpack(&value).expect("encode"),
    );
    core.txn_overlay_mut(TXN).note_kv_rows(&coll_key());

    let Value::Object(read) = read_value(&core, 3) else {
        panic!("a KV row must read as a map");
    };
    assert_eq!(read.get("key"), Some(&text("k1")));
    assert_eq!(read.get("body"), Some(&text("red hen")));
}

#[test]
fn a_read_tells_an_unwritten_row_from_a_removed_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    assert!(
        core.staged_rows(TXN, &coll_key())
            .expect("staged rows")
            .is_none(),
        "a transaction that staged nothing has no staged rows"
    );
    core.txn_overlay_mut(TXN)
        .insert_tombstone(
            coll_key(),
            4,
            &RowIdentity::for_surrogate(Surrogate::new(4)),
        )
        .expect("stage");
    let read = |core: &CoreLoop, slot| {
        core.staged_rows(TXN, &coll_key())
            .expect("staged rows")
            .expect("staged")
            .read(&key(slot))
            .expect("read")
    };
    assert_eq!(read(&core, 4), StagedRead::Hidden);
    assert_eq!(read(&core, 5), StagedRead::Base);

    core.txn_overlay_mut(TXN)
        .mark_truncated(coll_key())
        .expect("stage");
    assert_eq!(read(&core, 5), StagedRead::Hidden);
}

#[test]
fn a_columnar_body_that_is_no_row_is_a_typed_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    hold_columnar_engine(&mut core);
    let body = nodedb_types::value_to_msgpack(&Value::Integer(1)).expect("encode");
    stage(
        &mut core,
        6,
        &RowIdentity::for_surrogate(Surrogate::new(6)),
        body,
    );
    let rows = core
        .staged_rows(TXN, &coll_key())
        .expect("staged rows")
        .expect("staged");
    assert!(matches!(
        rows.read(&key(6)),
        Err(crate::Error::Serialization { .. })
    ));
}
