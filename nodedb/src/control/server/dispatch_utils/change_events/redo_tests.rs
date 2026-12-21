use nodedb_types::sync::wire::SyncProvenance;
use nodedb_wal::record::RecordType;

use super::*;
use crate::wal::{RedoRecord, RedoSubRecord};

fn named(collection: &str, row: &str, kind: RedoRowKind) -> RedoRowChange {
    RedoRowChange {
        collection: collection.to_owned(),
        row: row.to_owned(),
        kind,
    }
}

fn record(ops: Vec<RedoSubRecord>, row_changes: Vec<RedoRowChange>) -> Vec<u8> {
    RedoRecord {
        version: 1,
        ops,
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes,
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    }
    .to_bytes()
    .expect("encode redo")
}

fn doc_put(id: &str) -> RedoSubRecord {
    RedoSubRecord {
        record_type: RecordType::Put as u32,
        payload: zerompk::to_msgpack_vec(&(
            "orders",
            id,
            vec![0x80u8],
            None::<SyncProvenance>,
            7u32,
        ))
        .expect("encode"),
    }
}

#[test]
fn named_rows_publish_their_net_kind_once() {
    // The redo holds final images: `o1` inserted then updated, `o2`
    // updated, `o3` updated then deleted, `o4` inserted then deleted.
    let changes = vec![
        named("orders", "o1", RedoRowKind::Insert),
        named("orders", "o2", RedoRowKind::Update),
        named("orders", "o3", RedoRowKind::Delete),
        named("orders", "o4", RedoRowKind::NoChange),
    ];
    let meta = redo_change_meta(&record(vec![doc_put("o1"), doc_put("o2")], changes));
    assert_eq!(
        meta,
        vec![
            (
                "orders".to_owned(),
                RowIdentity::from_user_key("o1"),
                ChangeOperation::Insert
            ),
            (
                "orders".to_owned(),
                RowIdentity::from_user_key("o2"),
                ChangeOperation::Update
            ),
            (
                "orders".to_owned(),
                RowIdentity::from_user_key("o3"),
                ChangeOperation::Delete
            ),
        ]
    );
}

#[test]
fn a_whole_collection_change_names_every_row() {
    let changes = vec![
        named("metrics", EVERY_ROW, RedoRowKind::Delete),
        named("metrics", EVERY_ROW, RedoRowKind::Insert),
    ];
    let meta = redo_change_meta(&record(Vec::new(), changes));
    assert_eq!(
        meta,
        vec![
            ("metrics".to_owned(), every_row(), ChangeOperation::Delete),
            ("metrics".to_owned(), every_row(), ChangeOperation::Insert),
        ]
    );
}

#[test]
fn a_sub_op_no_entry_names_publishes_nothing() {
    // A put the record does not name is never read as an insert.
    let meta = redo_change_meta(&record(vec![doc_put("o1")], Vec::new()));
    assert!(meta.is_empty());
}

#[test]
fn a_malformed_redo_publishes_nothing() {
    assert!(redo_change_meta(b"not a redo").is_empty());
}
