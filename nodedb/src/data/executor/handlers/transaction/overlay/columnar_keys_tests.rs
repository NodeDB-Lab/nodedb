// SPDX-License-Identifier: BUSL-1.1

use nodedb_types::RowIdentity;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};

use super::*;

type CollKey = (DatabaseId, TenantId, String);

fn coll_key() -> CollKey {
    (DatabaseId::DEFAULT, TenantId::new(1), "geo".to_string())
}

fn key_cols() -> ColumnarKeyColumns {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("n", ColumnType::Int64),
    ])
    .expect("schema");
    ColumnarKeyColumns::require(&schema, "test").expect("key columns")
}

fn row(id: &str, n: i64) -> Vec<Value> {
    vec![Value::String(id.into()), Value::Integer(n)]
}

fn pk(id: &str) -> Vec<u8> {
    encode_pk(&Value::String(id.into()))
}

/// Stage `values` on `slot` for the committed row whose key is `base`.
fn stage(overlay: &mut TxnOverlay, slot: u32, base: Option<&str>, values: Vec<Value>) {
    let identity = RowIdentity::from_user_key(format!("slot-{slot}"));
    let body = nodedb_types::value_to_msgpack(&Value::Array(values)).expect("row body");
    overlay
        .insert_put(coll_key(), slot, &identity, body)
        .expect("stage put");
    note_base(overlay, slot, base);
}

fn note_base(overlay: &mut TxnOverlay, slot: u32, base: Option<&str>) {
    if let Some(base) = base {
        let key = nodedb_types::value_to_msgpack(&Value::String(base.into())).expect("base key");
        overlay
            .note_base_pk(&coll_key(), slot, key)
            .expect("note base key");
    }
}

fn read(overlay: &TxnOverlay) -> StagedColumnarKeys {
    StagedColumnarKeys::read(overlay, &coll_key(), &key_cols()).expect("staged keys")
}

/// Committed rows `a` and `b` carry surrogate 7. A write of `a` on slot 7
/// leaves `b` as it is.
#[test]
fn a_write_touches_the_row_of_its_key_only() {
    let mut overlay = TxnOverlay::new();
    stage(&mut overlay, 7, Some("a"), row("a", 9));
    let keys = read(&overlay);
    assert_eq!(
        keys.view(&pk("a")),
        BaseRowView::Replaced {
            slot: 7,
            row: &row("a", 9)
        }
    );
    assert_eq!(keys.view(&pk("b")), BaseRowView::Kept);
}

/// A staged row on a slot no committed row carries still replaces the row of
/// its key.
#[test]
fn a_row_on_a_slot_of_its_own_replaces_the_row_of_its_key() {
    let mut overlay = TxnOverlay::new();
    stage(&mut overlay, 7, Some("b"), row("b", 7));
    stage(&mut overlay, u32::MAX - 1, Some("a"), row("a", 9));
    let keys = read(&overlay);
    assert_eq!(
        keys.view(&pk("a")),
        BaseRowView::Replaced {
            slot: u32::MAX - 1,
            row: &row("a", 9)
        }
    );
    assert_eq!(
        keys.view(&pk("b")),
        BaseRowView::Replaced {
            slot: 7,
            row: &row("b", 7)
        }
    );
}

/// A key change removes the row it came from. The row at the new key is an
/// addition, so it stands in for no committed row.
#[test]
fn a_moved_row_removes_the_row_it_came_from() {
    let mut overlay = TxnOverlay::new();
    stage(&mut overlay, 7, Some("a"), row("b", 1));
    let keys = read(&overlay);
    assert_eq!(keys.view(&pk("a")), BaseRowView::Removed);
    assert_eq!(keys.view(&pk("b")), BaseRowView::Kept);
}

#[test]
fn a_deleted_row_is_removed_by_its_key() {
    let mut overlay = TxnOverlay::new();
    overlay
        .insert_tombstone(coll_key(), 7, &RowIdentity::from_user_key("slot-7"))
        .expect("stage delete");
    note_base(&mut overlay, 7, Some("a"));
    let keys = read(&overlay);
    assert_eq!(keys.view(&pk("a")), BaseRowView::Removed);
    assert_eq!(keys.view(&pk("b")), BaseRowView::Kept);
}

#[test]
fn a_truncated_collection_keeps_no_committed_row() {
    let mut overlay = TxnOverlay::new();
    overlay.mark_truncated(coll_key()).expect("truncate");
    stage(&mut overlay, 7, None, row("a", 5));
    let keys = read(&overlay);
    assert_eq!(keys.view(&pk("a")), BaseRowView::Removed);
    assert_eq!(keys.view(&pk("b")), BaseRowView::Removed);
}
