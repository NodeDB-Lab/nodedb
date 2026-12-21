use super::super::types::StagedCellPut;
use super::*;
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_types::{Surrogate, TenantId};

fn aid() -> ArrayId {
    ArrayId::new(TenantId::new(1), "a")
}

fn coord(x: i64) -> Vec<CoordValue> {
    vec![CoordValue::Int64(x)]
}

fn put(v: i64) -> StagedCellPut {
    StagedCellPut {
        attrs: vec![CellValue::Int64(v)],
        surrogate: Surrogate::new(1),
        system_from_ms: 0,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
    }
}

#[test]
fn rollback_to_removes_put_added_after_marker() {
    let mut overlay = ArrayTxnOverlay::new();
    overlay.stage_cell_put(aid(), coord(1), put(1)).unwrap();
    let marker = overlay.journal_len();
    overlay.stage_cell_put(aid(), coord(2), put(2)).unwrap();
    assert_eq!(overlay.staged_cells(&aid()).count(), 2);

    overlay.rollback_to(marker).unwrap();

    let out: Vec<_> = overlay
        .staged_cells(&aid())
        .collect::<crate::Result<_>>()
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].0, coord(1));
    assert_eq!(overlay.journal_len(), marker);
}

#[test]
fn rollback_to_restores_prior_body_for_reoverwritten_cell() {
    let mut overlay = ArrayTxnOverlay::new();
    overlay.stage_cell_put(aid(), coord(1), put(1)).unwrap();
    let marker = overlay.journal_len();
    overlay.stage_cell_put(aid(), coord(1), put(9)).unwrap();

    overlay.rollback_to(marker).unwrap();

    let out: Vec<_> = overlay
        .staged_cells(&aid())
        .collect::<crate::Result<_>>()
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].1, put(1));
}

#[test]
fn rollback_to_restores_tombstone_cleared_by_reput() {
    let mut overlay = ArrayTxnOverlay::new();
    overlay.stage_cell_delete(aid(), coord(1)).unwrap();
    let marker = overlay.journal_len();
    overlay.stage_cell_put(aid(), coord(1), put(7)).unwrap();
    assert!(!overlay.is_cell_tombstoned(&aid(), &coord(1)).unwrap());

    overlay.rollback_to(marker).unwrap();

    assert!(overlay.is_cell_tombstoned(&aid(), &coord(1)).unwrap());
    assert_eq!(overlay.staged_cells(&aid()).count(), 0);
}

#[test]
fn rollback_to_restores_put_cleared_by_delete() {
    let mut overlay = ArrayTxnOverlay::new();
    overlay.stage_cell_put(aid(), coord(1), put(5)).unwrap();
    let marker = overlay.journal_len();
    overlay.stage_cell_delete(aid(), coord(1)).unwrap();

    overlay.rollback_to(marker).unwrap();

    assert!(!overlay.is_cell_tombstoned(&aid(), &coord(1)).unwrap());
    let out: Vec<_> = overlay
        .staged_cells(&aid())
        .collect::<crate::Result<_>>()
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].1, put(5));
}

#[test]
fn rollback_to_current_len_is_noop() {
    let mut overlay = ArrayTxnOverlay::new();
    overlay.stage_cell_put(aid(), coord(1), put(1)).unwrap();
    let marker = overlay.journal_len();
    overlay.rollback_to(marker).unwrap();
    assert_eq!(overlay.staged_cells(&aid()).count(), 1);
}

#[test]
fn freeze_system_from_is_sticky() {
    let overlay = ArrayTxnOverlay::new();
    assert_eq!(overlay.resolved_system_from(), None);
    assert_eq!(overlay.freeze_system_from(42), 42);
    assert_eq!(overlay.freeze_system_from(99), 42);
    assert_eq!(overlay.resolved_system_from(), Some(42));
}
