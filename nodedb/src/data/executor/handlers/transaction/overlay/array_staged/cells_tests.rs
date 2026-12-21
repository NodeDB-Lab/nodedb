use super::*;
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_types::{Surrogate, TenantId};

fn aid(name: &str) -> ArrayId {
    ArrayId::new(TenantId::new(1), name)
}

fn coord(x: i64, y: i64) -> Vec<CoordValue> {
    vec![CoordValue::Int64(x), CoordValue::Int64(y)]
}

fn put(v: f64) -> StagedCellPut {
    StagedCellPut {
        attrs: vec![CellValue::Float64(v)],
        surrogate: Surrogate::new(1),
        system_from_ms: 0,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
    }
}

#[test]
fn stage_cell_put_then_visible() {
    let mut overlay = ArrayTxnOverlay::new();
    overlay
        .stage_cell_put(aid("a"), coord(1, 2), put(3.5))
        .unwrap();
    let out: Vec<_> = overlay
        .staged_cells(&aid("a"))
        .collect::<crate::Result<_>>()
        .unwrap();
    assert_eq!(out, vec![(coord(1, 2), put(3.5))]);
    assert_eq!(
        overlay
            .staged_cell_presence(&aid("a"), &coord(1, 2))
            .unwrap(),
        Some(true)
    );
    assert!(!overlay.is_cell_tombstoned(&aid("a"), &coord(1, 2)).unwrap());
    assert!(overlay.touches(&aid("a")));
    assert!(!overlay.touches(&aid("b")));
}

#[test]
fn stage_cell_delete_tombstones_and_clears_put() {
    let mut overlay = ArrayTxnOverlay::new();
    overlay
        .stage_cell_put(aid("a"), coord(1, 2), put(1.0))
        .unwrap();
    overlay.stage_cell_delete(aid("a"), coord(1, 2)).unwrap();
    assert!(overlay.is_cell_tombstoned(&aid("a"), &coord(1, 2)).unwrap());
    assert_eq!(
        overlay
            .staged_cell_presence(&aid("a"), &coord(1, 2))
            .unwrap(),
        Some(false)
    );
    assert_eq!(overlay.staged_cells(&aid("a")).count(), 0);
    let tombs: Vec<_> = overlay
        .tombstoned_coords(&aid("a"))
        .collect::<crate::Result<_>>()
        .unwrap();
    assert_eq!(tombs, vec![coord(1, 2)]);
}

#[test]
fn stage_put_after_delete_clears_tombstone() {
    let mut overlay = ArrayTxnOverlay::new();
    overlay.stage_cell_delete(aid("a"), coord(1, 2)).unwrap();
    overlay
        .stage_cell_put(aid("a"), coord(1, 2), put(9.0))
        .unwrap();
    assert!(!overlay.is_cell_tombstoned(&aid("a"), &coord(1, 2)).unwrap());
    assert_eq!(overlay.staged_cells(&aid("a")).count(), 1);
}

#[test]
fn untouched_cell_reports_none() {
    let mut overlay = ArrayTxnOverlay::new();
    overlay
        .stage_cell_put(aid("a"), coord(1, 2), put(1.0))
        .unwrap();
    assert_eq!(
        overlay
            .staged_cell_presence(&aid("a"), &coord(2, 2))
            .unwrap(),
        None
    );
    assert_eq!(
        overlay
            .staged_cell_presence(&aid("b"), &coord(1, 2))
            .unwrap(),
        None
    );
}

#[test]
fn staged_cells_matching_applies_predicate() {
    let mut overlay = ArrayTxnOverlay::new();
    overlay
        .stage_cell_put(aid("a"), coord(1, 1), put(1.0))
        .unwrap();
    overlay
        .stage_cell_put(aid("a"), coord(5, 5), put(5.0))
        .unwrap();
    let out: Vec<_> = overlay
        .staged_cells_matching(&aid("a"), |c| c[0] == CoordValue::Int64(5))
        .collect::<crate::Result<_>>()
        .unwrap();
    assert_eq!(out, vec![(coord(5, 5), put(5.0))]);
}

#[test]
fn arrays_are_isolated() {
    let mut overlay = ArrayTxnOverlay::new();
    overlay
        .stage_cell_put(aid("a"), coord(1, 1), put(1.0))
        .unwrap();
    assert_eq!(overlay.staged_cells(&aid("b")).count(), 0);
    assert_eq!(overlay.tombstoned_coords(&aid("b")).count(), 0);
}
