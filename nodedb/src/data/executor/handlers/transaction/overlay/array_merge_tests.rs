use super::*;
use crate::data::executor::handlers::transaction::overlay::StagedCellPut;
use nodedb_array::schema::ArraySchemaBuilder;
use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
use nodedb_array::schema::dim_spec::{DimSpec, DimType};
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::domain::{Domain, DomainBound};
use nodedb_types::{Surrogate, TenantId};

fn schema() -> ArraySchema {
    ArraySchemaBuilder::new("a")
        .dim(DimSpec::new(
            "x",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
        ))
        .attr(AttrSpec::new("v", AttrType::Int64, true))
        .tile_extents(vec![4])
        .build()
        .unwrap()
}

fn aid() -> ArrayId {
    ArrayId::new(TenantId::new(1), "a")
}

fn coord(x: i64) -> Vec<CoordValue> {
    vec![CoordValue::Int64(x)]
}

fn put(v: i64) -> StagedCellPut {
    StagedCellPut {
        attrs: vec![CellValue::Int64(v)],
        surrogate: Surrogate::new(1000 + v as u32),
        system_from_ms: 0,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
    }
}

fn base_tile(schema: &ArraySchema, cells: &[(i64, i64)]) -> SparseTile {
    let mut b = SparseTileBuilder::new(schema);
    for (x, v) in cells {
        b.push_row(SparseRow::live(
            &coord(*x),
            &[CellValue::Int64(*v)],
            Surrogate::new(*x as u32 + 1),
            0,
            i64::MAX,
        ))
        .unwrap();
    }
    b.build()
}

fn cells_of(tiles: &[(u64, SparseTile)]) -> Vec<(i64, i64)> {
    let mut out = Vec::new();
    for (_, tile) in tiles {
        let mut live = 0usize;
        for row in 0..tile.row_count() {
            if tile.row_kind(row).unwrap() != RowKind::Live {
                continue;
            }
            let CoordValue::Int64(x) =
                tile.dim_dicts[0].values[tile.dim_dicts[0].indices[row] as usize]
            else {
                panic!("int coord");
            };
            let CellValue::Int64(v) = tile.attr_cols[0][live] else {
                panic!("int attr");
            };
            live += 1;
            out.push((x, v));
        }
    }
    out.sort_unstable();
    out
}

#[test]
fn tombstone_drops_base_row_and_keeps_siblings() {
    let schema = schema();
    let mut overlay = ArrayTxnOverlay::new();
    overlay.stage_cell_delete(aid(), coord(1)).unwrap();
    let mut tiles = vec![(0u64, base_tile(&schema, &[(1, 10), (2, 20)]))];
    merge_overlay(&overlay, &aid(), &schema, None, &mut tiles).unwrap();
    assert_eq!(cells_of(&tiles), vec![(2, 20)]);
}

#[test]
fn staged_put_shadows_base_row_and_appends() {
    let schema = schema();
    let mut overlay = ArrayTxnOverlay::new();
    overlay.stage_cell_put(aid(), coord(1), put(99)).unwrap();
    overlay.stage_cell_put(aid(), coord(9), put(9)).unwrap();
    let mut tiles = vec![(0u64, base_tile(&schema, &[(1, 10), (2, 20)]))];
    merge_overlay(&overlay, &aid(), &schema, None, &mut tiles).unwrap();
    assert_eq!(cells_of(&tiles), vec![(1, 99), (2, 20), (9, 9)]);
}

#[test]
fn empty_base_tile_is_dropped_after_tombstoning() {
    let schema = schema();
    let mut overlay = ArrayTxnOverlay::new();
    overlay.stage_cell_delete(aid(), coord(1)).unwrap();
    let mut tiles = vec![(0u64, base_tile(&schema, &[(1, 10)]))];
    merge_overlay(&overlay, &aid(), &schema, None, &mut tiles).unwrap();
    assert!(tiles.is_empty());
}

#[test]
fn valid_at_filters_staged_puts() {
    let schema = schema();
    let mut overlay = ArrayTxnOverlay::new();
    overlay
        .stage_cell_put(
            aid(),
            coord(1),
            StagedCellPut {
                valid_from_ms: 100,
                valid_until_ms: 200,
                ..put(1)
            },
        )
        .unwrap();
    let mut tiles = Vec::new();
    merge_overlay(&overlay, &aid(), &schema, Some(50), &mut tiles).unwrap();
    assert!(tiles.is_empty());
    merge_overlay(&overlay, &aid(), &schema, Some(150), &mut tiles).unwrap();
    assert_eq!(cells_of(&tiles), vec![(1, 1)]);
}

#[test]
fn other_array_is_untouched() {
    let schema = schema();
    let mut overlay = ArrayTxnOverlay::new();
    overlay
        .stage_cell_put(ArrayId::new(TenantId::new(1), "b"), coord(1), put(1))
        .unwrap();
    let mut tiles = vec![(0u64, base_tile(&schema, &[(1, 10)]))];
    merge_overlay(&overlay, &aid(), &schema, None, &mut tiles).unwrap();
    assert_eq!(cells_of(&tiles), vec![(1, 10)]);
}
