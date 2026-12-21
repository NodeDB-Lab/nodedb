use nodedb_array::schema::ArraySchemaBuilder;
use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
use nodedb_array::schema::dim_spec::{DimSpec, DimType};
use nodedb_array::tile::sparse_tile::{SparseRow, SparseTileBuilder};
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::domain::{Domain, DomainBound};
use nodedb_types::{OPEN_UPPER, Surrogate};

use super::*;

fn schema() -> ArraySchema {
    ArraySchemaBuilder::new("g")
        .dim(DimSpec::new(
            "x",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
        ))
        .attr(AttrSpec::new("v", AttrType::Int64, true))
        .tile_extents(vec![4])
        .build()
        .expect("schema")
}

/// A tombstone, an erasure and a live row of one tile version export in
/// row order, each live row with its own attributes.
#[test]
fn a_flushed_tile_exports_every_row_kind() {
    let s = schema();
    let mut b = SparseTileBuilder::new(&s);
    let rows = [
        (1, RowKind::Tombstone, None),
        (2, RowKind::Live, Some(20)),
        (3, RowKind::GdprErased, None),
        (4, RowKind::Live, Some(40)),
    ];
    for (x, kind, v) in rows {
        let attrs: Vec<CellValue> = v.map(CellValue::Int64).into_iter().collect();
        b.push_row(SparseRow {
            coord: &[CoordValue::Int64(x)],
            attrs: &attrs,
            // Only a live row carries an identity.
            surrogate: (kind == RowKind::Live).then_some(Surrogate::new(x as u32)),
            valid_from_ms: 0,
            valid_until_ms: OPEN_UPPER,
            kind,
        })
        .expect("push");
    }
    let mut out = Vec::new();
    sparse_versions(&b.build(), 70, 3, &mut out).expect("export");

    assert_eq!(out.len(), 4);
    assert!(out.iter().all(|v| v.system_from_ms == 70));
    assert!(out.iter().all(|v| v.placement == 3));
    assert_eq!((out[0].payload.is_none(), out[0].erased), (true, false));
    assert_eq!((out[2].payload.is_none(), out[2].erased), (true, true));
    let live = |i: usize| out[i].payload.as_ref().expect("live").attrs.clone();
    assert_eq!(live(1), vec![CellValue::Int64(20)]);
    assert_eq!(live(3), vec![CellValue::Int64(40)]);
    assert_eq!(out[3].coord, vec![CoordValue::Int64(4)]);
    let surrogate = |i: usize| out[i].payload.as_ref().expect("live").surrogate;
    assert_eq!(surrogate(1), Surrogate::new(2));
    assert_eq!(surrogate(3), Surrogate::new(4));
}

#[test]
fn a_memtable_sentinel_exports_its_kind() {
    let tomb = version(vec![CoordValue::Int64(1)], 5, 0, &[0xFF]).expect("tombstone");
    assert_eq!((tomb.payload.is_none(), tomb.erased), (true, false));
    let erased = version(vec![CoordValue::Int64(1)], 5, 0, &[0xFE]).expect("erasure");
    assert_eq!((erased.payload.is_none(), erased.erased), (true, true));
}
