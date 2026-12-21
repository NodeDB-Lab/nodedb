use nodedb_array::tile::cell_payload::CellPayload;
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_types::{OPEN_UPPER, Surrogate};

use super::*;

fn version(x: i64, stamp: i64, value: Option<i64>) -> ArrayCellVersion {
    ArrayCellVersion {
        coord: vec![CoordValue::Int64(x)],
        system_from_ms: stamp,
        payload: value.map(|v| CellPayload {
            valid_from_ms: 0,
            valid_until_ms: OPEN_UPPER,
            attrs: vec![CellValue::Int64(v)],
            surrogate: Surrogate::new(99),
        }),
        erased: false,
        placement: 0,
    }
}

/// Every version of one coordinate lands in one unit, in system-time
/// order.
#[test]
fn a_coordinates_versions_form_one_ordered_unit() {
    let units = coord_units(
        "grid",
        vec![
            version(2, 30, Some(1)),
            version(1, 20, None),
            version(1, 10, Some(7)),
        ],
    )
    .expect("units");
    assert_eq!(units.len(), 2);
    for unit in &units {
        let stamps: Vec<i64> = unit.versions.iter().map(|v| v.system_from_ms).collect();
        let mut sorted = stamps.clone();
        sorted.sort();
        assert_eq!(stamps, sorted);
    }
    let x1 = units
        .iter()
        .find(|unit| unit.versions.len() == 2)
        .expect("x = 1");
    assert!(
        x1.has_live_version(),
        "a coordinate with a live version binds"
    );
}

/// The record keeps every stamp and the erasure flag, and every live
/// version takes the destination's surrogate.
#[test]
fn the_restore_record_keeps_every_stamp() {
    let array_id = ArrayId::new(TenantId::new(1), "grid");
    let units =
        coord_units("grid", vec![version(1, 10, Some(7)), version(1, 20, None)]).expect("units");
    let surrogates = BTreeMap::from([(units[0].pk.clone(), Surrogate::new(5))]);
    let redo = restore_redo(&array_id, 9, units, &surrogates).expect("redo");
    assert_eq!(redo.vshard_id, 9);
    assert_eq!(redo.puts.len(), 1);
    assert_eq!(redo.puts[0].system_from_ms, 10);
    assert_eq!(redo.puts[0].surrogate, Surrogate::new(5));
    assert_eq!(redo.deletes.len(), 1);
    assert_eq!(redo.deletes[0].system_from_ms, 20);
    assert!(!redo.deletes[0].erasure);
}
