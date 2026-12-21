use nodedb_array::tile::cell_payload::CellPayload;
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_types::{OPEN_UPPER, Surrogate};

use super::*;

fn live(x: i64, v: i64, surrogate: u32) -> ArrayCellVersion {
    ArrayCellVersion {
        coord: vec![CoordValue::Int64(x)],
        system_from_ms: 10,
        payload: Some(CellPayload {
            valid_from_ms: 0,
            valid_until_ms: OPEN_UPPER,
            attrs: vec![CellValue::Int64(v)],
            surrogate: Surrogate::new(surrogate),
        }),
        erased: false,
        placement: 0,
    }
}

fn row(version: &ArrayCellVersion) -> Row {
    let coord = zerompk::to_msgpack_vec(&version.coord).expect("coord");
    array_row("grid", &coord, version, true).expect("row")
}

/// A restored cell under another surrogate hashes the same. A changed
/// value, system time or row kind does not. Every version of one
/// coordinate shares its key and carries its own stamp.
#[test]
fn the_digest_ignores_surrogates_only() {
    let source = row(&live(1, 7, 3));
    assert_eq!(source.hash, row(&live(1, 7, 99)).hash);
    assert_eq!(source.key, row(&live(1, 7, 99)).key);
    assert_ne!(source.hash, row(&live(1, 8, 3)).hash);
    let later = ArrayCellVersion {
        system_from_ms: 11,
        ..live(1, 7, 3)
    };
    assert_eq!(source.key, row(&later).key);
    assert_ne!(source.hash, row(&later).hash);
    assert_eq!(row(&later).stamp, Some(11));
    let tombstone = ArrayCellVersion {
        payload: None,
        ..live(1, 7, 3)
    };
    let erased = ArrayCellVersion {
        erased: true,
        ..tombstone.clone()
    };
    assert_ne!(row(&tombstone).hash, row(&erased).hash);
    assert_ne!(row(&tombstone).hash, source.hash);
}

/// The current state ignores the system time and the surrogate. A
/// tombstone and an erasure state the same absence, apart from a live
/// cell.
#[test]
fn the_state_is_the_newest_version_without_its_system_time() {
    let source = row(&live(1, 7, 3));
    let later = ArrayCellVersion {
        system_from_ms: 99,
        ..live(1, 7, 4)
    };
    assert_eq!(source.state, row(&later).state);
    assert_ne!(source.state, row(&live(1, 8, 3)).state);
    let tombstone = ArrayCellVersion {
        payload: None,
        ..live(1, 7, 3)
    };
    let erased = ArrayCellVersion {
        erased: true,
        ..tombstone.clone()
    };
    assert_eq!(row(&tombstone).state, row(&erased).state);
    assert_ne!(row(&tombstone).state, source.state);
}

/// Only the newest version of a coordinate carries the state.
#[test]
fn only_the_newest_version_carries_the_state() {
    let older = live(1, 7, 3);
    let newer = ArrayCellVersion {
        system_from_ms: 20,
        payload: None,
        ..live(1, 7, 3)
    };
    let blob = ArrayCellsBlob {
        database_id: 0,
        tenant_id: 1,
        array: "grid".into(),
        vshard: 0,
        cells: zerompk::to_msgpack_vec(&vec![older, newer]).expect("encode"),
    };
    let (shapes, binds) = (
        super::super::walk::Shapes::new(),
        super::super::walk::BindIndex::default(),
    );
    let walk = Walk {
        tenant_id: 1,
        database_id: crate::types::DatabaseId::DEFAULT,
        shapes: &shapes,
        binds: &binds,
        kek: None,
    };
    let mut rows = Vec::new();
    walk.arrays(&[blob], &mut |row| rows.push(row))
        .expect("walk");
    let states: Vec<(Option<i64>, bool)> = rows
        .iter()
        .map(|row| (row.stamp, row.state.is_some()))
        .collect();
    assert_eq!(states, vec![(Some(10), false), (Some(20), true)]);
}
