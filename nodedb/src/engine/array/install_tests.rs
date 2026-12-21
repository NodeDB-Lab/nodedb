use nodedb_array::tile::cell_payload::CellPayload;
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_types::{OPEN_UPPER, Surrogate};
use tempfile::TempDir;

use super::*;
use crate::engine::array::engine::ArrayEngineConfig;
use crate::engine::array::test_support::{aid, put_one, schema};

fn cell(x: i64, y: i64, v: i64, system_from_ms: i64) -> ArrayCellVersion {
    ArrayCellVersion {
        coord: vec![CoordValue::Int64(x), CoordValue::Int64(y)],
        system_from_ms,
        payload: Some(CellPayload {
            valid_from_ms: 0,
            valid_until_ms: OPEN_UPPER,
            attrs: vec![CellValue::Int64(v)],
            surrogate: Surrogate::new(1),
        }),
        erased: false,
        placement: 5,
    }
}

fn versions(engine: &ArrayEngine) -> Vec<(Vec<CoordValue>, i64)> {
    let mut out: Vec<_> = export_store(engine.store(&aid()).expect("store"))
        .expect("export")
        .into_iter()
        .map(|v| (v.coord, v.system_from_ms))
        .collect();
    out.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    out
}

/// The replaced coordinates' versions go, the rest stay, the incoming
/// versions join, and a reopened store reads the same state.
#[test]
fn replace_keeps_other_cells_and_installs_incoming() {
    let dir = TempDir::new().expect("tempdir");
    let config = ArrayEngineConfig::new(dir.path().to_path_buf());
    let mut engine = ArrayEngine::new(config.clone()).expect("engine");
    engine.open_array(aid(), schema(), 0xCAFE).expect("open");
    put_one(&mut engine, 1, 1, 10, 1);
    put_one(&mut engine, 2, 2, 20, 2);
    engine
        .flush(&aid(), ReplayStamp::through(2))
        .expect("flush");
    put_one(&mut engine, 2, 2, 21, 3);

    let replaced = |coord: &[CoordValue]| coord.first() == Some(&CoordValue::Int64(2));
    engine
        .replace_cells(
            &aid(),
            schema(),
            0xCAFE,
            replaced,
            vec![cell(2, 2, 99, 50)],
            ReplayStamp::through(9),
        )
        .expect("replace");

    let expected = |engine: &ArrayEngine| {
        let found = versions(engine);
        assert_eq!(found.len(), 2, "{found:?}");
        // `put_one` writes at system time 0.
        assert!(
            found
                .iter()
                .any(|(c, t)| c[0] == CoordValue::Int64(1) && *t == 0)
        );
        assert!(
            found
                .iter()
                .any(|(c, t)| c[0] == CoordValue::Int64(2) && *t == 50)
        );
        // Each version keeps the vShard that stored it.
        let placements: Vec<(i64, u32)> = export_store(engine.store(&aid()).expect("store"))
            .expect("export")
            .into_iter()
            .map(|v| (v.system_from_ms, v.placement))
            .collect();
        assert!(placements.contains(&(0, 0)), "{placements:?}");
        assert!(placements.contains(&(50, 5)), "{placements:?}");
    };
    expected(&engine);
    assert!(
        engine
            .store(&aid())
            .expect("store")
            .manifest()
            .replay
            .skips(9)
    );

    let mut reopened = ArrayEngine::new(config).expect("engine");
    reopened
        .open_array(aid(), schema(), 0xCAFE)
        .expect("reopen");
    expected(&reopened);
}

#[test]
fn nothing_to_replace_leaves_the_store_alone() {
    let dir = TempDir::new().expect("tempdir");
    let mut engine =
        ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).expect("engine");
    engine.open_array(aid(), schema(), 0xCAFE).expect("open");
    put_one(&mut engine, 1, 1, 10, 1);
    engine
        .replace_cells(
            &aid(),
            schema(),
            0xCAFE,
            |_| false,
            Vec::new(),
            ReplayStamp::through(5),
        )
        .expect("replace");
    assert!(
        !engine
            .store(&aid())
            .expect("store")
            .manifest()
            .replay
            .skips(5)
    );
    assert_eq!(versions(&engine).len(), 1);
}
