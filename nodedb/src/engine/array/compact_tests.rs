use crate::engine::array::engine::{ArrayEngine, ArrayEngineConfig};
use crate::engine::array::test_support::{aid, put_one, schema};
use tempfile::TempDir;

#[test]
fn compaction_merges_l0_segments() {
    let dir = TempDir::new().unwrap();
    let mut cfg = ArrayEngineConfig::new(dir.path().to_path_buf());
    cfg.flush_cell_threshold = 1;
    let mut e = ArrayEngine::new(cfg).unwrap();
    e.open_array(aid(), schema(), 0x1).unwrap();
    for i in 0..4 {
        let lsn = (i as u64) + 1;
        put_one(&mut e, i, 0, i, lsn);
        e.flush(
            &aid(),
            crate::types::replay_stamp::ReplayStamp::through(lsn),
        )
        .unwrap();
    }
    assert_eq!(e.store(&aid()).unwrap().manifest().segments.len(), 4);
    let merged = e.maybe_compact(&aid(), None).unwrap();
    assert!(merged);
    let m = e.store(&aid()).unwrap().manifest();
    assert_eq!(m.segments.len(), 1);
    assert_eq!(m.segments[0].level, 1);
}
