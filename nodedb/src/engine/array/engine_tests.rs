use super::*;
use crate::engine::array::test_support::{aid, schema};

#[test]
fn open_array_idempotent_for_same_hash() {
    use crate::engine::array::wal::ArrayPutCell;
    use nodedb_array::types::cell_value::value::CellValue;
    use nodedb_array::types::coord::value::CoordValue;
    use tempfile::TempDir;

    let dir = TempDir::new().unwrap();
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    // First open registers the store and a put stamps memtable state.
    e.open_array(aid(), schema(), 0xC0FFEE).unwrap();
    e.put_cells(
        &aid(),
        0,
        vec![ArrayPutCell {
            coord: vec![CoordValue::Int64(4), CoordValue::Int64(4)],
            attrs: vec![CellValue::Int64(99)],
            surrogate: nodedb_types::Surrogate::new(1),
            system_from_ms: 0,
            valid_from_ms: 0,
            valid_until_ms: i64::MAX,
        }],
        1,
    )
    .unwrap();
    // Second open with the same hash must NOT reset state.
    e.open_array(aid(), schema(), 0xC0FFEE).unwrap();
    assert_eq!(
        e.store(&aid()).unwrap().memtable.stats().cell_count,
        1,
        "idempotent re-open must preserve memtable contents"
    );
}

/// A reopen with the same hash adopts the new schema, which differs only
/// in its georef, and keeps the flushed segments readable.
#[test]
fn open_array_same_hash_adopts_a_georef_change() {
    use crate::engine::array::test_support::put_one;
    use nodedb_array::schema::{ArrayGeoref, GeoTransform};
    use tempfile::TempDir;

    let dir = TempDir::new().unwrap();
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(aid(), schema(), 0xC0FFEE).unwrap();
    put_one(&mut e, 1, 1, 7, 1);
    e.flush(&aid(), crate::types::replay_stamp::ReplayStamp::through(2))
        .unwrap();

    let georef = ArrayGeoref {
        srid: nodedb_types::geometry::Srid::new(32647).expect("srid"),
        x_dim: 0,
        y_dim: 1,
        transform: Some(GeoTransform([600_000.0, 10.0, 0.0, 700_000.0, 0.0, -10.0])),
    };
    let geo = Arc::new(
        (*schema())
            .clone()
            .with_georef(Some(georef.clone()))
            .unwrap(),
    );
    e.open_array(aid(), geo, 0xC0FFEE).unwrap();
    let store = e.store(&aid()).unwrap();
    assert_eq!(store.schema().georef, Some(georef));
    assert_eq!(store.manifest().segments.len(), 1);
    assert_eq!(store.segments.len(), 1);
}

#[test]
fn open_array_rejects_different_hash() {
    use tempfile::TempDir;
    let dir = TempDir::new().unwrap();
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(aid(), schema(), 0xC0FFEE).unwrap();
    let err = e.open_array(aid(), schema(), 0xDEADBEEF).unwrap_err();
    match err {
        ArrayEngineError::SchemaMismatch { name } => assert_eq!(name, "g"),
        other => panic!("expected SchemaMismatch, got {other:?}"),
    }
}

#[test]
fn staged_drop_purges_without_exposing_stale_data() {
    use tempfile::TempDir;

    let dir = TempDir::new().unwrap();
    let id = aid();
    let mut engine = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    engine.open_array(id.clone(), schema(), 0xBEEF).unwrap();
    let live = array_dir(dir.path(), &id);
    let tombstone = drop_tombstone_dir(&live);

    engine.stage_drop_array(&id).unwrap();
    assert!(!live.exists());
    assert!(tombstone.exists());
    assert!(engine.open_array(id.clone(), schema(), 0xBEEF).is_err());

    // This is the authorized CREATE retry path after the prior DROP has
    // finalized its catalog deletion but its all-core purge was interrupted.
    engine.purge_finalized_drop_before_open(&id).unwrap();
    engine.open_array(id.clone(), schema(), 0xCAFE).unwrap();
    assert!(live.exists());
    assert!(!tombstone.exists());
}

#[test]
fn reopen_loads_manifest_and_segments() {
    use crate::engine::array::test_support::put_one;
    use tempfile::TempDir;

    let dir = TempDir::new().unwrap();
    let aid = aid();
    {
        let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
        e.open_array(aid.clone(), schema(), 0xBEEF).unwrap();
        put_one(&mut e, 1, 1, 7, 1);
        e.flush(&aid, crate::types::replay_stamp::ReplayStamp::through(2))
            .unwrap();
    }
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(aid.clone(), schema(), 0xBEEF).unwrap();
    let m = e.store(&aid).unwrap().manifest();
    assert_eq!(m.segments.len(), 1);
    assert_eq!(
        m.replay,
        crate::types::replay_stamp::ReplayStamp::through(2)
    );
}

/// A rekey moves the flushed store under the target identity, which
/// then opens with every segment. A replayed rekey is a no-op.
#[test]
fn rekey_moves_the_store_to_the_target_identity() {
    use crate::engine::array::test_support::put_one;
    use tempfile::TempDir;

    let dir = TempDir::new().unwrap();
    let from = aid();
    let to = ArrayId::in_database(
        from.tenant_id,
        nodedb_types::DatabaseId::new(from.database_id.as_u64() + 1),
        &from.name,
    );
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(from.clone(), schema(), 0xBEEF).unwrap();
    put_one(&mut e, 1, 1, 7, 1);
    e.flush(&from, crate::types::replay_stamp::ReplayStamp::through(2))
        .unwrap();

    e.rekey_array(&from, &to).unwrap();
    assert!(!e.is_open(&from));
    assert!(!array_dir(dir.path(), &from).exists());
    e.rekey_array(&from, &to).unwrap();

    e.open_array(to.clone(), schema(), 0xBEEF).unwrap();
    assert_eq!(e.store(&to).unwrap().manifest().segments.len(), 1);
}

#[test]
fn rekey_recovers_after_crash_between_rename_and_write_dir_key() {
    use crate::engine::array::test_support::put_one;
    use tempfile::TempDir;

    let dir = TempDir::new().unwrap();
    let from = aid();
    let to = ArrayId::in_database(
        from.tenant_id,
        nodedb_types::DatabaseId::new(from.database_id.as_u64() + 1),
        &from.name,
    );
    {
        let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
        e.open_array(from.clone(), schema(), 0xBEEF).unwrap();
        put_one(&mut e, 1, 1, 7, 1);
        e.flush(&from, crate::types::replay_stamp::ReplayStamp::through(2))
            .unwrap();
    }

    // Simulate a crash after `rename(&source, &target)` and before `write_dir_key(&target, to)`.
    let source = array_dir(dir.path(), &from);
    let target = array_dir(dir.path(), &to);
    std::fs::create_dir_all(target.parent().unwrap()).unwrap();
    std::fs::rename(&source, &target).unwrap();
    assert_eq!(read_dir_key(&target).unwrap(), Some(from.clone()));

    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    assert!(
        e.open_array(to.clone(), schema(), 0xBEEF).is_err(),
        "stale KEY == from wedges open_array(to) before recovery"
    );

    e.rekey_array(&from, &to).unwrap();
    assert_eq!(read_dir_key(&target).unwrap(), Some(to.clone()));
    e.open_array(to.clone(), schema(), 0xBEEF).unwrap();
    assert_eq!(e.store(&to).unwrap().manifest().segments.len(), 1);

    // An unrelated target holding a third array's key must be refused, not clobbered.
    let other = ArrayId::in_database(
        from.tenant_id,
        nodedb_types::DatabaseId::new(from.database_id.as_u64() + 2),
        "other",
    );
    let other_target = array_dir(dir.path(), &other);
    e.open_array(other.clone(), schema(), 0xBEEF).unwrap();
    assert!(e.rekey_array(&to, &other).is_err());
    assert_eq!(read_dir_key(&other_target).unwrap(), Some(other));
}
