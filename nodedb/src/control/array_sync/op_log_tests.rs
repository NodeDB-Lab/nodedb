use super::*;
use nodedb_array::sync::op::{ArrayOpHeader, ArrayOpKind};
use nodedb_array::sync::replica_id::ReplicaId;
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;

fn hlc(ms: u64) -> Hlc {
    Hlc::new(ms, 0, ReplicaId::new(1)).unwrap()
}
fn make_op(array: &str, ms: u64) -> ArrayOp {
    ArrayOp {
        header: ArrayOpHeader {
            array: array.into(),
            hlc: hlc(ms),
            schema_hlc: hlc(1),
            valid_from_ms: 0,
            valid_until_ms: -1,
            system_from_ms: ms as i64,
        },
        kind: ArrayOpKind::Put,
        coord: vec![CoordValue::Int64(ms as i64)],
        attrs: Some(vec![CellValue::Null]),
    }
}
fn ops(log: &OriginOpLog, database_id: DatabaseId, tenant_id: u64, array: &str) -> Vec<ArrayOp> {
    log.scan_range_in_database(
        database_id,
        tenant_id,
        array,
        Hlc::ZERO,
        hlc(u64::MAX >> 16),
    )
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

#[test]
fn same_name_isolated_between_databases() {
    let log = OriginOpLog::open_in_memory().unwrap();
    let database_id = DatabaseId::new(7);
    log.append_in_database(database_id, 1, &make_op("arr", 10))
        .unwrap();
    log.append_in_database(database_id, 2, &make_op("arr", 20))
        .unwrap();
    assert_eq!(ops(&log, database_id, 1, "arr").len(), 1);
    assert_eq!(ops(&log, database_id, 2, "arr").len(), 1);
    assert_eq!(ops(&log, database_id, 2, "arr")[0].header.hlc, hlc(20));
}

#[test]
fn array_scoped_gc_never_prunes_a_sibling_array() {
    let log = OriginOpLog::open_in_memory().unwrap();
    let database_id = DatabaseId::new(8);
    log.append_in_database(database_id, 4, &make_op("snapshotted", 10))
        .unwrap();
    log.append_in_database(database_id, 4, &make_op("unsnapshotted", 10))
        .unwrap();

    assert_eq!(
        log.drop_array_below_in_database(database_id, 4, "snapshotted", hlc(20))
            .unwrap(),
        1
    );
    assert!(ops(&log, database_id, 4, "snapshotted").is_empty());
    assert_eq!(ops(&log, database_id, 4, "unsnapshotted").len(), 1);
}

#[test]
fn re_appending_one_key_keeps_the_stored_op() {
    let log = OriginOpLog::open_in_memory().unwrap();
    let first = make_op("arr", 10);
    log.append_in_database(DatabaseId::DEFAULT, 0, &first)
        .unwrap();
    let mut second = make_op("arr", 10);
    second.header.system_from_ms = 99;
    log.append_in_database(DatabaseId::DEFAULT, 0, &second)
        .unwrap();

    let stored = ops(&log, DatabaseId::DEFAULT, 0, "arr");
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].header.array, "arr");
    assert_eq!(stored[0].header.system_from_ms, first.header.system_from_ms);
}

#[test]
fn persistence_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let database_id = DatabaseId::new(9);
    {
        let log = OriginOpLog::open(dir.path()).unwrap();
        log.append_in_database(database_id, 3, &make_op("persist", 10))
            .unwrap();
    }
    let log = OriginOpLog::open(dir.path()).unwrap();
    assert_eq!(ops(&log, database_id, 3, "persist").len(), 1);
}
