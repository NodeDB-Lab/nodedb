use super::*;
use nodedb_array::sync::op::{ArrayOp, ArrayOpHeader, ArrayOpKind};
use nodedb_array::sync::op_codec;
use nodedb_array::sync::replica_id::ReplicaId;
use nodedb_array::sync::snapshot::{CoordRange, TileSnapshot};
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;

fn hlc(ms: u64) -> Hlc {
    Hlc::new(ms, 0, ReplicaId::new(1)).unwrap()
}

fn snapshot(array: &str, ms: u64) -> TileSnapshot {
    TileSnapshot {
        array: array.to_owned(),
        coord_range: CoordRange {
            lo: vec![CoordValue::Int64(0)],
            hi: vec![CoordValue::Int64(1)],
        },
        tile_blob: Vec::new(),
        snapshot_hlc: hlc(ms),
        schema_hlc: hlc(1),
    }
}

fn op(array: &str, ms: u64, schema_ms: u64, coord: i64) -> ArrayOp {
    ArrayOp {
        header: ArrayOpHeader {
            array: array.into(),
            hlc: hlc(ms),
            schema_hlc: hlc(schema_ms),
            valid_from_ms: 0,
            valid_until_ms: -1,
            system_from_ms: ms as i64,
        },
        kind: ArrayOpKind::Put,
        coord: vec![CoordValue::Int64(coord)],
        attrs: Some(vec![CellValue::Null]),
    }
}

/// The four in-memory stores one GC round operates on.
struct Fixture {
    op_log: OriginOpLog,
    snapshots: Arc<OriginSnapshotStore>,
    acks: Arc<ArrayAckRegistry>,
    frontiers: RwLock<HashMap<crate::control::array_sync::ArrayScopeKey, Hlc>>,
}

fn setup() -> Fixture {
    Fixture {
        op_log: OriginOpLog::open_in_memory().unwrap(),
        snapshots: OriginSnapshotStore::open_in_memory().unwrap(),
        acks: ArrayAckRegistry::open_in_memory().unwrap(),
        frontiers: RwLock::new(HashMap::new()),
    }
}

#[test]
fn no_snapshot_and_no_ops_does_not_advance_shared_frontier() {
    let Fixture {
        op_log,
        snapshots,
        acks,
        frontiers,
    } = setup();
    acks.record_in_database(DatabaseId::DEFAULT, 0, "arr", ReplicaId::new(1), hlc(50));
    frontiers
        .write()
        .unwrap()
        .insert((DatabaseId::DEFAULT, 0, "arr".into()), hlc(10));

    run_gc(&op_log, &snapshots, &acks, &frontiers);

    assert_eq!(
        frontiers
            .read()
            .unwrap()
            .get(&(DatabaseId::DEFAULT, 0, "arr".into())),
        Some(&hlc(10))
    );
}

#[test]
fn no_prior_snapshot_recovers_all_ops_before_pruning() {
    let Fixture {
        op_log,
        snapshots,
        acks,
        frontiers,
    } = setup();
    let database_id = DatabaseId::new(42);
    op_log
        .append_in_database(database_id, 7, &op("arr", 10, 2, 3))
        .unwrap();
    op_log
        .append_in_database(database_id, 7, &op("arr", 20, 5, 9))
        .unwrap();
    acks.record_in_database(database_id, 7, "arr", ReplicaId::new(1), hlc(30));

    run_gc(&op_log, &snapshots, &acks, &frontiers);

    let snapshot = snapshots
        .latest_for_array_in_database(database_id, 7, "arr")
        .unwrap();
    assert_eq!(snapshot.snapshot_hlc, hlc(30));
    assert_eq!(snapshot.schema_hlc, hlc(5));
    assert_eq!(snapshot.coord_range.lo, vec![CoordValue::Int64(3)]);
    assert_eq!(snapshot.coord_range.hi, vec![CoordValue::Int64(10)]);
    assert_eq!(
        op_codec::decode_op_batch(&snapshot.tile_blob)
            .unwrap()
            .len(),
        2
    );
    assert_eq!(op_log.len_in_database(database_id, 7).unwrap(), 0);
    assert_eq!(
        frontiers
            .read()
            .unwrap()
            .get(&(database_id, 7, "arr".into())),
        Some(&hlc(30))
    );
}

#[test]
fn incremental_prior_snapshot_recovers_deduplicated_ops_before_pruning() {
    let Fixture {
        op_log,
        snapshots,
        acks,
        frontiers,
    } = setup();
    let database_id = DatabaseId::new(43);
    let prior_ops = vec![op("arr", 10, 2, 1), op("arr", 20, 3, 2)];
    snapshots
        .put_in_database(
            database_id,
            9,
            &TileSnapshot {
                array: "arr".into(),
                coord_range: CoordRange {
                    lo: vec![CoordValue::Int64(1)],
                    hi: vec![CoordValue::Int64(3)],
                },
                tile_blob: op_codec::encode_op_batch(&prior_ops).unwrap(),
                snapshot_hlc: hlc(25),
                schema_hlc: hlc(3),
            },
        )
        .unwrap();
    // The repeated HLC is intentionally present in the live log: GC must
    // deduplicate it with the recovered prior batch.
    op_log
        .append_in_database(database_id, 9, &op("arr", 20, 3, 2))
        .unwrap();
    op_log
        .append_in_database(database_id, 9, &op("arr", 30, 8, 8))
        .unwrap();
    acks.record_in_database(database_id, 9, "arr", ReplicaId::new(1), hlc(40));

    run_gc(&op_log, &snapshots, &acks, &frontiers);

    let snapshot = snapshots
        .latest_for_array_in_database(database_id, 9, "arr")
        .unwrap();
    let recovered = op_codec::decode_op_batch(&snapshot.tile_blob).unwrap();
    assert_eq!(snapshot.snapshot_hlc, hlc(40));
    assert_eq!(snapshot.schema_hlc, hlc(8));
    assert_eq!(snapshot.coord_range.lo, vec![CoordValue::Int64(1)]);
    assert_eq!(snapshot.coord_range.hi, vec![CoordValue::Int64(9)]);
    assert_eq!(
        recovered.iter().map(|op| op.header.hlc).collect::<Vec<_>>(),
        vec![hlc(10), hlc(20), hlc(30)]
    );
    assert_eq!(op_log.len_in_database(database_id, 9).unwrap(), 0);
}

#[test]
fn stale_snapshot_and_no_ops_does_not_relabel_frontier() {
    let Fixture {
        op_log,
        snapshots,
        acks,
        frontiers,
    } = setup();
    snapshots.put(&snapshot("arr", 20)).unwrap();
    acks.record_in_database(DatabaseId::DEFAULT, 0, "arr", ReplicaId::new(1), hlc(50));
    frontiers
        .write()
        .unwrap()
        .insert((DatabaseId::DEFAULT, 0, "arr".into()), hlc(10));

    run_gc(&op_log, &snapshots, &acks, &frontiers);

    assert_eq!(
        frontiers
            .read()
            .unwrap()
            .get(&(DatabaseId::DEFAULT, 0, "arr".into())),
        Some(&hlc(10))
    );
    assert!(snapshots.get("arr", hlc(20)).is_some());
}
