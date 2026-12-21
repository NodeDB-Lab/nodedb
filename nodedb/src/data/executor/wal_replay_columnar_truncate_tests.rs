use super::*;
use nodedb_wal::record::WalRecordArgs;

fn truncate_record(record_type: RecordType, lsn: u64, vshard: u32, coll: &str) -> WalRecord {
    erasing_truncate_record(record_type, lsn, vshard, coll, false)
}

/// A truncate record that names `erase_history`. Only a columnar
/// truncate reads the flag.
fn erasing_truncate_record(
    record_type: RecordType,
    lsn: u64,
    vshard: u32,
    coll: &str,
    erase_history: bool,
) -> WalRecord {
    let payload = zerompk::to_msgpack_vec(&ColumnarTruncateWalRecord {
        collection: coll.to_string(),
        system_from: None,
        erase_history,
        provenance: None,
    })
    .expect("encode");
    WalRecord::new(WalRecordArgs {
        record_type: record_type as u32,
        lsn,
        tenant_id: 1,
        vshard_id: vshard,
        database_id: 0,
        payload,
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record")
}

#[test]
fn a_row_at_the_truncates_own_lsn_is_not_covered() {
    let records = vec![erasing_truncate_record(
        RecordType::ColumnarTruncate,
        9,
        0,
        "c",
        true,
    )];
    let floors = TruncateFloors::collect(&records, 1, 0);
    let c = (DatabaseId::DEFAULT, TenantId::new(1), "c".to_string());
    assert!(floors.covers(&c, 8));
    assert!(
        !floors.covers(&c, 9),
        "a sibling sub-record of the truncate's redo group applies in group order"
    );
}

/// A columnar truncate ends every earlier row, and a timeseries truncate
/// every earlier partition. Both keep them as history, so neither
/// imposes a floor: the rows replay, and the truncate's replay ends
/// them. Only a columnar truncate that erases history floors.
#[test]
fn only_an_erasing_truncate_imposes_a_floor() {
    let records = vec![
        truncate_record(RecordType::ColumnarTruncate, 9, 0, "c"),
        erasing_truncate_record(RecordType::ColumnarTruncate, 9, 0, "erased", true),
        truncate_record(RecordType::TimeseriesTruncate, 9, 0, "ts"),
    ];
    let floors = TruncateFloors::collect(&records, 1, 0);
    let key = |name: &str| (DatabaseId::DEFAULT, TenantId::new(1), name.to_string());
    assert!(!floors.covers(&key("c"), 8));
    assert!(floors.covers(&key("erased"), 8));
    assert!(!floors.covers(&key("ts"), 8));
}

#[test]
fn floors_keep_the_highest_truncate_lsn_per_collection_on_this_core() {
    let records = vec![
        erasing_truncate_record(RecordType::ColumnarTruncate, 5, 0, "c", true),
        erasing_truncate_record(RecordType::ColumnarTruncate, 9, 0, "c", true),
        erasing_truncate_record(RecordType::ColumnarTruncate, 7, 0, "e", true),
        // Routes to another core.
        erasing_truncate_record(RecordType::ColumnarTruncate, 50, 1, "e", true),
    ];
    let floors = TruncateFloors::collect(&records, 2, 0);
    let c = (DatabaseId::DEFAULT, TenantId::new(1), "c".to_string());
    let e = (DatabaseId::DEFAULT, TenantId::new(1), "e".to_string());
    assert!(floors.covers(&c, 8));
    assert!(!floors.covers(&c, 10));
    assert!(floors.covers(&e, 6));
    assert!(
        !floors.covers(&e, 8),
        "the other core's truncate is not ours"
    );
    assert!(floors.covers_collection(DatabaseId::DEFAULT, TenantId::new(1), "c", 1));
    assert!(!floors.covers_collection(DatabaseId::DEFAULT, TenantId::new(1), "other", 1));
}

/// A `TimeseriesBatch` record carrying one columnar insert of
/// `{id, v}` stamped `system_from`, at `lsn`.
fn insert_record(lsn: u64, id: i64, v: i64, system_from: i64) -> WalRecord {
    use nodedb_types::Value;
    let row = Value::Object(HashMap::from([
        ("id".to_string(), Value::Integer(id)),
        ("v".to_string(), Value::Integer(v)),
    ]));
    let rec = nodedb_types::columnar::ColumnarWalRecord {
        kind: "columnar".to_string(),
        collection: "c".to_string(),
        payload: nodedb_types::value_to_msgpack(&Value::Array(vec![row])).expect("encode row"),
        provenance: None,
        surrogates: Vec::new(),
        conflict_policy: crate::wal::ColumnarConflictPolicy::replace()
            .encode()
            .expect("encode policy"),
        system_from: Some(system_from),
        restored_versions: Vec::new(),
    };
    WalRecord::new(WalRecordArgs {
        record_type: RecordType::TimeseriesBatch as u32,
        lsn,
        tenant_id: 1,
        vshard_id: 0,
        database_id: 0,
        payload: zerompk::to_msgpack_vec(&rec).expect("encode record"),
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record")
}

/// Restart replay with no checkpoint reproduces the live truncate: the
/// rows written before it replay and end at its ordinal, so a read
/// before the truncate still sees them, and a read after sees only the
/// rows written after it.
#[test]
fn replay_keeps_the_history_a_truncate_ended() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) =
        crate::data::executor::core_loop::tests::make_core_with_dir(dir.path());
    let truncate = {
        let payload = zerompk::to_msgpack_vec(&ColumnarTruncateWalRecord {
            collection: "c".to_string(),
            system_from: Some(200),
            erase_history: false,
            provenance: None,
        })
        .expect("encode");
        WalRecord::new(WalRecordArgs {
            record_type: RecordType::ColumnarTruncate as u32,
            lsn: 30,
            tenant_id: 1,
            vshard_id: 0,
            database_id: 0,
            payload,
            encryption_key: None,
            preamble_bytes: None,
        })
        .expect("wal record")
    };
    let records = vec![
        insert_record(10, 1, 10, 100),
        insert_record(20, 2, 20, 110),
        truncate,
        insert_record(40, 3, 30, 300),
    ];
    core.replay_timeseries_wal(&records, 1, &nodedb_wal::TombstoneSet::new());

    let engine = core
        .columnar_engines
        .get(&(DatabaseId::DEFAULT, TenantId::new(1), "c".to_string()))
        .expect("engine");
    let id_idx = engine
        .schema()
        .columns
        .iter()
        .position(|c| c.name == "id")
        .expect("id column");
    let ids = |cut| {
        let mut ids: Vec<i64> = engine
            .scan_memtable_versions(cut)
            .map(|row| match row.expect("read").2.get(id_idx) {
                Some(nodedb_types::Value::Integer(id)) => *id,
                other => panic!("no id cell: {other:?}"),
            })
            .collect();
        ids.sort_unstable();
        ids
    };
    use nodedb_columnar::VersionCut;
    assert_eq!(ids(VersionCut::At(150)), vec![1, 2], "before the truncate");
    assert_eq!(ids(VersionCut::At(105)), vec![1]);
    assert!(ids(VersionCut::At(250)).is_empty(), "after the truncate");
    assert_eq!(ids(VersionCut::Current), vec![3]);
    assert_eq!(ids(VersionCut::All), vec![1, 2, 3], "the ended rows stay");
}
