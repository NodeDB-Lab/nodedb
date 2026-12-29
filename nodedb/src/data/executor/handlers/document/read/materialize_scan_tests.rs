use nodedb_query::msgpack_scan;
use nodedb_types::Surrogate;

use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::engine::document::store::CollectionConfig;
use crate::engine::sparse::btree_versioned::VersionedPut;

/// The tenant `make_default_task` runs under.
const TID: u64 = 1;
const COLL: &str = "accounts";

fn register(core: &mut CoreLoop, collection: &str, bitemporal: bool) {
    let mut config = CollectionConfig::new(collection);
    config.bitemporal = bitemporal;
    core.doc_configs.insert(
        (
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            collection.to_string(),
        ),
        config,
    );
}

/// Append the version of row `surrogate` that holds `state` from
/// `sys_from` on.
fn put_version(core: &CoreLoop, surrogate: u32, sys_from: i64, state: &str) {
    let doc_id = StorageKey::for_surrogate(Surrogate::new(surrogate));
    let body =
        nodedb_types::json_to_msgpack(&serde_json::json!({ "state": state })).expect("encode body");
    core.sparse
        .versioned_put(VersionedPut {
            database_id: DatabaseId::DEFAULT.as_u64(),
            tenant: TID,
            coll: COLL,
            doc_id: &doc_id,
            sys_from,
            valid_from_ms: i64::MIN,
            valid_until_ms: i64::MAX,
            body: &body,
        })
        .expect("versioned put");
}

fn scan(core: &CoreLoop, collection: &str, system_as_of: Option<i64>) -> Response {
    scan_rows(core, collection, system_as_of, None)
}

fn scan_rows(
    core: &CoreLoop,
    collection: &str,
    system_as_of: Option<i64>,
    only_row: Option<Surrogate>,
) -> Response {
    core.execute_document_materialize_scan(
        &make_default_task(),
        DocumentMaterializeScan {
            tid: TID,
            collection,
            cursor: &[],
            count: 16,
            system_as_of,
            merge_overlay: system_as_of.is_none(),
            raw_bodies: true,
            only_row,
        },
    )
}

/// The `state` field and the stamp of every row one scan page returned,
/// in order.
fn stamped_states(response: &Response) -> Vec<(String, Option<DocVersionStamp>)> {
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    let payload: &[u8] = response.payload.as_ref();
    let (outer, mut off) = msgpack_scan::array_header(payload, 0).expect("page");
    assert_eq!(outer, 2);
    msgpack_scan::read_bin_advance(payload, &mut off).expect("next cursor");
    let (count, mut off) = msgpack_scan::array_header(payload, off).expect("entries");
    let mut states = Vec::new();
    for _ in 0..count {
        let (len, mut entry) = msgpack_scan::array_header(payload, off).expect("entry");
        assert_eq!(len, 5);
        msgpack_scan::read_str_advance(payload, &mut entry).expect("doc id");
        msgpack_scan::read_u32_advance(payload, &mut entry).expect("surrogate");
        let body = msgpack_scan::read_bin_advance(payload, &mut entry).expect("body");
        let doc = nodedb_types::json_from_msgpack(body).expect("decode body");
        let stamp = DocVersionStamp::read(payload, &mut entry).expect("stamp");
        msgpack_scan::read_bin_advance(payload, &mut entry).expect("vector nodes");
        states.push((
            doc["state"].as_str().expect("state field").to_string(),
            stamp,
        ));
        off = entry;
    }
    states
}

/// The `state` field of every row one scan page returned, in order.
fn states(response: &Response) -> Vec<String> {
    stamped_states(response)
        .into_iter()
        .map(|(state, _)| state)
        .collect()
}

/// Each row carries the stamps of the version the cut reads, and a
/// one-row read answers that row alone.
#[test]
fn each_row_carries_the_stamps_of_the_version_read() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    register(&mut core, COLL, false);
    put_version(&core, 7, 1_000, "old");
    put_version(&core, 7, 3_000, "new");
    put_version(&core, 8, 2_000, "other");
    let stamp = |sys_from| {
        Some(DocVersionStamp {
            sys_from,
            valid_from_ms: i64::MIN,
            valid_until_ms: i64::MAX,
        })
    };

    assert_eq!(
        stamped_states(&scan(&core, COLL, Some(2_500))),
        [
            ("old".to_string(), stamp(1_000)),
            ("other".to_string(), stamp(2_000))
        ]
    );
    assert_eq!(
        stamped_states(&scan_rows(&core, COLL, None, Some(Surrogate::new(7)))),
        [("new".to_string(), stamp(3_000))]
    );
    assert!(
        stamped_states(&scan_rows(&core, COLL, Some(500), Some(Surrogate::new(7)))).is_empty(),
        "a row the cut does not see is absent"
    );
}

#[test]
fn a_row_updated_after_the_cut_scans_back_to_its_old_version() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    register(&mut core, COLL, true);
    put_version(&core, 7, 1_000, "old");
    put_version(&core, 7, 3_000, "new");

    assert_eq!(states(&scan(&core, COLL, Some(2_000))), ["old"]);
    assert_eq!(states(&scan(&core, COLL, None)), ["new"]);
    assert!(
        states(&scan(&core, COLL, Some(500))).is_empty(),
        "a row created after the cut is absent"
    );
}

/// Two versions written in one millisecond split at an ordinal cut
/// between them, as edge versions split at that ordinal.
#[test]
fn versions_inside_one_millisecond_split_at_an_ordinal_cut() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    register(&mut core, COLL, true);
    let first = 1_700_000_000_123 * nodedb_types::NANOS_PER_MS + 1;
    put_version(&core, 7, first, "old");
    put_version(&core, 7, first + 2, "new");

    assert_eq!(states(&scan(&core, COLL, Some(first + 1))), ["old"]);
    assert_eq!(states(&scan(&core, COLL, Some(first + 2))), ["new"]);
}

/// Every collection keeps versions, so a system-time cut on a collection
/// without `bitemporal=true` reads each row's version visible at the cut:
/// across an overwrite, a delete, and a re-insert.
#[test]
fn a_system_time_cut_on_a_non_bitemporal_collection_reads_at_the_cut() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    register(&mut core, COLL, false);
    put_version(&core, 7, 1_000, "old");
    put_version(&core, 7, 3_000, "new");
    core.sparse
        .versioned_tombstone(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            COLL,
            &StorageKey::for_surrogate(Surrogate::new(7)),
            5_000,
        )
        .expect("versioned tombstone");
    put_version(&core, 7, 7_000, "back");

    assert!(
        states(&scan(&core, COLL, Some(500))).is_empty(),
        "a row created after the cut is absent"
    );
    assert_eq!(states(&scan(&core, COLL, Some(1_000))), ["old"]);
    assert_eq!(states(&scan(&core, COLL, Some(2_999))), ["old"]);
    assert_eq!(states(&scan(&core, COLL, Some(3_000))), ["new"]);
    assert!(
        states(&scan(&core, COLL, Some(6_000))).is_empty(),
        "a row deleted at or before the cut is absent"
    );
    assert_eq!(states(&scan(&core, COLL, Some(7_000))), ["back"]);
    assert_eq!(states(&scan(&core, COLL, None)), ["back"]);
}

/// A relational (`raw_bodies = false`) materialize scan of a strict collection
/// emits native tagged rows so `DURATION` and `UUID` columns keep their typed
/// `Value` variants across `MERGE` and `UPDATE ... FROM` source pages.
#[test]
fn relational_scan_of_strict_collection_keeps_duration_typed() {
    use nodedb_physical::physical_plan::StorageMode;
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
    use nodedb_types::{NdbDuration, Value};

    let dir = tempfile::tempdir().expect("temp dir");
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    let schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("dur", ColumnType::Duration),
    ])
    .expect("strict schema");
    let mut config = CollectionConfig::new("strict_dur");
    config.storage_mode = StorageMode::Strict {
        schema: schema.clone(),
    };
    core.doc_configs.insert(
        (
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            "strict_dur".to_string(),
        ),
        config,
    );

    let dur = NdbDuration::from_micros(45 * 60 * 1_000_000);
    let doc = Value::Object(HashMap::from([
        ("id".to_string(), Value::String("r1".into())),
        ("dur".to_string(), Value::Duration(dur)),
    ]));
    let raw =
        crate::data::executor::strict_format::value_to_binary_tuple(&doc, &schema, "strict_dur")
            .expect("encode strict row");
    core.sparse
        .versioned_put(VersionedPut {
            database_id: DatabaseId::DEFAULT.as_u64(),
            tenant: TID,
            coll: "strict_dur",
            doc_id: &StorageKey::for_surrogate(Surrogate::new(1)),
            sys_from: 1_000,
            valid_from_ms: i64::MIN,
            valid_until_ms: i64::MAX,
            body: &raw,
        })
        .expect("put strict row");

    let response = core.execute_document_materialize_scan(
        &make_default_task(),
        DocumentMaterializeScan {
            tid: TID,
            collection: "strict_dur",
            cursor: &[],
            count: 16,
            system_as_of: None,
            merge_overlay: true,
            raw_bodies: false,
            only_row: None,
        },
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    let payload: &[u8] = response.payload.as_ref();
    let (_, mut off) = msgpack_scan::array_header(payload, 0).expect("page");
    msgpack_scan::read_bin_advance(payload, &mut off).expect("next cursor");
    let (count, mut off) = msgpack_scan::array_header(payload, off).expect("entries");
    assert_eq!(count, 1);
    let (_, mut entry) = msgpack_scan::array_header(payload, off).expect("entry");
    msgpack_scan::read_str_advance(payload, &mut entry).expect("doc id");
    msgpack_scan::read_u32_advance(payload, &mut entry).expect("surrogate");
    let body = msgpack_scan::read_bin_advance(payload, &mut entry).expect("body");
    let decoded = crate::data::executor::doc_format::decode_document_value(body)
        .expect("decode relational strict body");
    assert_eq!(decoded.get("dur"), Some(&Value::Duration(dur)));
}
