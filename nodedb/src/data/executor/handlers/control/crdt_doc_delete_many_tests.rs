use nodedb_physical::physical_plan::{
    ReturningColumns, ReturningItem, ReturningSpec, ValidTimeChange,
};
use nodedb_types::Surrogate;

use super::*;
use crate::bridge::envelope::Status;
use crate::bridge::scan_filter::{FilterOp, ScanFilter};
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::control::crdt_doc::{CrdtDocDelete, CrdtDocUpsert};
use crate::data::executor::response_codec::RowsPayload;
use crate::engine::document::store::{CollectionConfig, IndexPath};
use crate::event::bus::{EventConsumerRx, create_event_bus_with_capacity};
use crate::event::{WriteEvent, WriteOp};
use crate::types::{DatabaseId, TenantId};

const DB: u64 = 0;
const TID: u64 = 1;
const COLL: &str = "notes";

fn upsert(core: &mut CoreLoop, task: &ExecutionTask, id: &str, s: u32, fields_json: &str) {
    let json: serde_json::Value = sonic_rs::from_str(fields_json).expect("fields JSON");
    let Value::Object(fields) = nodedb_types::conversion::json_to_value(json) else {
        panic!("fields JSON is an object");
    };
    let encoded =
        nodedb_physical::physical_plan::encode_fields_body(&fields).expect("encode fields");
    let resp = core.execute_crdt_doc_upsert(
        task,
        CrdtDocUpsert {
            collection: COLL,
            document_id: id,
            fields: &encoded,
            surrogate: Surrogate::new(s),
            partial: false,
            valid_time: ValidTimeChange::default(),
            returning: None,
            rls_filters: &[],
            judge_guards: true,
        },
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
}

fn target(id: &str, s: Option<u32>) -> CrdtDeleteTarget {
    CrdtDeleteTarget {
        document_id: id.to_string(),
        surrogate: s.map(Surrogate::new),
    }
}

fn crdt_has(core: &mut CoreLoop, id: &str) -> bool {
    core.get_crdt_engine(DatabaseId::DEFAULT, TenantId::new(TID))
        .expect("engine")
        .read_row(COLL, id)
        .is_some()
}

fn sparse_has(core: &CoreLoop, s: u32) -> bool {
    core.sparse
        .get(DB, TID, COLL, &StorageKey::for_surrogate(Surrogate::new(s)))
        .expect("sparse get")
        .is_some()
}

fn affected(resp: &Response) -> u64 {
    let v = nodedb_types::json_from_msgpack(resp.payload.as_bytes()).expect("payload");
    v["affected"].as_u64().expect("affected count")
}

#[test]
fn mixed_bound_unbound_and_absent_deletes_matching_rows_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    upsert(&mut core, &task, "n1", 7, r#"{"a":1}"#);
    upsert(&mut core, &task, "n2", 8, r#"{"a":2}"#);
    upsert(&mut core, &task, "n3", 9, r#"{"a":3}"#);
    // Remove `n2` first so its surrogate stays bound while its row is gone.
    assert_eq!(
        core.execute_crdt_doc_delete(
            &task,
            CrdtDocDelete {
                collection: COLL,
                document_id: "n2",
                surrogate: Some(Surrogate::new(8)),
                returning: None,
                rls_filters: &[],
            },
        )
        .status,
        Status::Ok
    );

    let targets = [
        target("n1", Some(7)),
        target("n2", Some(8)),
        target("absent", Some(10)),
        target("ghost", None),
    ];
    let resp = core.execute_crdt_doc_delete_many(
        &task,
        CrdtDocDeleteMany {
            collection: COLL,
            targets: &targets,
            returning: None,
            rls_filters: &[],
        },
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(affected(&resp), 1);
    assert!(!crdt_has(&mut core, "n1") && !sparse_has(&core, 7));
    assert!(crdt_has(&mut core, "n3") && sparse_has(&core, 9));
}

#[test]
fn returning_rls_filters_index_cascade_and_cdc_events() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let mut config = CollectionConfig::new(COLL);
    config.index_paths.push(IndexPath::new("tag"));
    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(TID), COLL.to_string()),
        config,
    );
    core.maintain_registered_paths_for_test();
    let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 32);
    core.set_event_producer(producers.pop().expect("producer"));
    let mut events: EventConsumerRx = consumers.pop().expect("consumer");

    let task = make_default_task();
    upsert(
        &mut core,
        &task,
        "n1",
        7,
        r#"{"tag":"keep","owner":"alice"}"#,
    );
    upsert(&mut core, &task, "n2", 8, r#"{"tag":"drop","owner":"bob"}"#);
    upsert(&mut core, &task, "n3", 9, r#"{"tag":"keep","owner":"bob"}"#);
    while events.try_recv().is_some() {}

    let spec = ReturningSpec {
        columns: ReturningColumns::Named(vec![
            ReturningItem::Column {
                name: "id".into(),
                alias: None,
            },
            ReturningItem::Column {
                name: "tag".into(),
                alias: None,
            },
        ]),
        precommit: None,
    };
    let rls_filters = zerompk::to_msgpack_vec(&vec![ScanFilter {
        field: "owner".into(),
        op: FilterOp::Eq,
        value: Value::String("bob".into()),
        clauses: Vec::new(),
        expr: None,
    }])
    .expect("encode filter");

    let targets = [
        target("n1", Some(7)),
        target("n2", Some(8)),
        target("ghost", None),
    ];
    let resp = core.execute_crdt_doc_delete_many(
        &task,
        CrdtDocDeleteMany {
            collection: COLL,
            targets: &targets,
            returning: Some(&spec),
            rls_filters: &rls_filters,
        },
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

    let payload: RowsPayload = zerompk::from_msgpack(resp.payload.as_bytes()).expect("RowsPayload");
    assert_eq!(payload.columns, vec!["id", "tag"]);
    assert_eq!(payload.rows.len(), 1, "RLS read policy hides n1");
    assert_eq!(payload.rows[0][0].0, Value::String("n2".into()));
    assert_eq!(payload.rows[0][1].0, Value::String("drop".into()));

    assert!(!crdt_has(&mut core, "n1") && !sparse_has(&core, 7));
    assert!(!crdt_has(&mut core, "n2") && !sparse_has(&core, 8));
    assert!(crdt_has(&mut core, "n3") && sparse_has(&core, 9));

    assert!(
        core.sparse
            .versioned_index_lookup_as_of(DB, TID, COLL, "tag", "s:drop\x01", None)
            .expect("lookup deleted tag")
            .is_empty(),
        "secondary index entry for deleted row must be removed"
    );
    assert_eq!(
        core.sparse
            .versioned_index_lookup_as_of(DB, TID, COLL, "tag", "s:keep\x01", None)
            .expect("lookup surviving tag"),
        vec![StorageKey::for_surrogate(Surrogate::new(9))]
    );

    let emitted: Vec<WriteEvent> = std::iter::from_fn(|| events.try_recv()).collect();
    assert_eq!(emitted.len(), 2);
    assert!(emitted.iter().all(|e| e.op == WriteOp::Delete));
    let row_ids: Vec<&str> = emitted.iter().map(|e| e.row_id.as_str()).collect();
    assert_eq!(row_ids, vec!["n1", "n2"]);
    assert!(emitted.iter().all(|e| e.old_value.is_some()));
}

#[test]
fn error_after_first_row_fail_stops_while_zero_landed_does_not() {
    let break_row = |core: &mut CoreLoop, s: u32| {
        let mut config = CollectionConfig::new(COLL);
        config.index_paths.push(IndexPath::new("a"));
        core.doc_configs.insert(
            (DatabaseId::DEFAULT, TenantId::new(TID), COLL.to_string()),
            config,
        );
        core.maintain_registered_paths_for_test();
        let key = StorageKey::for_surrogate(Surrogate::new(s));
        core.sparse
            .put(DB, TID, COLL, &key, &[0xc1], core.bitemporal_ordinal())
            .expect("corrupt row");
        core.doc_cache.invalidate(DB, TID, COLL, &key);
    };

    // Failure on the first target: 0 landed -> no fail-stop, second target intact.
    let dir1 = tempfile::tempdir().expect("tempdir");
    let (mut core1, _r1, _w1) = make_core_with_dir(dir1.path());
    let task1 = make_default_task();
    upsert(&mut core1, &task1, "n1", 7, r#"{"a":1}"#);
    upsert(&mut core1, &task1, "n2", 8, r#"{"a":2}"#);
    break_row(&mut core1, 7);
    let t1 = [target("n1", Some(7)), target("n2", Some(8))];
    let err0 = core1.execute_crdt_doc_delete_many(
        &task1,
        CrdtDocDeleteMany {
            collection: COLL,
            targets: &t1,
            returning: None,
            rls_filters: &[],
        },
    );
    assert_eq!(err0.status, Status::Error);
    assert!(!core1.is_fail_stopped());
    assert!(crdt_has(&mut core1, "n2") && sparse_has(&core1, 8));

    // Failure on the second target: 1 landed -> core fail-stops.
    let dir2 = tempfile::tempdir().expect("tempdir");
    let (mut core2, _r2, _w2) = make_core_with_dir(dir2.path());
    let task2 = make_default_task();
    upsert(&mut core2, &task2, "n1", 7, r#"{"a":1}"#);
    upsert(&mut core2, &task2, "n2", 8, r#"{"a":2}"#);
    break_row(&mut core2, 8);
    let err1 = core2.execute_crdt_doc_delete_many(
        &task2,
        CrdtDocDeleteMany {
            collection: COLL,
            targets: &t1,
            returning: None,
            rls_filters: &[],
        },
    );
    assert_eq!(err1.status, Status::Error);
    assert!(core2.is_fail_stopped());
    assert!(!crdt_has(&mut core2, "n1") && !sparse_has(&core2, 7));
}

/// A stored body `RETURNING` cannot show fails the answer after the batch is
/// deleted. The next checkpoint still owes the deleted documents.
#[test]
fn a_returning_decode_error_leaves_the_crdt_engine_dirty() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    upsert(&mut core, &task, "n1", 7, r#"{"a":1}"#);
    // The number 1: valid MessagePack, but no document object.
    let ordinal = core.bitemporal_ordinal();
    core.sparse
        .put(
            DB,
            TID,
            COLL,
            &StorageKey::for_surrogate(Surrogate::new(7)),
            &[1],
            ordinal,
        )
        .expect("overwrite the stored body");
    core.checkpoint_coordinator = crate::storage::checkpoint::CheckpointCoordinator::new(
        crate::storage::checkpoint::CheckpointConfig::default(),
    );

    let resp = core.execute_crdt_doc_delete_many(
        &task,
        CrdtDocDeleteMany {
            collection: COLL,
            targets: &[target("n1", Some(7))],
            returning: Some(&ReturningSpec {
                columns: ReturningColumns::Star,
                precommit: None,
            }),
            rls_filters: &[],
        },
    );

    assert_eq!(resp.status, Status::Error);
    assert!(!crdt_has(&mut core, "n1"));
    let owed = core.checkpoint_coordinator.tick();
    assert!(owed.iter().any(|(engine, _)| engine == "crdt"), "{owed:?}");
}
