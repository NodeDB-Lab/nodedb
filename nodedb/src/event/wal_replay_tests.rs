use super::*;
use crate::event::types::WriteOp;
use nodedb_types::sync::wire::SyncProvenance;

/// A document put payload in the shape the write path journals.
fn doc_put(collection: &str, document_id: &str, value: &[u8]) -> Vec<u8> {
    zerompk::to_msgpack_vec(&(collection, document_id, value, None::<SyncProvenance>, 9u32))
        .unwrap()
}

/// Assert a record maps to exactly one event and return it.
fn one_event(record: &WalRecord, seq: &mut u64) -> WriteEvent {
    let mut events = record_to_events(record, seq);
    assert_eq!(events.len(), 1, "expected exactly one event");
    events.pop().unwrap()
}

#[test]
fn parse_document_put() {
    let provenance: Option<SyncProvenance> = None;
    let payload =
        zerompk::to_msgpack_vec(&("orders", "order-1", b"value", provenance, 9u32)).unwrap();
    let record = make_record(RecordType::Put, &payload, 1, 0, 100);
    let mut seq = 0u64;
    let event = one_event(&record, &mut seq);
    assert_eq!(event.collection.as_ref(), "orders");
    assert_eq!(event.row_id.as_str(), "order-1");
    assert_eq!(event.op, WriteOp::Insert);
    assert_eq!(event.lsn, Lsn::new(100));
    assert_eq!(seq, 1);
}

#[test]
fn parse_document_delete() {
    let provenance: Option<SyncProvenance> = None;
    let payload = zerompk::to_msgpack_vec(&("orders", "order-1", provenance, 9u32)).unwrap();
    let record = make_record(RecordType::Delete, &payload, 1, 0, 101);
    let mut seq = 0u64;
    let event = one_event(&record, &mut seq);
    assert_eq!(event.op, WriteOp::Delete);
    assert_eq!(event.row_id.as_str(), "order-1");
}

#[test]
fn parse_kv_put() {
    let payload = zerompk::to_msgpack_vec(&(
        "kv_put",
        "cache",
        b"key1",
        b"val1",
        0u64,
        None::<u64>,
        1u32,
        Vec::<nodedb_physical::physical_plan::DeclaredColumn>::new(),
    ))
    .unwrap();
    let record = make_record(RecordType::Put, &payload, 1, 0, 102);
    let mut seq = 0u64;
    let event = one_event(&record, &mut seq);
    assert_eq!(event.collection.as_ref(), "cache");
    assert_eq!(event.op, WriteOp::Insert);
    // The same `{key, value}` row image a live KV write event carries.
    assert_eq!(
        event.new_value.as_deref(),
        Some(
            nodedb_query::msgpack_scan::kv_row_msgpack("key1", b"val1")
                .expect("row")
                .as_slice()
        )
    );
}

#[test]
fn parse_kv_delete() {
    let payload = zerompk::to_msgpack_vec(&("kv_delete", "cache", vec![b"key1".to_vec()])).unwrap();
    let record = make_record(RecordType::Delete, &payload, 1, 0, 103);
    let mut seq = 0u64;
    let event = one_event(&record, &mut seq);
    assert_eq!(event.op, WriteOp::BulkDelete { count: 1 });
}

#[test]
fn vector_records_skipped() {
    let payload = zerompk::to_msgpack_vec(&("vecs", vec![1.0f32, 2.0, 3.0], 3u32)).unwrap();
    let record = make_record(RecordType::VectorPut, &payload, 1, 0, 104);
    let mut seq = 0u64;
    assert!(record_to_events(&record, &mut seq).is_empty());
    assert_eq!(seq, 0); // Not incremented.
}

#[test]
fn checkpoint_records_skipped() {
    let record = make_record(RecordType::Checkpoint, &[], 1, 0, 105);
    let mut seq = 0u64;
    assert!(record_to_events(&record, &mut seq).is_empty());
}

#[test]
fn document_put_replays_journaled_identity_verbatim() {
    // The current 5-tuple arity carries the row's `RowIdentity` text as
    // `document_id`. A declared-PK string and a decimal surrogate both
    // replay as `RowId::row(from_user_key(..))`, never reinterpreted.
    use crate::event::types::RowId;
    use nodedb_types::RowIdentity;
    for (journaled, lsn) in [("order-1", 210u64), ("9", 211u64)] {
        let provenance: Option<SyncProvenance> = None;
        let payload =
            zerompk::to_msgpack_vec(&("orders", journaled, b"value", provenance, 9u32)).unwrap();
        let record = make_record(RecordType::Put, &payload, 1, 0, lsn);
        let mut seq = 0u64;
        let event = one_event(&record, &mut seq);
        assert_eq!(
            event.row_id,
            RowId::row(RowIdentity::from_user_key(journaled)),
            "replayed row id is the journaled identity text"
        );
        assert_eq!(event.row_id.as_str(), journaled);
    }
}

/// A document put or delete without a surrogate is no record shape. It
/// yields no event and consumes no sequence.
#[test]
fn a_document_record_without_a_surrogate_yields_no_event() {
    let provenance: Option<SyncProvenance> = None;
    let put =
        zerompk::to_msgpack_vec(&("orders", "order-2", b"value2", provenance.clone())).unwrap();
    let delete = zerompk::to_msgpack_vec(&("orders", "order-2", provenance)).unwrap();
    let mut seq = 0u64;
    assert!(record_to_events(&make_record(RecordType::Put, &put, 1, 0, 200), &mut seq).is_empty());
    assert!(
        record_to_events(
            &make_record(RecordType::Delete, &delete, 1, 0, 201),
            &mut seq
        )
        .is_empty()
    );
    assert_eq!(seq, 0);
}

/// A resolved redo record names each row's net kind: a put of a
/// committed row replays as an update, and a row the transaction
/// inserted and deleted replays as nothing.
#[test]
fn a_resolved_redo_replays_net_kinds() {
    use crate::wal::{RedoRecord, RedoRowChange, RedoRowKind, RedoSubRecord};

    let put = |id: &str| RedoSubRecord {
        record_type: RecordType::Put as u32,
        payload: zerompk::to_msgpack_vec(&(
            "orders",
            id,
            b"doc-value",
            None::<SyncProvenance>,
            9u32,
        ))
        .unwrap(),
    };
    let change = |id: &str, kind| RedoRowChange {
        collection: "orders".into(),
        row: id.into(),
        kind,
    };
    let redo = RedoRecord {
        version: 1,
        ops: vec![put("o1"), put("o2")],
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: vec![
            change("o1", RedoRowKind::Update),
            change("o2", RedoRowKind::NoChange),
        ],
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let record = make_record(
        RecordType::TransactionRedo,
        &redo.to_bytes().unwrap(),
        7,
        0,
        310,
    );
    let mut seq = 0u64;
    let events = record_to_events(&record, &mut seq);
    assert_eq!(
        events.len(),
        1,
        "the inserted-then-deleted row replays nothing"
    );
    assert_eq!(events[0].row_id.as_str(), "o1");
    assert_eq!(events[0].op, WriteOp::Update);
}

/// A `TransactionRedo` (Calvin cross-shard commit) with two write sub-ops —
/// a document Put and a KV Put — decomposes into two WriteEvents, both
/// carrying the redo record's WAL LSN (the watermark-dedup key), with the
/// same collection/op/value mapping the raw Put arms produce.
/// A clone copy emits no event on catch-up, as its install emits none.
/// A plain stamped put of the same row still does.
#[test]
fn a_clone_copy_put_emits_no_event() {
    use crate::wal::{RedoRecord, RedoSubRecord};

    let put = |clone_copy: bool| {
        let prov: Option<SyncProvenance> = None;
        let payload = if clone_copy {
            zerompk::to_msgpack_vec(&(
                "orders",
                "o1",
                vec![1u8],
                prov,
                7u32,
                42i64,
                i64::MIN,
                i64::MAX,
                true,
            ))
        } else {
            zerompk::to_msgpack_vec(&(
                "orders",
                "o1",
                vec![1u8],
                prov,
                7u32,
                42i64,
                i64::MIN,
                i64::MAX,
            ))
        };
        RedoSubRecord {
            record_type: RecordType::Put as u32,
            payload: payload.unwrap(),
        }
    };
    let events_of = |sub: RedoSubRecord| {
        let redo = RedoRecord {
            version: 1,
            ops: vec![sub],
            calvin_stamp: None,
            cross_shard_applied: None,
            row_sources: Vec::new(),
            publishes: Vec::new(),
            row_changes: Vec::new(),
            user_roles: Vec::new(),
            sum_targets: Vec::new(),
            pins: Default::default(),
        };
        let record = make_record(
            RecordType::TransactionRedo,
            &redo.to_bytes().unwrap(),
            7,
            0,
            300,
        );
        record_to_events(&record, &mut 0u64)
    };
    assert!(events_of(put(true)).is_empty());
    assert_eq!(events_of(put(false)).len(), 1);
}

#[test]
fn transaction_redo_decomposes_into_per_op_events() {
    use crate::wal::{RedoRecord, RedoSubRecord};

    let doc_payload = doc_put("orders", "order-9", b"doc-value");
    let kv_payload = zerompk::to_msgpack_vec(&(
        "kv_put",
        "cache",
        b"k9",
        b"v9",
        0u64,
        None::<u64>,
        9u32,
        Vec::<nodedb_physical::physical_plan::DeclaredColumn>::new(),
    ))
    .unwrap();
    let redo = RedoRecord {
        version: 1,
        ops: vec![
            RedoSubRecord {
                record_type: RecordType::Put as u32,
                payload: doc_payload,
            },
            RedoSubRecord {
                record_type: RecordType::Put as u32,
                payload: kv_payload,
            },
        ],
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let record = make_record(
        RecordType::TransactionRedo,
        &redo.to_bytes().unwrap(),
        7,
        0,
        300,
    );

    let mut seq = 0u64;
    let events = record_to_events(&record, &mut seq);
    assert_eq!(events.len(), 2, "one event per write sub-op");

    // Both events carry the enclosing redo record's LSN — the requirement
    // that lets the Event-Plane watermark dedup them against forward events.
    assert!(events.iter().all(|e| e.lsn == Lsn::new(300)));
    // And the enclosing tenant identity.
    assert!(events.iter().all(|e| e.tenant_id == TenantId::new(7)));

    // Sub-op 0: document put.
    assert_eq!(events[0].collection.as_ref(), "orders");
    assert_eq!(events[0].row_id.as_str(), "order-9");
    assert_eq!(events[0].op, WriteOp::Insert);
    // Sub-op 1: KV put.
    assert_eq!(events[1].collection.as_ref(), "cache");
    assert_eq!(events[1].op, WriteOp::Insert);

    // Sequence advanced once per emitted event.
    assert_eq!(seq, 2);
}

/// An implicit statement transaction's client row replays as `User`, and
/// a body row it lists in its row sources replays as `Trigger`, in the
/// same collection.
#[test]
fn transaction_redo_row_sources_override_body_rows() {
    use crate::wal::{RedoRecord, RedoRowSource, RedoSubRecord};

    let client = doc_put("orders", "o-client", b"c");
    let body = doc_put("orders", "o-body", b"b");
    let redo = RedoRecord {
        version: 1,
        ops: vec![
            RedoSubRecord {
                record_type: RecordType::Put as u32,
                payload: client,
            },
            RedoSubRecord {
                record_type: RecordType::Put as u32,
                payload: body,
            },
        ],
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: vec![RedoRowSource {
            collection: "orders".into(),
            event_source: EventSource::Trigger.wal_code(),
            rows: vec!["o-body".into()],
        }],
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let record = make_sourced_record(
        RecordType::TransactionRedo,
        &redo.to_bytes().unwrap(),
        310,
        Some(EventSource::ImplicitClient),
    );

    let mut seq = 0u64;
    let events = record_to_events(&record, &mut seq);
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].row_id.as_str(), "o-client");
    assert_eq!(events[0].source, EventSource::User, "fires ASYNC triggers");
    assert_eq!(events[1].row_id.as_str(), "o-body");
    assert_eq!(events[1].source, EventSource::Trigger, "fires no trigger");
}

/// A redo whose write sub-op is preceded by a non-event sub-op (VectorPut,
/// which has no Event-Plane mapping) still emits the write event, and the
/// non-event sub-op is skipped without consuming a sequence number.
#[test]
fn transaction_redo_skips_non_event_sub_ops() {
    use crate::wal::{RedoRecord, RedoSubRecord};

    let vec_payload = zerompk::to_msgpack_vec(&("vecs", vec![1.0f32, 2.0, 3.0], 3u32)).unwrap();
    let doc_payload = doc_put("orders", "order-x", b"v");
    let redo = RedoRecord {
        version: 1,
        ops: vec![
            RedoSubRecord {
                record_type: RecordType::VectorPut as u32,
                payload: vec_payload,
            },
            RedoSubRecord {
                record_type: RecordType::Put as u32,
                payload: doc_payload,
            },
        ],
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let record = make_record(
        RecordType::TransactionRedo,
        &redo.to_bytes().unwrap(),
        1,
        0,
        301,
    );

    let mut seq = 0u64;
    let events = record_to_events(&record, &mut seq);
    assert_eq!(events.len(), 1, "only the write sub-op emits");
    assert_eq!(events[0].row_id.as_str(), "order-x");
    assert_eq!(events[0].lsn, Lsn::new(301));
    assert_eq!(seq, 1, "the VectorPut sub-op did not consume a sequence");
}

/// A malformed `TransactionRedo` payload returns an error and
/// produces no events.
#[test]
fn malformed_transaction_redo_returns_an_error() {
    let record = make_record(RecordType::TransactionRedo, &[0xff, 0xff, 0xff], 1, 0, 303);
    let mut seq = 0u64;
    assert!(record_events_alone(&record, &mut seq).is_err());
    assert_eq!(seq, 0);
}

/// An edge put record `knows: a -KNOWS-> b` as its writer encodes it.
fn edge_put_payload(properties: &[u8], src: u32, dst: u32) -> Vec<u8> {
    zerompk::to_msgpack_vec(&crate::wal::EdgePutRedo {
        collection: "knows".into(),
        src_id: "a".into(),
        label: "KNOWS".into(),
        dst_id: "b".into(),
        edge_id: String::new(),
        properties: properties.to_vec(),
        src_surrogate: src,
        dst_surrogate: dst,
        system_from: None,
        applied: None,
        valid_from_ms: None,
        valid_until_ms: None,
    })
    .expect("encode edge put")
}

/// An edge delete record `knows: a -KNOWS-> b` as its writer encodes it.
fn edge_delete_payload(src: u32, dst: u32) -> Vec<u8> {
    zerompk::to_msgpack_vec(&crate::wal::EdgeDeleteRedo {
        collection: "knows".into(),
        src_id: "a".into(),
        label: "KNOWS".into(),
        dst_id: "b".into(),
        edge_id: String::new(),
        src_surrogate: src,
        dst_surrogate: dst,
        system_from: None,
        applied: None,
    })
    .expect("encode edge delete")
}

/// An edge record without both endpoint surrogates builds no event, and
/// neither does the retired positional edge tuple.
#[test]
fn identity_less_edge_records_are_refused() {
    let mut seq = 0u64;
    let refused = [
        make_record(RecordType::Put, &edge_put_payload(b"", 0, 2), 3, 0, 402),
        make_record(RecordType::Delete, &edge_delete_payload(1, 0), 3, 0, 403),
        make_record(
            RecordType::Put,
            &zerompk::to_msgpack_vec(&("knows", "a", "KNOWS", "b", b"".to_vec())).expect("encode"),
            3,
            0,
            404,
        ),
        make_record(
            RecordType::Delete,
            &zerompk::to_msgpack_vec(&("knows", "a", "KNOWS", "b")).expect("encode"),
            3,
            0,
            405,
        ),
    ];
    for record in &refused {
        assert!(record_to_events(record, &mut seq).is_empty());
    }
    assert_eq!(seq, 0, "a refused edge record consumes no sequence");
}

#[test]
fn graph_edge_put_replays_as_insert_event() {
    let props = b"weight=1".to_vec();
    let payload = edge_put_payload(&props, 1, 2);
    let mut seq = 0u64;
    assert!(
        record_to_events(&make_record(RecordType::Put, &payload, 3, 0, 399), &mut seq).is_empty(),
        "the pre-dispatch record rebuilds no event: the version does"
    );
    let record = group_part(RecordType::Put, payload, 400, 399);
    let event = one_event(&record, &mut seq);
    assert_eq!(
        event.record,
        Some(crate::event::types::RecordPosition::first(Lsn::new(399))),
        "the event names the write's origin"
    );
    assert_eq!(
        event.collection.as_ref(),
        "knows",
        "edge event on its collection"
    );
    assert_eq!(
        event.row_id.as_str(),
        crate::event::graph_cdc::edge_row_id("a", "KNOWS", "b").as_str(),
        "row_id is the (src,label,dst) composition"
    );
    assert_eq!(event.op, WriteOp::Insert);
    assert_eq!(event.lsn, Lsn::new(400));
    assert_eq!(
        event.new_value.as_deref(),
        Some(props.as_slice()),
        "edge properties surface as new_value"
    );
    assert_edge_endpoints(&event, 1, 2);
}

/// A tenant-3 write-group part at `lsn` carrying one sub-record, of the
/// write whose origin is `origin`.
fn group_part(rt: RecordType, payload: Vec<u8>, lsn: u64, origin: u64) -> WalRecord {
    let record = crate::wal::WriteGroupRecord {
        schemas: Vec::new(),
        group: crate::wal::WriteGroup::part_of(origin, 1, 1),
        ops: vec![crate::wal::RedoSubRecord {
            record_type: rt as u32,
            payload,
        }],
        redo: None,
    };
    make_record(
        RecordType::WriteGroup,
        &record.to_bytes().expect("encode group"),
        3,
        0,
        lsn,
    )
}

/// The event names the edge's endpoints by the record's surrogates.
fn assert_edge_endpoints(event: &WriteEvent, src: u32, dst: u32) {
    let crate::event::types::RowId::Edge(edge) = &event.row_id else {
        panic!("an edge record replays as an edge row");
    };
    assert_eq!(edge.src_surrogate(), nodedb_types::Surrogate::new(src));
    assert_eq!(edge.dst_surrogate(), nodedb_types::Surrogate::new(dst));
}

#[test]
fn graph_edge_delete_replays_as_delete_event() {
    let payload = edge_delete_payload(1, 2);
    let record = group_part(RecordType::Delete, payload, 401, 398);
    let mut seq = 0u64;
    let event = one_event(&record, &mut seq);
    assert_eq!(event.collection.as_ref(), "knows");
    assert_eq!(
        event.row_id.as_str(),
        crate::event::graph_cdc::edge_row_id("a", "KNOWS", "b").as_str()
    );
    assert_eq!(event.op, WriteOp::Delete);
    assert!(event.new_value.is_none() && event.old_value.is_none());
    assert_edge_endpoints(&event, 1, 2);
}

#[test]
fn graph_node_label_set_replays_on_label_stream() {
    let payload = crate::wal::NodeLabelRedo::live("alice", &["Person".to_string()])
        .encode()
        .expect("enc");
    let record = make_record(RecordType::GraphNodeLabelSet, &payload, 5, 0, 500);
    let mut seq = 0u64;
    let event = one_event(&record, &mut seq);
    assert_eq!(
        event.collection.as_ref(),
        crate::event::graph_cdc::GRAPH_LABEL_STREAM,
        "node-label events surface on the nameable stream, not the NUL sentinel"
    );
    assert_eq!(event.row_id.as_str(), "alice");
    assert_eq!(event.op, WriteOp::Insert);
    assert_eq!(event.lsn, Lsn::new(500));
    // new_value carries the added-labels delta.
    let map = crate::event::deserialize_event_payload(
        event.new_value.as_deref().expect("labels delta present"),
    )
    .expect("delta decodes as object");
    let labels: Vec<&str> = map
        .get("labels")
        .and_then(|v| v.as_array())
        .expect("labels array")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert_eq!(labels, vec!["Person"]);
}

#[test]
fn graph_node_label_remove_replays_as_delete_event() {
    let payload = crate::wal::NodeLabelRedo::live("alice", &["Person".to_string()])
        .encode()
        .expect("enc");
    let record = make_record(RecordType::GraphNodeLabelRemove, &payload, 5, 0, 501);
    let mut seq = 0u64;
    let event = one_event(&record, &mut seq);
    assert_eq!(
        event.collection.as_ref(),
        crate::event::graph_cdc::GRAPH_LABEL_STREAM
    );
    assert_eq!(event.row_id.as_str(), "alice");
    assert_eq!(event.op, WriteOp::Delete);
    assert!(
        event.new_value.is_none() && event.old_value.is_some(),
        "removed labels surface as old_value"
    );
}

#[test]
fn malformed_graph_node_label_record_skipped() {
    let record = make_record(RecordType::GraphNodeLabelSet, &[0xff, 0xff], 5, 0, 502);
    let mut seq = 0u64;
    assert!(record_to_events(&record, &mut seq).is_empty());
    assert_eq!(seq, 0, "malformed label payload consumes no sequence");
}

/// A `TransactionRedo` (Calvin cross-shard commit) carrying a graph-edge Put
/// sub-op decomposes into the same edge WriteEvent the forward path emits —
/// proving replay parity extends through the redo reconstitution path.
#[test]
fn transaction_redo_decomposes_graph_edge_put() {
    use crate::wal::{RedoRecord, RedoSubRecord};

    let edge_payload = edge_put_payload(b"p", 1, 2);
    let redo = RedoRecord {
        version: 1,
        ops: vec![RedoSubRecord {
            record_type: RecordType::Put as u32,
            payload: edge_payload,
        }],
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let record = make_record(
        RecordType::TransactionRedo,
        &redo.to_bytes().unwrap(),
        9,
        0,
        600,
    );
    let mut seq = 0u64;
    let events = record_to_events(&record, &mut seq);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].collection.as_ref(), "knows");
    assert_eq!(
        events[0].row_id.as_str(),
        crate::event::graph_cdc::edge_row_id("a", "KNOWS", "b").as_str()
    );
    assert_eq!(events[0].op, WriteOp::Insert);
    assert_eq!(events[0].lsn, Lsn::new(600), "sub-op inherits redo LSN");
}

// ── Index-engine / batch-engine replay guards ────────────────────────────
//
// Array, FTS, Spatial, and Sparse-vector writes emit NO Data-Plane
// WriteEvent on the forward path (their CDC, where it exists, rides the
// Control-Plane change stream, not the WAL→WriteEvent replay stream — see
// the `record_to_events` arms). A timeseries ingest emits only the images
// its resolved rows carry. `record_to_events` reconstructs exactly the
// forward stream, so a WELL-FORMED record of each of these types that the
// forward path emitted nothing for must yield zero events and consume no
// sequence. These tests use realistic payloads (not garbage) so they prove
// a deliberate skip, not an incidental decode failure, and guard against a
// future change reintroducing the recovery-divergence bug (events firing
// on replay but not on the live write).

#[test]
fn a_timeseries_batch_without_resolved_rows_replays_no_write_event() {
    let prov: Option<SyncProvenance> = None;
    let payload = zerompk::to_msgpack_vec(&(
        "timeseries",
        "metrics",
        vec![1u8, 2, 3],
        prov,
        "ilp".to_string(),
        1_000i64,
    ))
    .expect("enc");
    let record = make_record(RecordType::TimeseriesBatch, &payload, 1, 0, 700);
    let mut seq = 0u64;
    assert!(record_to_events(&record, &mut seq).is_empty());
    assert_eq!(seq, 0, "timeseries batch consumes no sequence");
}

#[test]
fn array_put_and_delete_replay_no_write_event() {
    use crate::engine::array::wal::{
        ArrayDeletePayload, ArrayPutPayload, encode_delete_with_version, encode_put_with_version,
    };
    use nodedb_array::types::ArrayId;

    let put = ArrayPutPayload {
        array_id: ArrayId::new(nodedb_types::TenantId::new(1), "genome"),
        vshard_id: 0,
        cells: Vec::new(),
        provenance: None,
    };
    let put_bytes = encode_put_with_version(&put).expect("enc put");
    let put_record = make_record(RecordType::ArrayPut, &put_bytes, 1, 0, 701);
    let mut seq = 0u64;
    assert!(record_to_events(&put_record, &mut seq).is_empty());

    let del = ArrayDeletePayload {
        array_id: ArrayId::new(nodedb_types::TenantId::new(1), "genome"),
        vshard_id: 0,
        cells: Vec::new(),
        provenance: None,
    };
    let del_bytes = encode_delete_with_version(&del).expect("enc del");
    let del_record = make_record(RecordType::ArrayDelete, &del_bytes, 1, 0, 702);
    assert!(record_to_events(&del_record, &mut seq).is_empty());
    assert_eq!(seq, 0, "array writes consume no sequence");
}

#[test]
fn fts_index_and_delete_replay_no_write_event() {
    use nodedb_wal::record::{FtsDeletePayload, FtsIndexPayload};

    let prov = SyncProvenance {
        producer_id: 1,
        epoch: 2,
        stream_id: 3,
        seq: 4,
    };
    let idx = FtsIndexPayload::new(
        prov.clone(),
        "articles",
        "doc-1",
        vec![("body".to_string(), "hello world".to_string())],
    )
    .to_bytes()
    .expect("enc idx");
    let idx_record = make_record(RecordType::FtsIndex, &idx, 1, 0, 703);
    let mut seq = 0u64;
    assert!(record_to_events(&idx_record, &mut seq).is_empty());

    let del = FtsDeletePayload::new(prov, "articles", Some("doc-1".to_string()))
        .to_bytes()
        .expect("enc del");
    let del_record = make_record(RecordType::FtsDelete, &del, 1, 0, 704);
    assert!(record_to_events(&del_record, &mut seq).is_empty());
    assert_eq!(seq, 0, "fts writes consume no sequence");
}

#[test]
fn spatial_put_and_delete_replay_no_write_event() {
    use nodedb_wal::record::{SpatialDeletePayload, SpatialPutPayload};

    let prov = SyncProvenance {
        producer_id: 5,
        epoch: 6,
        stream_id: 7,
        seq: 8,
    };
    let put = SpatialPutPayload::new(prov.clone(), "places", "loc", "poi-1", vec![0xDE, 0xAD])
        .to_bytes()
        .expect("enc put");
    let put_record = make_record(RecordType::SpatialPut, &put, 1, 0, 705);
    let mut seq = 0u64;
    assert!(record_to_events(&put_record, &mut seq).is_empty());

    let del = SpatialDeletePayload::new(prov, "places", "loc", Some("poi-1".to_string()))
        .to_bytes()
        .expect("enc del");
    let del_record = make_record(RecordType::SpatialDelete, &del, 1, 0, 706);
    assert!(record_to_events(&del_record, &mut seq).is_empty());
    assert_eq!(seq, 0, "spatial writes consume no sequence");
}

#[test]
fn sparse_vector_put_and_delete_replay_no_write_event() {
    let entries: Vec<(u32, f32)> = vec![(1, 0.5), (7, 0.25)];
    let put = zerompk::to_msgpack_vec(&("embeddings", "sparse", "doc-1", entries)).expect("enc");
    let put_record = make_record(RecordType::SparseVectorPut, &put, 1, 0, 707);
    let mut seq = 0u64;
    assert!(record_to_events(&put_record, &mut seq).is_empty());

    let del = zerompk::to_msgpack_vec(&("embeddings", "sparse", "doc-1")).expect("enc");
    let del_record = make_record(RecordType::SparseVectorDelete, &del, 1, 0, 708);
    assert!(record_to_events(&del_record, &mut seq).is_empty());
    assert_eq!(seq, 0, "sparse-vector writes consume no sequence");
}

/// A `TransactionRedo` whose sub-op is an index-engine write (SparseVector)
/// still emits no event — the decompose path routes each sub-op back
/// through `record_to_events`, inheriting the same no-forward-event skip, so
/// a transaction-committed index write does not spuriously fire on replay.
#[test]
fn transaction_redo_with_index_sub_op_emits_no_event() {
    use crate::wal::{RedoRecord, RedoSubRecord};

    let entries: Vec<(u32, f32)> = vec![(1, 0.5)];
    let sparse_payload =
        zerompk::to_msgpack_vec(&("embeddings", "sparse", "doc-1", entries)).expect("enc");
    let redo = RedoRecord {
        version: 1,
        ops: vec![RedoSubRecord {
            record_type: RecordType::SparseVectorPut as u32,
            payload: sparse_payload,
        }],
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let record = make_record(
        RecordType::TransactionRedo,
        &redo.to_bytes().unwrap(),
        1,
        0,
        709,
    );
    let mut seq = 0u64;
    assert!(record_to_events(&record, &mut seq).is_empty());
    assert_eq!(seq, 0, "index sub-op consumes no sequence on decompose");
}

/// A record a client write appended.
fn make_record(
    rt: RecordType,
    payload: &[u8],
    tenant_id: u64,
    vshard_id: u32,
    lsn: u64,
) -> WalRecord {
    stamped_record(
        rt,
        payload,
        (tenant_id, vshard_id, lsn),
        Some(EventSource::User),
    )
}

/// A tenant-1 record at `lsn`, appended with `source`.
fn make_sourced_record(
    rt: RecordType,
    payload: &[u8],
    lsn: u64,
    source: Option<EventSource>,
) -> WalRecord {
    stamped_record(rt, payload, (1, 0, lsn), source)
}

/// A record at `(tenant, vshard, lsn)` appended with `source`. `None`
/// stores no event source.
fn stamped_record(
    rt: RecordType,
    payload: &[u8],
    (tenant_id, vshard_id, lsn): (u64, u32, u64),
    source: Option<EventSource>,
) -> WalRecord {
    WalRecord::new_stamped(
        nodedb_wal::WalRecordArgs {
            record_type: rt as u32,
            lsn,
            tenant_id,
            vshard_id,
            database_id: 0,
            payload: payload.to_vec(),
            encryption_key: None,
            preamble_bytes: None,
        },
        nodedb_wal::RecordStamp {
            apply_key: 0,
            event_source: source.map_or(nodedb_wal::NO_EVENT_SOURCE, EventSource::wal_code),
            commit_hlc: 0,
            system_ordinal: nodedb_wal::NO_SYSTEM_ORDINAL,
        },
    )
    .unwrap()
}

#[test]
fn a_replayed_row_carries_the_source_its_record_stored() {
    let payload = doc_put("orders", "order-1", b"value");
    for source in [
        EventSource::Restore,
        EventSource::Trigger,
        EventSource::CrdtSync,
        EventSource::Deferred,
        EventSource::User,
    ] {
        let record = make_sourced_record(RecordType::Put, &payload, 300, Some(source));
        let mut seq = 0u64;
        assert_eq!(one_event(&record, &mut seq).source, source);
    }
}

#[test]
fn a_row_record_without_a_source_rebuilds_no_event() {
    let payload = doc_put("orders", "order-1", b"value");
    let record = make_sourced_record(RecordType::Put, &payload, 301, None);
    let mut seq = 0u64;
    assert!(record_to_events(&record, &mut seq).is_empty());
    assert_eq!(seq, 0);
}

/// A committed redo's document rows follow `committed_row_source`, and its
/// KV rows keep the record's source, as the live apply emits them.
#[test]
fn a_redo_replays_rows_with_the_live_apply_sources() {
    use crate::wal::{RedoRecord, RedoSubRecord};

    let doc = doc_put("orders", "order-9", b"doc");
    let kv = zerompk::to_msgpack_vec(&(
        "kv_put",
        "cache",
        b"k9",
        b"v9",
        0u64,
        None::<u64>,
        9u32,
        Vec::<nodedb_physical::physical_plan::DeclaredColumn>::new(),
    ))
    .unwrap();
    let redo = RedoRecord {
        version: 1,
        ops: vec![
            RedoSubRecord {
                record_type: RecordType::Put as u32,
                payload: doc,
            },
            RedoSubRecord {
                record_type: RecordType::Put as u32,
                payload: kv,
            },
        ],
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let bytes = redo.to_bytes().unwrap();
    for (source, document, other) in [
        (EventSource::User, EventSource::Deferred, EventSource::User),
        (
            EventSource::Restore,
            EventSource::Restore,
            EventSource::Restore,
        ),
        (
            EventSource::Trigger,
            EventSource::Trigger,
            EventSource::Trigger,
        ),
    ] {
        let record = make_sourced_record(RecordType::TransactionRedo, &bytes, 400, Some(source));
        let mut seq = 0u64;
        let events = record_to_events(&record, &mut seq);
        assert_eq!(events.len(), 2);
        assert_eq!(
            events[0].source, document,
            "document row of a {source} redo"
        );
        assert_eq!(events[1].source, other, "KV row of a {source} redo");
    }
}

/// A committed redo's publishes replay as one publish event each, after
/// its rows, on the record's LSN.
#[test]
fn a_redo_replays_its_publishes_after_its_rows() {
    use crate::wal::{RedoPublish, RedoRecord, RedoSubRecord};

    let doc = doc_put("orders", "order-1", b"doc");
    let redo = RedoRecord {
        version: 1,
        ops: vec![RedoSubRecord {
            record_type: RecordType::Put as u32,
            payload: doc,
        }],
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: vec![RedoPublish {
            owner: "trigger/1/notify".into(),
            database_id: 1,
            tenant_id: 1,
            topic: "orders_feed".into(),
            payload: "created".into(),
            metadata_floor: 0,
            position: None,
        }],
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let record = make_sourced_record(
        RecordType::TransactionRedo,
        &redo.to_bytes().unwrap(),
        410,
        Some(EventSource::ImplicitClient),
    );
    let mut seq = 0u64;
    let events = record_to_events(&record, &mut seq);
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].row_id.as_str(), "order-1");
    assert_eq!(events[1].op, WriteOp::Publish);
    assert_eq!(events[1].collection.as_ref(), "topic:orders_feed");
    assert_eq!(events[1].lsn, Lsn::new(410));
    assert_eq!(seq, 2);
}
#[test]
fn malformed_later_record_returns_no_partial_event_range() {
    let first = make_record(RecordType::Put, &doc_put("orders", "a", &[0x80]), 1, 0, 10);
    let malformed = make_record(RecordType::TransactionRedo, &[0xc0], 1, 0, 11);
    let result = convert_records_to_events(
        &[first, malformed],
        Lsn::new(10),
        0,
        1,
        7,
        &TsOutcomeIndex::default(),
        &mut |_| Ok(None),
    );
    assert!(result.is_err());
}
