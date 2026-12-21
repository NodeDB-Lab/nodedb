use super::super::definition::ShapeType;
use super::*;

fn make_shape(id: &str) -> ShapeDefinition {
    ShapeDefinition {
        shape_id: id.into(),
        tenant_id: 1,
        shape_type: ShapeType::Document {
            collection: "orders".into(),
            predicate: Vec::new(),
        },
        description: "test shape".into(),
        field_filter: vec![],
    }
}

#[test]
fn subscribe_sends_snapshot() {
    let registry = ShapeRegistry::new();
    let msg = ShapeSubscribeMsg {
        shape: make_shape("sh1"),
    };

    let frame = handle_subscribe(
        "s1",
        1,
        nodedb_types::DatabaseId::DEFAULT,
        &msg,
        &registry,
        100,
        |_shape, _lsn| ShapeSnapshotData {
            data: zerompk::to_msgpack_vec(&vec!["doc1", "doc2"]).unwrap_or_default(),
            doc_count: 2,
        },
    )
    .expect("encode");
    assert_eq!(frame.msg_type, SyncMessageType::ShapeSnapshot);

    let snapshot: ShapeSnapshotMsg = frame.decode_body().unwrap();
    assert_eq!(snapshot.shape_id, "sh1");
    assert_eq!(snapshot.snapshot_lsn, 100);
    assert_eq!(snapshot.doc_count, 2);
    assert!(!snapshot.data.is_empty());
    assert_eq!(registry.total_shapes(), 1);
}

#[test]
fn unsubscribe_removes() {
    let registry = ShapeRegistry::new();
    registry.subscribe(
        "s1",
        ShapeScope {
            tenant_id: 1,
            database_id: nodedb_types::DatabaseId::DEFAULT,
        },
        make_shape("sh1"),
    );
    assert_eq!(registry.total_shapes(), 1);

    handle_unsubscribe(
        "s1",
        &ShapeUnsubscribeMsg {
            shape_id: "sh1".into(),
        },
        &registry,
    );
    assert_eq!(registry.total_shapes(), 0);
}

#[test]
fn evaluate_generates_deltas() {
    let registry = ShapeRegistry::new();
    registry.subscribe(
        "s1",
        ShapeScope {
            tenant_id: 1,
            database_id: nodedb_types::DatabaseId::DEFAULT,
        },
        make_shape("sh1"),
    );

    let interval = RowValidInterval {
        document_id: "o42".into(),
        valid_from_ms: 100,
        valid_until_ms: 200,
    };
    let deltas = evaluate_and_generate_deltas(
        ShapeScope {
            tenant_id: 1,
            database_id: nodedb_types::DatabaseId::DEFAULT,
        },
        ShapeMutation {
            collection: "orders",
            doc_id: "o42",
            operation: "INSERT",
            delta: b"delta_bytes",
            lsn: 200,
            row_intervals: std::slice::from_ref(&interval),
        },
        &registry,
    );
    assert_eq!(deltas.len(), 1);
    assert_eq!(deltas[0].0, "s1");
    assert_eq!(deltas[0].1.msg_type, SyncMessageType::ShapeDelta);
    let msg: ShapeDeltaMsg = deltas[0].1.decode_body().expect("decode");
    assert_eq!(msg.row_intervals, vec![interval]);
}

#[test]
fn compactor_triggers() {
    let mut compactor = ShapeCompactor::new(3, 3600);
    assert!(!compactor.record_delta("s1", "sh1"));
    assert!(!compactor.record_delta("s1", "sh1"));
    assert!(compactor.record_delta("s1", "sh1")); // 3rd = threshold.

    assert_eq!(compactor.shapes_needing_compaction().len(), 1);
    compactor.compaction_done("s1", "sh1");
    assert!(compactor.shapes_needing_compaction().is_empty());
}

#[test]
fn historical_resolution() {
    // Client within WAL.
    assert_eq!(
        resolve_historical_delta(100, 50, 10),
        HistoricalResolution::WalDelta
    );

    // Client predates WAL but within Loro history.
    assert_eq!(
        resolve_historical_delta(30, 50, 10),
        HistoricalResolution::LoroDelta
    );

    // Both truncated.
    assert_eq!(
        resolve_historical_delta(5, 50, 10),
        HistoricalResolution::FullSnapshot
    );
}
