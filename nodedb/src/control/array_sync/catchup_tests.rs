use super::*;
use nodedb_array::sync::replica_id::ReplicaId;

use crate::control::array_sync::outbound::subscriber_state::SubscriberStore;

fn make_server() -> (
    OriginCatchupServer,
    Arc<ArrayDeliveryRegistry>,
    Arc<SubscriberMap>,
) {
    let op_log = Arc::new(OriginOpLog::open_in_memory().unwrap());
    let snapshots = OriginSnapshotStore::open_in_memory().unwrap();
    let delivery = Arc::new(ArrayDeliveryRegistry::new());
    let store = SubscriberStore::in_memory().unwrap();
    let cursors = Arc::new(SubscriberMap::new(store));
    let ack_registry = ArrayAckRegistry::open_in_memory().unwrap();

    // Minimal schema registry — needed only to pass the array-exists check.
    let schema_db = Arc::new(
        redb::Database::builder()
            .create_with_backend(redb::backends::InMemoryBackend::new())
            .unwrap(),
    );
    let replica_id = ReplicaId::new(0);
    let hlc_gen = Arc::new(nodedb_array::sync::HlcGenerator::new(replica_id));
    let schemas = Arc::new(
        crate::control::array_sync::OriginSchemaRegistry::open(schema_db, replica_id, hlc_gen)
            .unwrap(),
    );

    let server = OriginCatchupServer::new(
        crate::control::array_sync::ArrayServerScope::new(crate::types::DatabaseId::DEFAULT, 0),
        Arc::clone(&op_log),
        Arc::clone(&schemas),
        snapshots,
        Arc::clone(&delivery),
        Arc::clone(&cursors),
        ack_registry,
    );

    (server, delivery, cursors)
}

fn assert_single_unknown_refusal(
    rx: &mut tokio::sync::mpsc::Receiver<ArrayFrame>,
    expected_request_id: Option<u64>,
) {
    let frame = rx.try_recv().expect("advisory refusal frame queued");
    let sync_frame =
        nodedb_types::sync::wire::SyncFrame::from_bytes(&frame.bytes).expect("decode frame");
    assert_eq!(sync_frame.msg_type, SyncMessageType::ArrayAdvisoryRefused);
    let refusal: ArrayAdvisoryRefusedMsg =
        sync_frame.decode_body().expect("decode advisory refusal");
    assert_eq!(refusal.array, "nonexistent");
    assert_eq!(refusal.request, ArrayAdvisoryKind::CatchupRequest);
    assert_eq!(refusal.reason, ArrayRejectReason::ArrayUnknown);
    assert_eq!(refusal.request_id, expected_request_id);
    assert!(rx.try_recv().is_err(), "no extra frames queued");
}

#[test]
fn unknown_array_emits_advisory_refusal_with_request_id() {
    let (server, delivery, _) = make_server();
    let mut rx = delivery.register("s1".into());
    let req = ArrayCatchupRequestMsg {
        array: "nonexistent".into(),
        from_hlc_bytes: Hlc::ZERO.to_bytes(),
        request_id: 99,
    };
    server.serve(&req, "s1").unwrap();
    assert_single_unknown_refusal(&mut rx, Some(99));
}

#[test]
fn unknown_array_recovery_emits_advisory_refusal_without_request_id() {
    let (server, delivery, _) = make_server();
    let mut rx = delivery.register("s1".into());
    server
        .serve_recovery("nonexistent", Hlc::ZERO, "s1")
        .unwrap();
    assert_single_unknown_refusal(&mut rx, None);
}
