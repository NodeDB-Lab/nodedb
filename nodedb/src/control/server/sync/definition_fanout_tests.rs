use super::*;

fn message(tenant_id: u64, database_id: u64) -> DefinitionSyncMsg {
    DefinitionSyncMsg {
        tenant_id,
        database_id,
        definition_type: "function".into(),
        name: "my_fn".into(),
        action: "put".into(),
        payload: vec![],
    }
}

#[tokio::test]
async fn register_and_receive_in_matching_scope() {
    let fanout = DefinitionSyncFanout::new();
    let mut rx = fanout.register("s1".into(), 1, DatabaseId::new(7));
    let msg = message(1, 7);
    fanout.broadcast(&msg);

    let frame_bytes = rx
        .recv()
        .await
        .expect("matching scope should receive frame");
    assert_eq!(frame_bytes.tenant_id, 1);
    assert_eq!(frame_bytes.database_id, DatabaseId::new(7));
    let frame = SyncFrame::from_bytes(&frame_bytes.bytes).expect("decode frame");
    assert_eq!(frame.msg_type, SyncMessageType::DefinitionSync);
    let decoded: DefinitionSyncMsg = frame.decode_body().expect("decode body");
    assert_eq!(decoded.name, "my_fn");
    assert_eq!(decoded.tenant_id, 1);
    assert_eq!(decoded.database_id, 7);
}

#[tokio::test]
async fn unregister_drops_sender() {
    let fanout = DefinitionSyncFanout::new();
    let mut rx = fanout.register("s1".into(), 1, DatabaseId::DEFAULT);
    fanout.unregister("s1");

    fanout.broadcast(&message(1, 0));
    assert_eq!(rx.recv().await, None);
}

#[test]
fn broadcast_unknown_session_is_noop() {
    let fanout = DefinitionSyncFanout::new();
    fanout.broadcast(&message(1, 0));
    assert_eq!(fanout.frames_dropped.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn broadcasts_to_every_session_in_matching_scope() {
    let fanout = DefinitionSyncFanout::new();
    let mut rx1 = fanout.register("s1".into(), 1, DatabaseId::new(7));
    let mut rx2 = fanout.register("s2".into(), 1, DatabaseId::new(7));
    fanout.broadcast(&message(1, 7));

    let f1 = rx1.recv().await.expect("s1 should receive frame");
    let f2 = rx2.recv().await.expect("s2 should receive frame");
    assert_eq!(f1, f2);
}

#[test]
fn does_not_deliver_to_another_database_in_the_same_tenant() {
    let fanout = DefinitionSyncFanout::new();
    let mut matching = fanout.register("matching".into(), 1, DatabaseId::new(7));
    let mut other_database = fanout.register("other-db".into(), 1, DatabaseId::new(8));
    fanout.broadcast(&message(1, 7));

    assert!(matching.try_recv().is_ok());
    assert!(matches!(
        other_database.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
}

#[test]
fn does_not_deliver_to_another_tenant() {
    let fanout = DefinitionSyncFanout::new();
    let mut matching = fanout.register("matching".into(), 1, DatabaseId::new(7));
    let mut other_tenant = fanout.register("other-tenant".into(), 2, DatabaseId::new(7));
    fanout.broadcast(&message(1, 7));

    assert!(matching.try_recv().is_ok());
    assert!(matches!(
        other_tenant.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
}
