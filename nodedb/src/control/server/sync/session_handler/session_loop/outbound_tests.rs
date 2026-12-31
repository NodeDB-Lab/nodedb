use super::*;

#[test]
fn deltas_queued_after_the_fence_survive_a_resync() {
    let fences = HashMap::from([("orders".to_string(), 10)]);

    assert!(before_fence(&fences, "orders", 9));
    assert!(
        !before_fence(&fences, "orders", 10),
        "queued as the read began"
    );
    assert!(!before_fence(&fences, "orders", 11));
    assert!(
        !before_fence(&fences, "users", 1),
        "another collection has no fence"
    );
}

fn delta_with_record_lsn(collection: &str, doc: &str, record_lsn: Option<u64>) -> OutboundDelta {
    OutboundDelta {
        database_id: crate::types::DatabaseId::DEFAULT,
        collection: collection.into(),
        document_id: doc.into(),
        payload: vec![1],
        prior_payload: None,
        audience: DeltaAudience::Subscribers,
        op: crate::event::crdt_sync::types::DeltaOp::Upsert,
        valid_interval: (i64::MIN, i64::MAX),
        lsn: record_lsn.unwrap_or(0),
        record_lsn,
        tenant_id: 1,
        peer_id: 0,
        sequence: 1,
        crdt_bytes: Vec::new(),
    }
}

#[test]
fn own_echo_is_suppressed_only_for_matching_sender_and_record_lsn() {
    let mut sender = SyncSession::new("sender".into());
    let receiver = SyncSession::new("receiver".into());
    sender.record_applied_write("entries", "doc-1", 42);

    let same = delta_with_record_lsn("entries", "doc-1", Some(42));
    assert!(is_session_echo(&sender, &same));
    assert!(!is_session_echo(&receiver, &same));

    assert!(!is_session_echo(
        &sender,
        &delta_with_record_lsn("entries", "doc-1", Some(43))
    ));
    assert!(!is_session_echo(
        &sender,
        &delta_with_record_lsn("entries", "doc-2", Some(42))
    ));
    assert!(!is_session_echo(
        &sender,
        &delta_with_record_lsn("other", "doc-1", Some(42))
    ));
    assert!(!is_session_echo(
        &sender,
        &delta_with_record_lsn("entries", "doc-1", None)
    ));
}
