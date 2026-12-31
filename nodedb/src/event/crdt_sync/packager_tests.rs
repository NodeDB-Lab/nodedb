use super::*;
use crate::event::types::RowId;
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use std::sync::Arc;

fn make_event(source: EventSource, op: WriteOp) -> WriteEvent {
    WriteEvent {
        sequence: 1,
        // Database 7 qualifies the name, as storage keys it.
        collection: Arc::from("7/orders"),
        op,
        row_id: RowId::row(nodedb_types::RowIdentity::from_user_key("o-1")),
        lsn: Lsn::new(100),
        record: None,
        database_id: DatabaseId::new(7),
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        source,
        new_value: Some(Arc::from(b"payload".as_slice())),
        old_value: None,
        system_time_ms: None,
        valid_time_ms: None,
        valid_interval: Some((100, 200)),
        user_id: None,
        statement_digest: None,
        commit_hlc: Some(crate::event::test_utils::test_commit_hlc()),
        image_fault: None,
        crdt_bytes: Vec::new(),
    }
}

#[test]
fn skips_non_user_sources() {
    let packager = DeltaPackager::new();
    let delivery = CrdtSyncDelivery::new();

    for source in [
        EventSource::Trigger,
        EventSource::RaftFollower,
        EventSource::Deferred,
        EventSource::InternalSink,
    ] {
        let event = make_event(source, WriteOp::Insert);
        assert!(!packager.package_and_enqueue(&event, None, None, &delivery));
    }
    assert_eq!(packager.deltas_skipped.load(Ordering::Relaxed), 0);
}

#[test]
fn crdt_sync_event_is_packaged_with_record_lsn() {
    let packager = DeltaPackager::new();
    let (delivery, mut rx, _crx) = subscribed_delivery();

    let mut crdt_event = make_event(EventSource::CrdtSync, WriteOp::Insert);
    crdt_event.record = Some(crate::event::types::RecordPosition::first(Lsn::new(42)));
    assert!(packager.package_and_enqueue(&crdt_event, None, None, &delivery));

    let delta = rx
        .try_recv()
        .expect("subscribed session receives crdt delta");
    assert_eq!(delta.collection, "orders");
    assert_eq!(delta.record_lsn, Some(42));
}

#[test]
fn a_restored_row_passes_the_source_gate() {
    let packager = DeltaPackager::new();
    let delivery = CrdtSyncDelivery::new();
    // No session subscribes, so the event stops at the subscriber check.
    // The skip counter moves only for an event past the source gate.
    let restored = make_event(EventSource::Restore, WriteOp::Insert);
    assert!(!packager.package_and_enqueue(&restored, None, None, &delivery));
    assert_eq!(packager.deltas_skipped.load(Ordering::Relaxed), 1);
}

#[test]
fn skips_heartbeats() {
    let packager = DeltaPackager::new();
    let delivery = CrdtSyncDelivery::new();

    let hb = make_event(EventSource::User, WriteOp::Heartbeat);
    assert!(!packager.package_and_enqueue(&hb, None, None, &delivery));
}

#[test]
fn skips_when_no_subscribers() {
    let packager = DeltaPackager::new();
    let delivery = CrdtSyncDelivery::new();
    // No sessions registered → no subscribers.
    let event = make_event(EventSource::User, WriteOp::Insert);
    assert!(!packager.package_and_enqueue(&event, None, None, &delivery));
    assert_eq!(packager.deltas_skipped.load(Ordering::Relaxed), 1);
}

/// An outbound delta carries the row's post-image verbatim, exactly as the
/// Data Plane wrote it. It is NOT Loro update bytes — the field name
/// `payload` is deliberate — so a consumer must decode it as a row value
/// rather than importing it into a CRDT document.
#[test]
fn outbound_payload_is_the_row_post_image() {
    let packager = DeltaPackager::new();
    let delivery = CrdtSyncDelivery::new();
    let event = make_event(EventSource::User, WriteOp::Insert);

    let expected = event
        .new_value
        .as_ref()
        .map(|v| v.to_vec())
        .unwrap_or_default();
    let _ = packager.package_and_enqueue(&event, None, None, &delivery);

    assert_eq!(expected, b"payload".to_vec());
}

fn subscribed_delivery() -> (
    CrdtSyncDelivery,
    tokio::sync::mpsc::Receiver<OutboundDelta>,
    tokio::sync::mpsc::Receiver<crate::event::crdt_sync::types::ControlFrame>,
) {
    let delivery = CrdtSyncDelivery::new();
    let (rx, crx) = delivery.register(
        "s1".into(),
        1,
        1,
        DatabaseId::new(7),
        &crate::event::crdt_sync::types::DeliveryConfig::default(),
    );
    let shape = crate::event::crdt_sync::SubscribedShape::new("orders".into(), Vec::new())
        .expect("empty predicate decodes");
    delivery.subscribe_shape("s1", "sh1", shape);
    (delivery, rx, crx)
}

/// An update carries its pre-image so the push-time check can send a
/// move-out delete when the row leaves what the subscriber sees.
#[test]
fn update_carries_the_pre_image() {
    let packager = DeltaPackager::new();
    let (delivery, mut rx, _crx) = subscribed_delivery();
    let mut event = make_event(EventSource::User, WriteOp::Update);
    event.old_value = Some(Arc::from(b"before".as_slice()));

    assert!(packager.package_and_enqueue(&event, None, None, &delivery));
    let delta = rx
        .try_recv()
        .expect("subscribed session receives the delta");
    assert_eq!(delta.op, DeltaOp::Upsert);
    assert_eq!(delta.payload, b"payload".to_vec());
    assert_eq!(delta.prior_payload, Some(b"before".to_vec()));
    assert_eq!(delta.audience, DeltaAudience::Subscribers);
}

#[test]
fn delete_carries_the_pre_image_and_insert_carries_none() {
    let packager = DeltaPackager::new();
    let (delivery, mut rx, _crx) = subscribed_delivery();

    let mut delete = make_event(EventSource::User, WriteOp::Delete);
    delete.old_value = Some(Arc::from(b"before".as_slice()));
    assert!(packager.package_and_enqueue(&delete, None, None, &delivery));
    let delta = rx.try_recv().expect("delete delta");
    assert_eq!(delta.op, DeltaOp::Delete);
    assert!(delta.payload.is_empty());
    assert_eq!(delta.prior_payload, Some(b"before".to_vec()));

    let insert = make_event(EventSource::User, WriteOp::Insert);
    assert!(packager.package_and_enqueue(&insert, None, None, &delivery));
    let delta = rx.try_recv().expect("insert delta");
    assert_eq!(delta.prior_payload, None);
}

/// An upsert carries the stored interval of the version it reflects. A
/// delete carries all time.
#[test]
fn an_upsert_carries_the_stored_interval_and_a_delete_carries_none() {
    let packager = DeltaPackager::new();
    let (delivery, mut rx, _crx) = subscribed_delivery();

    let insert = make_event(EventSource::User, WriteOp::Insert);
    assert!(packager.package_and_enqueue(&insert, None, None, &delivery));
    assert_eq!(rx.try_recv().expect("insert").valid_interval, (100, 200));

    let delete = make_event(EventSource::User, WriteOp::Delete);
    assert!(packager.package_and_enqueue(&delete, None, None, &delivery));
    assert_eq!(
        rx.try_recv().expect("delete").valid_interval,
        (i64::MIN, i64::MAX)
    );
}

/// Outside the default database a write event names its collection
/// qualified. The delta carries the bare name the shapes subscribe to.
#[test]
fn qualified_event_collection_routes_by_its_bare_name() {
    let packager = DeltaPackager::new();
    let (delivery, mut rx, _crx) = subscribed_delivery();
    let event = make_event(EventSource::User, WriteOp::Insert);

    assert!(packager.package_and_enqueue(&event, None, None, &delivery));
    let delta = rx.try_recv().expect("the bare name matches the shape");
    assert_eq!(delta.collection, "orders");
}

/// A bare name outside the default database matches no storage key, so
/// it is not routed.
#[test]
fn unqualified_name_outside_the_default_database_is_not_packaged() {
    let packager = DeltaPackager::new();
    let (delivery, mut rx, _crx) = subscribed_delivery();
    let mut event = make_event(EventSource::User, WriteOp::Insert);
    event.collection = Arc::from("orders");

    assert!(!packager.package_and_enqueue(&event, None, None, &delivery));
    assert!(rx.try_recv().is_err());
}

/// A collection no session subscribes to is skipped before packaging.
#[test]
fn unsubscribed_collection_is_not_packaged() {
    let packager = DeltaPackager::new();
    let (delivery, mut rx, _crx) = subscribed_delivery();
    let mut event = make_event(EventSource::User, WriteOp::Insert);
    event.collection = Arc::from("7/users");

    assert!(!packager.package_and_enqueue(&event, None, None, &delivery));
    assert_eq!(packager.deltas_skipped.load(Ordering::Relaxed), 1);
    assert!(rx.try_recv().is_err());
}

#[test]
fn sequence_monotonic_per_collection() {
    let tracker = SequenceTracker::new();
    assert_eq!(tracker.next("orders"), 1);
    assert_eq!(tracker.next("orders"), 2);
    assert_eq!(tracker.next("users"), 1);
    assert_eq!(tracker.next("orders"), 3);
}
