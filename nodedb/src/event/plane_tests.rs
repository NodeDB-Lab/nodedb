use super::*;
use crate::event::bus::create_event_bus_with_capacity;
use crate::event::types::{EventSource, RowId, WriteEvent, WriteOp};
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};

fn make_event(seq: u64) -> WriteEvent {
    WriteEvent {
        sequence: seq,
        collection: Arc::from("test"),
        op: WriteOp::Insert,
        row_id: RowId::row(nodedb_types::RowIdentity::from_user_key("row-1")),
        lsn: Lsn::new(seq * 10),
        record: None,
        database_id: DatabaseId::new(7),
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        source: EventSource::User,
        new_value: Some(Arc::from(b"payload".as_slice())),
        old_value: None,
        system_time_ms: None,
        valid_time_ms: None,
        valid_interval: None,
        user_id: None,
        statement_digest: None,
        commit_hlc: Some(crate::event::test_utils::test_commit_hlc()),
        image_fault: None,
        crdt_bytes: Vec::new(),
    }
}

#[tokio::test]
async fn event_plane_lifecycle() {
    let (mut producers, consumers) = create_event_bus_with_capacity(2, 64);
    let dir = tempfile::tempdir().unwrap();
    let (wal, watermark_store, shared_state, trigger_dlq, cdc_router) =
        crate::event::test_utils::event_test_deps(&dir);
    let shutdown = Arc::new(crate::control::shutdown::ShutdownWatch::new());
    let (shutdown_bus, _) = crate::control::shutdown::ShutdownBus::new(Arc::clone(&shutdown));

    let plane = EventPlane::spawn(EventPlaneConfig {
        consumers_rx: consumers,
        wal,
        watermark_store,
        shared_state,
        trigger_dlq,
        cdc_router,
        shutdown,
        shutdown_bus,
    });
    assert_eq!(plane.num_consumers(), 2);

    // Emit events on both cores.
    for i in 1..=5 {
        producers[0].emit(make_event(i));
        producers[1].emit(make_event(i));
    }

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(plane.total_events_processed(), 10);
    assert_eq!(plane.total_events_dropped(), 0);

    let agg = plane.aggregate_metrics();
    assert_eq!(agg.total_processed, 10);
}

#[tokio::test]
async fn drop_aborts_consumers() {
    let (_producers, consumers) = create_event_bus_with_capacity(1, 16);
    let dir = tempfile::tempdir().unwrap();
    let (wal, watermark_store, shared_state, trigger_dlq, cdc_router) =
        crate::event::test_utils::event_test_deps(&dir);
    let shutdown = Arc::new(crate::control::shutdown::ShutdownWatch::new());
    let (shutdown_bus, _) = crate::control::shutdown::ShutdownBus::new(Arc::clone(&shutdown));

    let plane = EventPlane::spawn(EventPlaneConfig {
        consumers_rx: consumers,
        wal,
        watermark_store,
        shared_state,
        trigger_dlq,
        cdc_router,
        shutdown,
        shutdown_bus,
    });
    drop(plane); // Should not panic.
}
