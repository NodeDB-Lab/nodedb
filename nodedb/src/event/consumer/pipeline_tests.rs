use std::sync::Arc;

use super::event_actions_required;
use crate::event::types::{EventSource, RowId, WriteEvent, WriteOp};
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};

fn event(op: WriteOp) -> WriteEvent {
    WriteEvent {
        sequence: 1,
        collection: Arc::from("events"),
        op,
        row_id: RowId::row(nodedb_types::RowIdentity::from_user_key("row-1")),
        lsn: Lsn::new(1),
        record: None,
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        source: EventSource::User,
        new_value: None,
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

#[test]
fn every_data_event_runs_its_actions() {
    assert!(event_actions_required(&event(WriteOp::Insert)));
    assert!(event_actions_required(&event(WriteOp::BulkDelete {
        count: 2
    })));
    assert!(!event_actions_required(&event(WriteOp::Heartbeat)));
}

#[tokio::test]
async fn an_event_with_an_unrendered_image_is_dead_lettered() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_wal, _watermarks, shared_state, _dlq, cdc_router) =
        crate::event::test_utils::event_test_deps(&dir);
    let mut faulted = event(WriteOp::Update);
    faulted.lsn = Lsn::new(9);
    faulted.new_value = Some(Arc::from(&[0x80u8][..]));
    faulted.image_fault = Some(crate::event::image_fault::ImageFault::Old);
    let mut guard = super::super::delivery::DeliveryGuard::new(Lsn::new(0));

    let delivered = super::deliver_events(
        0,
        std::slice::from_ref(&faulted),
        &mut guard,
        &shared_state,
        &cdc_router,
    )
    .await;

    assert_eq!(delivered, 1);
    let audit = shared_state.audit.lock().expect("read audit log");
    let entry = audit
        .all()
        .iter()
        .find(|entry| entry.detail.contains("event dead-lettered"))
        .expect("the dead-lettered event is audited");
    assert!(
        entry
            .detail
            .contains("old image of row 'row-1' in 'events' at LSN 9")
    );
    assert!(
        cdc_router.stream_buffers().is_empty(),
        "no change stream receives the write"
    );
}

#[test]
fn an_edge_write_runs_no_row_actions() {
    let mut edge = event(WriteOp::Insert);
    edge.row_id = RowId::edge(
        crate::event::types::EdgeEndpoints {
            src: "a",
            src_surrogate: nodedb_types::Surrogate::new(1),
            dst: "b",
            dst_surrogate: nodedb_types::Surrogate::new(2),
        },
        "knows",
    );
    assert!(!event_actions_required(&edge));
}
