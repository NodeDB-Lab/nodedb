use super::*;
use crate::event::cdc::position::ReplicatedPosition;
use crate::event::cdc::stream_def::*;
use crate::event::types::{EventSource, RecordPosition, RowId, WriteOp};
use crate::event::watermark_tracker::WatermarkTracker;
use crate::types::{Lsn, TenantId, VShardId};

fn test_tracker() -> WatermarkTracker {
    WatermarkTracker::new()
}

/// A write of `collection` in database 7, named as storage keys it.
fn make_write_event(collection: &str, seq: u64) -> WriteEvent {
    WriteEvent {
        sequence: seq,
        collection: Arc::from(
            nodedb_types::QualifiedCollection::new(DatabaseId::new(7), collection).as_str(),
        ),
        op: WriteOp::Insert,
        row_id: RowId::row(nodedb_types::RowIdentity::from_user_key(format!(
            "row-{seq}"
        ))),
        lsn: Lsn::new(seq * 10),
        record: None,
        database_id: DatabaseId::new(7),
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        source: EventSource::User,
        new_value: Some(Arc::from(
            serde_json::to_vec(&serde_json::json!({"id": seq}))
                .unwrap()
                .as_slice(),
        )),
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

fn sample_def(name: &str, collection: &str) -> ChangeStreamDef {
    ChangeStreamDef {
        database_id: DatabaseId::new(7),
        tenant_id: 1,
        name: name.into(),
        collection: collection.into(),
        op_filter: OpFilter::all(),
        format: StreamFormat::Json,
        retention: RetentionConfig {
            max_events: 1000,
            max_age_secs: 3600,
        },
        compaction: CompactionConfig::default(),
        webhook: crate::event::webhook::WebhookConfig::default(),
        late_data: LateDataPolicy::default(),
        kafka: crate::event::kafka::KafkaDeliveryConfig::default(),
        owner: "admin".into(),
        created_at: 0,
        subscriber_roles: Vec::new(),
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

#[test]
fn routes_to_matching_stream() {
    let registry = Arc::new(StreamRegistry::new());
    registry.register(sample_def("orders_stream", "orders"));
    let router = CdcRouter::new(registry);

    let wt = test_tracker();
    router.route_event(&make_write_event("orders", 1), &wt);

    let buf = router
        .get_buffer(DatabaseId::new(7), 1, "orders_stream")
        .unwrap();
    assert_eq!(buf.len(), 1);
    let events = buf.read_from(CdcOffset::ZERO, 10);
    assert_eq!(events[0].collection, "orders");
}

/// Outside the default database a write event names its collection
/// qualified. The stream names it bare, and the routed event carries the
/// bare name. A bare event name there is not qualified for its database
/// and is not routed.
#[test]
fn a_non_default_database_event_routes_by_its_bare_name() {
    let registry = Arc::new(StreamRegistry::new());
    registry.register(sample_def("orders_stream", "orders"));
    let router = CdcRouter::new(registry);
    let wt = test_tracker();

    let mut unqualified = make_write_event("orders", 1);
    unqualified.collection = Arc::from("orders");
    router.route_event(&unqualified, &wt);
    assert!(
        router
            .get_buffer(DatabaseId::new(7), 1, "orders_stream")
            .is_none_or(|buf| buf.is_empty())
    );

    let qualified = make_write_event("orders", 2);
    assert_eq!(qualified.collection.as_ref(), "7/orders");
    router.route_event(&qualified, &wt);
    let buf = router
        .get_buffer(DatabaseId::new(7), 1, "orders_stream")
        .expect("the stream buffers the routed event");
    let events = buf.read_from(CdcOffset::ZERO, 10);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].collection, "orders");
}

#[test]
fn an_event_dates_by_the_commit_hlc_its_write_carried() {
    let registry = Arc::new(StreamRegistry::new());
    registry.register(sample_def("orders_stream", "orders"));
    let router = CdcRouter::new(registry);
    let event = make_write_event("orders", 1);
    let carried = event
        .commit_hlc
        .expect("the test event carries a commit HLC");
    // The watermark LSN the event names belongs to another record, which
    // committed at another instant.
    router
        .positions()
        .record_commit_hlc(event.lsn.as_u64(), carried - 5_000_000_000);

    router.route_event(&event, &test_tracker());

    let buf = router
        .get_buffer(DatabaseId::new(7), 1, "orders_stream")
        .unwrap();
    let events = buf.read_from(CdcOffset::ZERO, 10);
    assert_eq!(events[0].event_time, carried / NANOS_PER_MS);
}

#[test]
fn an_event_nothing_dates_is_not_routed() {
    let registry = Arc::new(StreamRegistry::new());
    registry.register(sample_def("orders_stream", "orders"));
    let router = CdcRouter::new(registry);
    let undated = WriteEvent {
        commit_hlc: None,
        ..make_write_event("orders", 1)
    };

    router.route_event(&undated, &test_tracker());

    assert!(
        router
            .get_buffer(DatabaseId::new(7), 1, "orders_stream")
            .is_none_or(|buf| buf.is_empty())
    );
}

#[test]
fn skips_unmatched_collection() {
    let registry = Arc::new(StreamRegistry::new());
    registry.register(sample_def("orders_stream", "orders"));
    let router = CdcRouter::new(registry);

    let wt = test_tracker();
    router.route_event(&make_write_event("users", 1), &wt);

    assert!(
        router
            .get_buffer(DatabaseId::new(7), 1, "orders_stream")
            .is_none()
    );
}

#[test]
fn wildcard_catches_all() {
    let registry = Arc::new(StreamRegistry::new());
    registry.register(sample_def("all_changes", "*"));
    let router = CdcRouter::new(registry);

    let wt = test_tracker();
    router.route_event(&make_write_event("orders", 1), &wt);
    router.route_event(&make_write_event("users", 2), &wt);

    let buf = router
        .get_buffer(DatabaseId::new(7), 1, "all_changes")
        .unwrap();
    assert_eq!(buf.len(), 2);
}

#[test]
fn op_filter_skips_non_matching() {
    let registry = Arc::new(StreamRegistry::new());
    let mut def = sample_def("inserts_only", "orders");
    def.op_filter = OpFilter {
        insert: true,
        update: false,
        delete: false,
    };
    registry.register(def);
    let router = CdcRouter::new(registry);

    let wt = test_tracker();
    // Insert matches.
    router.route_event(&make_write_event("orders", 1), &wt);

    // DELETE does not match.
    let delete_event = WriteEvent {
        op: WriteOp::Delete,
        ..make_write_event("orders", 2)
    };
    router.route_event(&delete_event, &wt);

    let buf = router
        .get_buffer(DatabaseId::new(7), 1, "inserts_only")
        .unwrap();
    assert_eq!(buf.len(), 1); // Only the insert.
}

#[test]
fn heartbeat_never_enters_database_scoped_stream() {
    let registry = Arc::new(StreamRegistry::new());
    registry.register(sample_def("orders_stream", "_heartbeat"));
    let router = CdcRouter::new(registry);
    let heartbeat = WriteEvent {
        op: WriteOp::Heartbeat,
        ..make_write_event("_heartbeat", 1)
    };

    router.route_event(&heartbeat, &test_tracker());
    assert!(
        router
            .get_buffer(DatabaseId::new(7), 1, "orders_stream")
            .is_none()
    );
}

#[test]
fn remove_buffer_on_drop() {
    let registry = Arc::new(StreamRegistry::new());
    registry.register(sample_def("s1", "orders"));
    let router = CdcRouter::new(registry);

    let wt = test_tracker();
    router.route_event(&make_write_event("orders", 1), &wt);
    assert!(router.get_buffer(DatabaseId::new(7), 1, "s1").is_some());

    router.remove_buffer(DatabaseId::new(7), 1, "s1");
    assert!(router.get_buffer(DatabaseId::new(7), 1, "s1").is_none());
}

fn positions(router: &CdcRouter, stream: &str) -> Vec<CdcOffset> {
    router
        .get_buffer(DatabaseId::new(7), 1, stream)
        .map(|buffer| {
            buffer
                .read_from(CdcOffset::ZERO, 16)
                .iter()
                .map(|event| event.position())
                .collect()
        })
        .unwrap_or_default()
}

/// One write whose record sits at `local_lsn` on this node.
fn write_at(local_lsn: u64, row: u64) -> WriteEvent {
    WriteEvent {
        lsn: Lsn::new(local_lsn),
        record: Some(RecordPosition::first(Lsn::new(local_lsn))),
        ..make_write_event("orders", row)
    }
}

#[test]
fn replicas_position_one_entry_alike_whatever_their_local_lsns() {
    let replica = || {
        let registry = Arc::new(StreamRegistry::new());
        registry.register(sample_def("s", "orders"));
        CdcRouter::new(registry)
    };
    let leader = replica();
    let follower = replica();
    let wt = test_tracker();
    // Raft entry 55 lands at a different local WAL LSN on each replica.
    for (router, local_lsn) in [(&leader, 100), (&follower, 7_000)] {
        router.positions().record(
            local_lsn,
            ReplicatedPosition {
                epoch: 0,
                group_id: 2,
                log_index: 55,
            },
        );
        router.route_event(&write_at(local_lsn, 1), &wt);
        router.route_event(&write_at(local_lsn, 2), &wt);
    }
    assert_eq!(
        positions(&leader, "s"),
        vec![
            CdcOffset::data_event(0, 55, 1),
            CdcOffset::data_event(0, 55, 2)
        ]
    );
    assert_eq!(positions(&leader, "s"), positions(&follower, "s"));
}

#[test]
fn a_node_without_raft_positions_by_local_wal_lsn() {
    let registry = Arc::new(StreamRegistry::new());
    registry.register(sample_def("s", "orders"));
    let router = CdcRouter::new(registry);
    router.route_event(&write_at(40, 1), &test_tracker());
    assert_eq!(
        positions(&router, "s"),
        vec![CdcOffset::data_event(0, 40, 1)]
    );
}

#[test]
fn an_unmapped_event_on_a_replica_joins_the_current_entry() {
    let registry = Arc::new(StreamRegistry::new());
    registry.register(sample_def("s", "orders"));
    let router = CdcRouter::new(registry);
    let wt = test_tracker();
    router.positions().record(
        100,
        ReplicatedPosition {
            epoch: 0,
            group_id: 2,
            log_index: 9,
        },
    );
    router.route_event(&write_at(100, 1), &wt);
    // A local LSN the ledger never recorded must not open a new index.
    router.route_event(&write_at(90_000, 2), &wt);
    assert_eq!(
        positions(&router, "s"),
        vec![
            CdcOffset::data_event(0, 9, 1),
            CdcOffset::data_event(0, 9, 2)
        ]
    );
}

#[test]
fn a_recompute_correction_is_kept_beside_its_event() {
    let registry = Arc::new(StreamRegistry::new());
    let mut def = sample_def("late", "orders");
    def.late_data = LateDataPolicy::Recompute;
    registry.register(def);
    let router = CdcRouter::new(registry);
    let wt = test_tracker();
    wt.advance(0, 1_000, 0);
    router.route_event(&make_write_event("orders", 1), &wt);
    let events = router
        .get_buffer(DatabaseId::new(7), 1, "late")
        .expect("late buffer")
        .read_from(CdcOffset::ZERO, 16);
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].op, "INSERT");
    assert_eq!(events[1].op, "RECOMPUTE");
    assert_eq!(events[1].position(), events[0].position().correction());
}

#[test]
fn an_event_at_the_watermark_is_not_late() {
    let registry = Arc::new(StreamRegistry::new());
    let mut def = sample_def("strict", "orders");
    def.late_data = LateDataPolicy::Drop;
    registry.register(def);
    let router = CdcRouter::new(registry);
    let wt = test_tracker();
    // The sibling event of the write the watermark already covers, and
    // the next write, are both on time. Only an older LSN is late.
    wt.advance(0, 10, 0);
    router.route_event(&make_write_event("orders", 1), &wt);
    router.route_event(&make_write_event("orders", 2), &wt);
    wt.advance(0, 20, 0);
    router.route_event(&make_write_event("orders", 1), &wt);
    let events = router
        .get_buffer(DatabaseId::new(7), 1, "strict")
        .expect("strict buffer")
        .read_from(CdcOffset::ZERO, 16);
    assert_eq!(events.len(), 2);
}

/// A router whose buffer, restored from the CDC ledger, holds the first
/// event of entry 12, which local record 500 applied.
fn restarted_router() -> CdcRouter {
    let registry = Arc::new(StreamRegistry::new());
    registry.register(sample_def("s", "orders"));
    let router = CdcRouter::new(registry);
    router
        .ensure_buffer(
            DatabaseId::new(7),
            1,
            "s",
            &RetentionConfig {
                max_events: 100,
                max_age_secs: 3_600,
            },
        )
        .push(CdcEvent {
            sequence: CdcOffset::data_event(0, 12, 1).sequence,
            index: 12,
            epoch: 0,
            lsn: 500,
            ..(*router_event_template()).clone()
        });
    router
}

fn entry_12_at(router: &CdcRouter, record_lsn: u64) {
    router.positions().record(
        record_lsn,
        ReplicatedPosition {
            epoch: 0,
            group_id: 2,
            log_index: 12,
        },
    );
}

#[test]
fn a_catch_up_continues_the_record_it_stopped_in() {
    let router = restarted_router();
    entry_12_at(&router, 500);
    router.route_event(&write_at(500, 2), &test_tracker());
    assert_eq!(
        positions(&router, "s"),
        vec![
            CdcOffset::data_event(0, 12, 1),
            CdcOffset::data_event(0, 12, 2)
        ]
    );
}

#[test]
fn a_reapplied_entry_duplicates_nothing() {
    let router = restarted_router();
    // Raft delivers entry 12 again after the restart, and this node
    // writes it as record 900.
    entry_12_at(&router, 900);
    router.route_event(&write_at(900, 1), &test_tracker());
    assert_eq!(
        positions(&router, "s"),
        vec![CdcOffset::data_event(0, 12, 1)]
    );
}

fn router_event_template() -> Arc<CdcEvent> {
    Arc::new(CdcEvent {
        sequence: 0,
        partition: 0,
        collection: "orders".into(),
        op: "INSERT".into(),
        row_id: "row-restored".into(),
        event_time: u64::MAX,
        lsn: 0,
        index: 0,
        epoch: 0,
        database_id: DatabaseId::new(7),
        tenant_id: 1,
        new_value: None,
        old_value: None,
        new_value_mp: Default::default(),
        old_value_mp: Default::default(),
        schema_version: 0,
        field_diffs: None,
        system_time_ms: None,
        valid_time_ms: None,
        source: EventSource::User,
    })
}
