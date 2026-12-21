use super::*;
use crate::event::cdc::event::CdcEvent;

fn publish(index: u64, sequence: u64, row_id: &str) -> CdcEvent {
    CdcEvent {
        sequence,
        partition: 0,
        collection: "topic:orders".into(),
        op: "PUBLISH".into(),
        row_id: row_id.into(),
        event_time: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64,
        lsn: index,
        index,
        epoch: 0,
        database_id: crate::types::DatabaseId::DEFAULT,
        tenant_id: 1,
        new_value: None,
        old_value: None,
        new_value_mp: Default::default(),
        old_value_mp: Default::default(),
        schema_version: 0,
        field_diffs: None,
        system_time_ms: None,
        valid_time_ms: None,
        source: crate::event::EventSource::User,
    }
}

/// A consume places its partition read through the routing table, so it
/// runs on a one-node cluster, which replicates every partition.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn topic_consume_commit_then_consume_uses_one_canonical_identity() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = &cluster.state;
    let database_id = crate::types::DatabaseId::DEFAULT;
    let tenant_id = 1;
    let topic = "orders";
    let stream = "topic:orders";
    let group = "analytics";
    let retention = crate::event::cdc::stream_def::RetentionConfig {
        max_events: 10,
        max_age_secs: 60,
    };
    state
        .ep_topic_registry
        .register(crate::event::topic::TopicDef {
            database_id,
            tenant_id,
            name: topic.into(),
            retention: retention.clone(),
            owner: "admin".into(),
            created_at: 0,
            last_sequence: 0,
            last_lsn: 0,
            last_epoch: 0,
            modification_hlc: nodedb_types::Hlc::ZERO,
        });
    state
        .group_registry
        .register(crate::event::cdc::consumer_group::ConsumerGroupDef {
            database_id,
            tenant_id,
            name: group.into(),
            stream_name: stream.into(),
            owner: "admin".into(),
            created_at: 0,
            modification_hlc: nodedb_types::Hlc::ZERO,
        });
    let buffer = state
        .cdc_router
        .ensure_buffer(database_id, tenant_id, stream, &retention);
    buffer.push(publish(1, 1, "msg-1"));
    buffer.push(publish(1, 2, "msg-2"));

    let params = ConsumeParams {
        database_id,
        tenant_id,
        stream_name: topic,
        group_name: group,
        partition: Some(0),
        limit: 1,
    };
    let first = consume_stream(state, &params).await.expect("first consume");
    assert_eq!(first.events.len(), 1);
    assert_eq!(first.events[0].offset_token(), "0:1:1");
    state
        .offset_store
        .commit_offset(
            database_id,
            tenant_id,
            stream,
            group,
            0,
            CdcOffset::new(1, 1),
        )
        .expect("commit canonical offset");
    let second = consume_stream(state, &params)
        .await
        .expect("second consume");
    assert_eq!(second.events.len(), 1);
    assert_eq!(second.events[0].offset_token(), "0:1:2");
    cluster.shutdown().await;
}

/// A node that joined partition 0 from a snapshot holds its events from
/// index 101. A cursor below that is refused with the floor, never served
/// with the gap skipped. A cursor that acknowledged every write below the
/// floor reads normally.
#[tokio::test(flavor = "current_thread")]
async fn a_cursor_below_the_install_floor_is_refused_with_the_floor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
    let database_id = crate::types::DatabaseId::DEFAULT;
    let stream = "orders_stream";
    let retention = crate::event::cdc::stream_def::RetentionConfig {
        max_events: 10,
        max_age_secs: 60,
    };
    let buffer = state
        .cdc_router
        .ensure_buffer(database_id, 1, stream, &retention);
    buffer.push(publish(101, 2, "after-install"));
    let floor = CdcOffset::at(0, 101, 0);
    state.cdc_router.availability().raise(0, floor);
    let params = ConsumeParams {
        database_id,
        tenant_id: 1,
        stream_name: stream,
        group_name: "analytics",
        partition: Some(0),
        limit: 10,
    };

    let refused =
        consume_local_with_offsets(&state, &params, Some(&[(0, CdcOffset::whole_index(40))]));
    assert!(matches!(
        refused,
        Err(ConsumeError::OffsetOutOfRange {
            partition_id: 0,
            available_from,
        }) if available_from == floor
    ));

    let served =
        consume_local_with_offsets(&state, &params, Some(&[(0, CdcOffset::whole_index(100))]))
            .expect("a cursor at the floor misses nothing");
    assert_eq!(served.events.len(), 1);
    assert_eq!(served.events[0].row_id, "after-install");
}

#[tokio::test(flavor = "current_thread")]
async fn limited_consume_records_batch_tail_not_buffer_tail() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_cluster, _group, state_arc, _router, _stop) =
        crate::event::test_utils::event_test_deps(&dir);
    let state = state_arc.as_ref();
    let database_id = crate::types::DatabaseId::DEFAULT;
    let tenant_id = 1;
    let stream = "orders_stream";
    let group = "workers";
    let retention = crate::event::cdc::stream_def::RetentionConfig {
        max_events: 16,
        max_age_secs: 60,
    };
    state
        .stream_registry
        .register(crate::event::cdc::stream_def::ChangeStreamDef {
            database_id,
            tenant_id,
            name: stream.into(),
            collection: "orders".into(),
            op_filter: Default::default(),
            format: Default::default(),
            retention: retention.clone(),
            compaction: Default::default(),
            webhook: Default::default(),
            late_data: Default::default(),
            kafka: Default::default(),
            owner: "admin".into(),
            created_at: 0,
            subscriber_roles: Vec::new(),
            modification_hlc: nodedb_types::Hlc::ZERO,
        });
    state
        .group_registry
        .register(crate::event::cdc::consumer_group::ConsumerGroupDef {
            database_id,
            tenant_id,
            name: group.into(),
            stream_name: stream.into(),
            owner: "admin".into(),
            created_at: 0,
            modification_hlc: nodedb_types::Hlc::ZERO,
        });
    let buffer = state
        .cdc_router
        .ensure_buffer(database_id, tenant_id, stream, &retention);
    for seq in 1..=5 {
        buffer.push(publish(1, seq, &format!("row-{seq}")));
    }

    // Consume only 2 of the 5 events.
    let params = ConsumeParams {
        database_id,
        tenant_id,
        stream_name: stream,
        group_name: group,
        partition: Some(0),
        limit: 2,
    };
    let first = consume_local_with_offsets(&state_arc, &params, None).expect("first consume");
    assert_eq!(first.events.len(), 2);
    assert_eq!(
        state
            .offset_store
            .get_consumed_offsets(database_id, tenant_id, stream, group),
        vec![(0, CdcOffset::new(1, 2))]
    );

    // COMMIT OFFSETS commits only up to the consumed position (1:2), not the
    // buffer tail (1:5), leaving events 3..=5 readable on the next consume.
    let committed: Vec<crate::event::cdc::consumer_group::PartitionOffset> = state
        .offset_store
        .get_consumed_offsets(database_id, tenant_id, stream, group)
        .into_iter()
        .map(|(pid, off)| crate::event::cdc::consumer_group::PartitionOffset::new(pid, off))
        .collect();
    state
        .offset_store
        .advance_offsets(database_id, tenant_id, stream, group, &committed)
        .expect("advance_offsets");
    assert_eq!(
        state
            .offset_store
            .get_offset(database_id, tenant_id, stream, group, 0),
        CdcOffset::new(1, 2)
    );

    let rest = consume_local_with_offsets(
        &state_arc,
        &ConsumeParams {
            limit: 10,
            ..params
        },
        None,
    )
    .expect("remaining consume");
    let row_ids: Vec<&str> = rest.events.iter().map(|e| e.row_id.as_str()).collect();
    assert_eq!(row_ids, vec!["row-3", "row-4", "row-5"]);
}
