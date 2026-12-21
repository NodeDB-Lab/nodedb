use super::*;
use crate::event::cdc::consume::local::consume_local_with_offsets;

#[test]
fn build_consume_plan_carries_callers_exact_partition_cursor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
    let params = ConsumeParams {
        database_id: crate::types::DatabaseId::new(9),
        tenant_id: 1,
        stream_name: "orders_stream",
        group_name: "analytics",
        partition: Some(5),
        limit: 100,
    };
    state
        .offset_store
        .commit_offset(
            params.database_id,
            params.tenant_id,
            params.stream_name,
            params.group_name,
            5,
            CdcOffset::new(42, 3),
        )
        .expect("commit caller offset");

    assert_eq!(
        build_consume_plan(&state, &params).expect("typed consume plan"),
        PhysicalPlan::ClusterEvent(ClusterEventOp::ConsumeStream {
            database_id: params.database_id,
            stream_name: params.stream_name.to_owned(),
            group_name: params.group_name.to_owned(),
            partition: Some(5),
            limit: 100,
            committed_offsets: vec![(5, 0, 42, 3)],
        })
    );
}

#[tokio::test(flavor = "current_thread")]
async fn partitionless_remote_plan_carries_all_caller_offsets() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
    let params = ConsumeParams {
        database_id: crate::types::DatabaseId::new(9),
        tenant_id: 1,
        stream_name: "orders_stream",
        group_name: "analytics",
        partition: None,
        limit: 50,
    };
    for (partition, offset) in [(2, CdcOffset::new(8, 1)), (4, CdcOffset::new(9, 2))] {
        state
            .offset_store
            .commit_offset(
                params.database_id,
                params.tenant_id,
                params.stream_name,
                params.group_name,
                partition,
                offset,
            )
            .expect("commit caller offset");
    }

    let PhysicalPlan::ClusterEvent(ClusterEventOp::ConsumeStream {
        partition,
        committed_offsets,
        ..
    }) = build_consume_plan(&state, &params).expect("partitionless plan")
    else {
        panic!("expected cluster CDC consume plan");
    };
    assert_eq!(partition, None);
    assert_eq!(committed_offsets, vec![(2, 0, 8, 1), (4, 0, 9, 2)]);
}

#[test]
fn remote_offset_decoder_rejects_duplicate_or_oversized_partitions() {
    assert!(matches!(
        decode_remote_committed_offsets(&[(1, 0, 1, 1), (1, 0, 2, 1)]),
        Err(ConsumeError::InvalidRemoteOffsets(_))
    ));
    let oversized = vec![(0, 0, 0, 0); MAX_REMOTE_CDC_COMMITTED_OFFSETS + 1];
    assert!(matches!(
        decode_remote_committed_offsets(&oversized),
        Err(ConsumeError::InvalidRemoteOffsets(_))
    ));
}

#[tokio::test(flavor = "current_thread")]
async fn remote_consume_uses_callers_committed_cursor_after_local_commit() {
    let caller_dir = tempfile::tempdir().expect("caller tempdir");
    let remote_dir = tempfile::tempdir().expect("remote tempdir");
    let (_, _, caller, _, _) = crate::event::test_utils::event_test_deps(&caller_dir);
    let (_, _, remote, _, _) = crate::event::test_utils::event_test_deps(&remote_dir);
    let database_id = crate::types::DatabaseId::DEFAULT;
    let tenant_id = 1;
    let stream = "orders";
    let group = "analytics";
    let retention = crate::event::cdc::stream_def::RetentionConfig {
        max_events: 10,
        max_age_secs: 60,
    };
    let buffer = remote
        .cdc_router
        .ensure_buffer(database_id, tenant_id, stream, &retention);
    let event_time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    for sequence in 1..=2 {
        buffer.push(CdcEvent {
            sequence,
            partition: 3,
            collection: stream.into(),
            op: "INSERT".into(),
            row_id: format!("row-{sequence}"),
            event_time,
            lsn: 10,
            index: 10,
            epoch: 0,
            database_id,
            tenant_id,
            new_value: None,
            old_value: None,
            new_value_mp: Default::default(),
            old_value_mp: Default::default(),
            schema_version: 0,
            field_diffs: None,
            system_time_ms: None,
            valid_time_ms: None,
            source: crate::event::EventSource::User,
        });
    }
    let params = ConsumeParams {
        database_id,
        tenant_id,
        stream_name: stream,
        group_name: group,
        partition: Some(3),
        limit: 1,
    };

    let first_plan = build_consume_plan(&caller, &params).expect("first remote plan");
    let PhysicalPlan::ClusterEvent(ClusterEventOp::ConsumeStream {
        committed_offsets, ..
    }) = first_plan
    else {
        panic!("expected cluster CDC consume plan");
    };
    let first_offsets = decode_remote_committed_offsets(&committed_offsets).expect("offsets");
    let first = consume_local_with_offsets(&remote, &params, Some(&first_offsets))
        .expect("first remote consume");
    assert_eq!(first.events[0].offset_token(), "0:10:1");

    caller
        .offset_store
        .commit_offset(
            database_id,
            tenant_id,
            stream,
            group,
            3,
            CdcOffset::new(10, 1),
        )
        .expect("commit on caller only");
    let second_plan = build_consume_plan(&caller, &params).expect("second remote plan");
    let PhysicalPlan::ClusterEvent(ClusterEventOp::ConsumeStream {
        committed_offsets, ..
    }) = second_plan
    else {
        panic!("expected cluster CDC consume plan");
    };
    let second_offsets = decode_remote_committed_offsets(&committed_offsets).expect("offsets");
    let second = consume_local_with_offsets(&remote, &params, Some(&second_offsets))
        .expect("second remote consume");
    assert_eq!(second.events[0].offset_token(), "0:10:2");
    assert_eq!(
        remote
            .offset_store
            .get_offset(database_id, tenant_id, stream, group, 3),
        CdcOffset::ZERO
    );
}

/// A node whose routing is not wired refuses to place a partition read.
#[tokio::test]
async fn a_node_without_routing_refuses_to_place_a_read() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
    assert!(matches!(
        remote_partition_leader(&state, 5),
        Err(ConsumeError::NoClusterRouting)
    ));
}

/// A one-node cluster replicates every group, so it serves every
/// partition from its own buffer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_one_node_cluster_serves_every_partition_itself() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    assert_eq!(
        remote_partition_leader(&cluster.state, 5).expect("placed"),
        None
    );
    assert_eq!(other_replica(&cluster.state, 5).expect("placed"), None);
    cluster.shutdown().await;
}

#[test]
fn an_out_of_range_reply_round_trips() {
    let reply = RemoteConsumeReply::OutOfRange {
        partition_id: 6,
        available_from: CdcOffset::at(1, 88, 0),
    };
    let bytes = zerompk::to_msgpack_vec(&reply).expect("encode reply");
    match zerompk::from_msgpack::<RemoteConsumeReply>(&bytes).expect("decode reply") {
        RemoteConsumeReply::OutOfRange {
            partition_id,
            available_from,
        } => {
            assert_eq!(partition_id, 6);
            assert_eq!(available_from, CdcOffset::at(1, 88, 0));
        }
        RemoteConsumeReply::Events(_) => panic!("expected an out-of-range reply"),
    }
}
