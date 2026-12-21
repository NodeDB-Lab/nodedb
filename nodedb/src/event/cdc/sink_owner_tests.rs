use super::*;

/// Installing a stream registers the group of each sink it configures,
/// and only those, so its replicated offset commits apply on this node.
#[test]
fn a_stream_registers_the_group_of_each_sink_it_configures() {
    use crate::event::cdc::stream_def::{
        CompactionConfig, LateDataPolicy, OpFilter, RetentionConfig, StreamFormat,
    };
    let def = ChangeStreamDef {
        database_id: DatabaseId::DEFAULT,
        tenant_id: 1,
        name: "orders_feed".into(),
        collection: "orders".into(),
        op_filter: OpFilter::all(),
        format: StreamFormat::Json,
        retention: RetentionConfig::default(),
        compaction: CompactionConfig::default(),
        webhook: crate::event::webhook::WebhookConfig::default(),
        late_data: LateDataPolicy::default(),
        kafka: crate::event::kafka::KafkaDeliveryConfig {
            enabled: true,
            ..Default::default()
        },
        owner: "admin".into(),
        created_at: 0,
        subscriber_roles: Vec::new(),
        modification_hlc: nodedb_types::Hlc::ZERO,
    };
    let groups = GroupRegistry::new();
    register_sink_groups(&groups, &def);
    let kafka = groups
        .get(
            DatabaseId::DEFAULT,
            1,
            "orders_feed",
            &kafka_group("orders_feed"),
        )
        .expect("the Kafka sink group");
    assert_eq!(kafka.modification_hlc, nodedb_types::Hlc::ZERO);
    assert!(
        groups
            .get(
                DatabaseId::DEFAULT,
                1,
                "orders_feed",
                &webhook_group("orders_feed")
            )
            .is_none(),
        "a stream with no webhook registers no webhook group"
    );
}

/// A node whose Raft is not wired yet runs no sink.
#[test]
fn a_node_before_raft_wiring_runs_no_sink() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
    assert_eq!(sink_lease(&state, DatabaseId::DEFAULT, "orders_feed"), None);
}

/// A one-node cluster leads every group, so it runs the sink under the
/// owning group's lease. A fence at that lease holds, and one at another
/// term does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_owning_groups_leader_runs_the_sink_under_its_lease() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = &cluster.state;
    let group_id =
        owning_group(state, DatabaseId::DEFAULT, "orders_feed").expect("an owning group");
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    let lease = loop {
        if let Some(lease) = sink_lease(state, DatabaseId::DEFAULT, "orders_feed") {
            break lease;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the leader never took the owning group's lease"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    assert_eq!(lease.group_id, group_id);

    let fence = SinkFence {
        state,
        database_id: DatabaseId::DEFAULT,
        stream_name: "orders_feed",
        lease,
    };
    assert!(fence.holds());
    let stale = SinkFence {
        lease: SinkLease {
            group_id,
            term: lease.term + 1,
        },
        ..fence
    };
    assert!(!stale.holds(), "a fence at another term does not hold");
    cluster.shutdown().await;
}
