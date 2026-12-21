use std::sync::atomic::Ordering;

use super::*;
use crate::event::cdc::CdcOffset;
use crate::event::cdc::stream_def::RetentionConfig;
use crate::event::topic::TopicDef;
use crate::event::topic::committed::event::replayed_publish_events;
use crate::event::topic::committed::event::tests::{publish, scope};
use crate::wal::PublishPosition;

const DATABASE: DatabaseId = DatabaseId::new(1);
const TENANT: u64 = 1;
/// The change-feed partition every test message is stamped in.
const PARTITION: u32 = 4;

/// A one-node cluster with its Event Plane ledgers open, once it holds
/// the lease `PARTITION`'s messages are delivered under.
async fn node(dir: &tempfile::TempDir) -> crate::control::cluster::test_one_node::OneNodeCluster {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let watermarks =
        crate::event::watermark::WatermarkStore::open(dir.path()).expect("open watermarks");
    crate::event::sink_ledger::load_sink_state(&cluster.state, &cluster.state.wal, &watermarks, 1)
        .expect("open the sink ledgers");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while delivery_lease(&cluster.state, PARTITION).is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the leader never took the partition group's lease"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    cluster
}

/// `message` stamped at `index` of `PARTITION`, as its record's apply
/// stamps it.
fn stamped(mut message: RedoPublish, index: u64) -> RedoPublish {
    message.position = Some(PublishPosition {
        partition: PARTITION,
        epoch: 0,
        index,
    });
    message
}

/// Create `name` in this node's catalog and registry, as the metadata
/// apply of its creation does.
fn create_topic(state: &SharedState, name: &str) {
    let definition = TopicDef {
        database_id: DATABASE,
        tenant_id: TENANT,
        name: name.into(),
        retention: RetentionConfig::default(),
        owner: "test".into(),
        created_at: 0,
        last_sequence: 0,
        last_lsn: 0,
        last_epoch: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };
    state
        .credentials
        .catalog()
        .put_ep_topic(&definition)
        .expect("persist topic");
    state.ep_topic_registry.register(definition);
}

/// The publish event that carries `message` as its record's first.
fn event_of(message: &RedoPublish) -> WriteEvent {
    let mut sequence = 0;
    replayed_publish_events(std::slice::from_ref(message), &scope(), &mut sequence).remove(0)
}

/// The messages this node holds for delivery.
fn held(state: &SharedState) -> usize {
    let ledger = ledger(state).expect("the publish ledger is open");
    ledger
        .partitions()
        .expect("partitions")
        .into_iter()
        .map(|partition| {
            ledger
                .held_after(partition, CdcOffset::ZERO, 100)
                .expect("held")
                .len()
        })
        .sum()
}

fn payloads(state: &SharedState, topic: &str) -> Vec<String> {
    state
        .credentials
        .catalog()
        .load_ep_topic_messages(DATABASE, TENANT, topic)
        .expect("read topic")
        .into_iter()
        .map(|message| message.payload)
        .collect()
}

fn dropped(state: &SharedState) -> u64 {
    state
        .system_metrics
        .as_ref()
        .expect("system metrics")
        .committed_publishes_dropped
        .load(Ordering::Relaxed)
}

/// A message is named by the position its record's apply stamped on it.
/// A position ledger that no longer holds the record's entry changes
/// nothing: the message is held and delivered, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_whose_ledger_entry_is_gone_is_held_and_delivered() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cluster = node(&dir).await;
    let state = &cluster.state;
    create_topic(state, "feed");
    let message = stamped(publish("feed", "a"), 77);
    let event = event_of(&message);
    // The node positions by replicated position, and its ledger holds no
    // entry for the record: the entry was evicted.
    state.cdc_router.positions().mark_replicated();
    assert!(
        state
            .cdc_router
            .positions()
            .get(event.lsn.as_u64())
            .is_none()
    );

    hold_committed_publish(&event, state).await;
    assert_eq!(held(state), 1, "the message is held without a ledger entry");
    deliver_held_publishes(state).await;
    assert_eq!(payloads(state, "feed"), vec!["a".to_string()]);

    // WAL catch-up after a crash holds and delivers the same event again.
    hold_committed_publish(&event, state).await;
    deliver_held_publishes(state).await;
    assert_eq!(
        payloads(state, "feed"),
        vec!["a".to_string()],
        "the topic appends the message once"
    );
    cluster.shutdown().await;
}

/// A message no apply stamped has no origin, so it is never held.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unstamped_message_is_not_held() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cluster = node(&dir).await;
    let state = &cluster.state;
    create_topic(state, "feed");
    hold_committed_publish(&event_of(&publish("feed", "a")), state).await;
    assert_eq!(held(state), 0);
    cluster.shutdown().await;
}

/// The topic was created on another node, and this node's metadata apply
/// lags behind the publisher's. The message waits for the catalog to
/// reach the publisher's floor, then is delivered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_topic_this_node_does_not_know_yet_is_waited_for() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cluster = node(&dir).await;
    let state = &cluster.state;
    let floor = state.applied_index_watcher(METADATA_GROUP_ID).current() + 1_000;
    let mut message = stamped(publish("late_feed", "a"), 78);
    message.metadata_floor = floor;
    hold_committed_publish(&event_of(&message), state).await;

    for _ in 0..3 {
        assert_eq!(deliver_held_publishes(state).await, 0);
    }
    assert_eq!(held(state), 1, "the message waits, held");
    assert_eq!(dropped(state), 0, "a lagging catalog drops nothing");

    // The metadata apply catches up: the topic's creation, then the
    // publisher's floor.
    create_topic(state, "late_feed");
    state.applied_index_watcher(METADATA_GROUP_ID).bump(floor);
    deliver_held_publishes(state).await;
    assert_eq!(payloads(state, "late_feed"), vec!["a".to_string()]);
    assert_eq!(dropped(state), 0);
    cluster.shutdown().await;
}

/// A topic still unknown once the catalog reached the publisher's floor
/// was dropped: the message is counted and not delivered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_topic_unknown_at_the_floor_counts_as_dropped() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cluster = node(&dir).await;
    let state = &cluster.state;
    let mut message = stamped(publish("gone_feed", "a"), 79);
    message.metadata_floor = state.applied_index_watcher(METADATA_GROUP_ID).current();
    hold_committed_publish(&event_of(&message), state).await;

    deliver_held_publishes(state).await;
    assert_eq!(dropped(state), 1);
    assert!(payloads(state, "gone_feed").is_empty());
    cluster.shutdown().await;
}
