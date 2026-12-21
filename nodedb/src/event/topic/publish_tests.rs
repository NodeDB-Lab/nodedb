use super::{PublishError, propose_error, publish_to_topic};
use crate::event::cdc::stream_def::RetentionConfig;
use crate::event::topic::TopicDef;
use crate::types::DatabaseId;

/// A leader gate's refusal arrives by public code, and keeps its class.
#[test]
fn a_remote_refusal_keeps_its_class() {
    let error = crate::Error::RemoteTyped {
        code: nodedb_types::error::ErrorCode::MIRROR_READ_ONLY,
        message: "database 'm' is a read-only mirror".into(),
    };
    let PublishError::Refused(refusal) = propose_error(error, "events") else {
        panic!("a classified error stays typed");
    };
    assert_eq!(
        crate::control::server::pgwire::types::error_to_sqlstate(&refusal).1,
        nodedb_types::error::sqlstate::READ_ONLY_SQL_TRANSACTION
    );
}

#[test]
fn an_unclassified_failure_is_a_persistence_error() {
    let error = crate::Error::Internal {
        detail: "raft loop stopped".into(),
    };
    assert!(matches!(
        propose_error(error, "events"),
        PublishError::Persistence(_)
    ));
}

/// A topic the registry does not hold refuses the publication before
/// anything is proposed.
#[tokio::test]
async fn an_unregistered_topic_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
    let error = publish_to_topic(&state, DatabaseId::new(7), 11, "missing", "{}")
        .await
        .expect_err("an unregistered topic is refused");
    assert!(matches!(error, super::PublishError::TopicNotFound(_)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_commits_align_catalog_buffer_and_live_bus() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = &cluster.state;
    let database_id = DatabaseId::new(7);
    let tenant_id = 11;
    let topic_name = "events";
    let definition = TopicDef {
        database_id,
        tenant_id,
        name: topic_name.into(),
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
    let mut live = state
        .ep_topic_registry
        .subscribe(database_id, tenant_id, topic_name)
        .expect("live receiver");

    let payloads: Vec<String> = (0..8)
        .map(|number| format!("{{\"number\":{number}}}"))
        .collect();
    let publishes = payloads
        .iter()
        .map(|payload| publish_to_topic(state, database_id, tenant_id, topic_name, payload));
    let sequences = futures::future::join_all(publishes)
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .expect("publish");
    assert_eq!(sequences.len(), 8);

    let catalog_messages = state
        .credentials
        .catalog()
        .load_ep_topic_messages(database_id, tenant_id, topic_name)
        .expect("catalog messages");
    let buffer_messages = state
        .cdc_router
        .get_buffer(database_id, tenant_id, "topic:events")
        .expect("topic buffer")
        .read_from(crate::event::cdc::CdcOffset::ZERO, 16);
    let mut live_messages = Vec::new();
    for _ in 0..8 {
        live_messages.push(live.recv().await.expect("live message"));
    }

    let expected: Vec<u64> = (1..=8).collect();
    assert_eq!(
        catalog_messages
            .iter()
            .map(|message| message.sequence)
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(
        buffer_messages
            .iter()
            .map(|message| message.sequence)
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(
        live_messages
            .iter()
            .map(|message| message.sequence)
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(
        live_messages
            .iter()
            .map(|message| &message.payload)
            .collect::<Vec<_>>(),
        catalog_messages
            .iter()
            .map(|message| &message.payload)
            .collect::<Vec<_>>()
    );
    cluster.shutdown().await;
}
