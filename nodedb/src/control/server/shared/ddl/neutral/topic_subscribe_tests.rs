use std::sync::Arc;

use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, DatabaseSet};
use crate::control::security::permission::collection_target;
use crate::event::cdc::stream_def::RetentionConfig;
use crate::event::topic::TopicDef;
use crate::types::TenantId;
use crate::wal::WalManager;

use super::*;

fn identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        7,
        "alice",
        TenantId::new(1),
        AuthMethod::CleartextPassword,
        Vec::new(),
        None,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    )
}

#[tokio::test]
async fn since_uses_durable_topic_backlog_without_creating_a_receiver() {
    let directory = tempfile::tempdir().expect("temporary test directory");
    let wal_directory = directory.path().join("wal");
    std::fs::create_dir_all(&wal_directory).expect("create WAL directory");
    let wal = Arc::new(WalManager::open_for_testing(&wal_directory).expect("test WAL"));
    let (dispatcher, _) = Dispatcher::new(1, 16);
    let state = SharedState::new(dispatcher, wal).expect("test shared state");
    let identity = identity();
    let topic = TopicDef {
        database_id: DatabaseId::DEFAULT,
        tenant_id: identity.tenant_id.as_u64(),
        name: "orders".into(),
        retention: RetentionConfig::default(),
        owner: identity.username.clone(),
        created_at: 0,
        last_sequence: 0,
        last_lsn: 0,
        last_epoch: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };
    state
        .credentials
        .catalog()
        .put_ep_topic(&topic)
        .expect("persist topic");
    state.ep_topic_registry.register(topic);
    state
        .credentials
        .catalog()
        .append_replicated_topic_message(
            (DatabaseId::DEFAULT, identity.tenant_id.as_u64(), "orders"),
            "exact durable payload",
            u64::MAX,
            (0, 1),
            None,
        )
        .expect("persist message")
        .expect("the entry appends");
    state
        .permissions
        .grant(
            &collection_target(DatabaseId::DEFAULT, identity.tenant_id, "topic:orders"),
            "user:alice",
            Permission::Read,
            "test",
            None,
        )
        .expect("grant read");

    let result = subscribe_to(
        &state,
        &identity,
        DatabaseId::DEFAULT,
        &["SUBSCRIBE", "TO", "orders", "SINCE", "1"],
    )
    .expect("subscribe metadata");
    let DdlResult::Rows(rows) = &result[0] else {
        panic!("expected rows");
    };
    assert_eq!(
        rows.rows[0]["backlog"],
        nodedb_types::Value::String("1".into())
    );
    assert_eq!(state.ep_topic_registry.receiver_count(), 0);
}

#[test]
fn options_read_a_group_and_a_sequence_in_either_order() {
    let read = |words: &[&str]| subscribe_options(words).expect("valid options");
    assert_eq!(read(&[]), (None, 0));
    assert_eq!(read(&["SINCE", "7;"]), (None, 7));
    assert_eq!(read(&["group", "Readers"]), (Some("readers".into()), 0));
    assert_eq!(
        read(&["SINCE", "7", "GROUP", "readers"]),
        (Some("readers".into()), 7)
    );
}

#[test]
fn an_option_the_statement_does_not_understand_is_refused() {
    let cases: &[(&[&str], &str)] = &[
        (&["SINCE", "'x'"], "22023"),
        (&["SINCE", "-1"], "22023"),
        (&["SINCE"], "42601"),
        (&["GROUP"], "42601"),
        (&["FROM", "7"], "42601"),
        (&["SINCE", "7", "SINCE", "8"], "42601"),
        (&["SINCE", "7", "extra"], "42601"),
    ];
    for (words, sqlstate) in cases {
        let error = subscribe_options(words).expect_err("a bad option is refused");
        assert_eq!(&error.sqlstate, sqlstate, "{words:?}: {}", error.message);
    }
}
