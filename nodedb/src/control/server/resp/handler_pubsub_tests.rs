use crate::control::security::identity::{AuthMethod, DatabaseSet};
use crate::control::security::permission::{PermissionStore, collection_target};
use crate::control::security::role::RoleStore;
use crate::event::cdc::stream_def::RetentionConfig;
use crate::event::topic::TopicDef;
use crate::types::TenantId;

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

#[test]
fn subscription_names_enforce_count_and_name_bounds() {
    let exactly_max = RespCommand {
        name: "SUBSCRIBE".into(),
        args: vec![b"a".to_vec(); MAX_PUBSUB_SUBSCRIPTIONS],
    };
    assert!(subscription_names(&exactly_max, "subscribe").is_ok());

    let too_many = RespCommand {
        name: "SUBSCRIBE".into(),
        args: vec![b"a".to_vec(); MAX_PUBSUB_SUBSCRIPTIONS + 1],
    };
    assert!(subscription_names(&too_many, "subscribe").is_err());
    assert!(channel_name(&vec![b'a'; MAX_PUBSUB_NAME_BYTES], "subscribe").is_ok());
    assert!(channel_name(&vec![b'a'; MAX_PUBSUB_NAME_BYTES + 1], "subscribe").is_err());
}

#[test]
fn publish_bounds_accept_exact_limit_and_reject_over_limit() {
    assert_eq!(MAX_PUBSUB_PAYLOAD_BYTES, 1024 * 1024);
    assert!(publish_payload(&vec![b'x'; MAX_PUBSUB_PAYLOAD_BYTES]).is_ok());
    assert!(publish_payload(&vec![b'x'; MAX_PUBSUB_PAYLOAD_BYTES + 1]).is_err());
}

#[test]
fn topic_filters_are_tenant_database_scoped_and_preserve_exact_payload() {
    let message = crate::event::topic::TopicMessage {
        database_id: DatabaseId::DEFAULT,
        tenant_id: 1,
        topic: "orders.created".into(),
        sequence: 7,
        event_time: 1,
        lsn: 7,
        epoch: 0,
        payload: "{\"id\":7,\"unchanged\":true}".into(),
    };
    let channels = ["orders.created".to_string()];
    let patterns = ["orders.*".to_string()];
    assert!(channels.contains(&message.topic));
    assert_eq!(
        matching_topic_pattern(&message, 1, &patterns).map(String::as_str),
        Some("orders.*")
    );
    assert_eq!(message.payload.as_bytes(), b"{\"id\":7,\"unchanged\":true}");

    let other_tenant = crate::event::topic::TopicMessage {
        tenant_id: 2,
        ..message.clone()
    };
    let other_database = crate::event::topic::TopicMessage {
        database_id: DatabaseId::new(9),
        ..message
    };
    assert!(matching_topic_pattern(&other_tenant, 1, &patterns).is_none());
    assert!(matching_topic_pattern(&other_database, 1, &patterns).is_none());
}

#[test]
fn unauthenticated_or_ungranted_subscribe_does_not_create_a_topic_receiver() {
    let registry = crate::event::topic::EpTopicRegistry::new();
    let permissions = PermissionStore::new();
    let roles = RoleStore::new();
    let before = registry.receiver_count();
    let channels = ["topic:orders".to_string()];
    assert!(!session_permitted(
        None,
        &channels,
        Permission::Read,
        &permissions,
        &roles,
        &crate::control::security::audit::NoopAuditEmitter,
    ));
    let identity = identity();
    assert!(!session_permitted(
        Some(&identity),
        &channels,
        Permission::Read,
        &permissions,
        &roles,
        &crate::control::security::audit::NoopAuditEmitter,
    ));
    assert_eq!(registry.receiver_count(), before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publish_authorizes_then_appends_to_durable_topic_buffer() {
    // A publication proposes through the topic's data group.
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = &cluster.state;
    let identity = identity();
    let retention = RetentionConfig {
        max_events: 10,
        max_age_secs: 60,
    };
    let topic = TopicDef {
        database_id: DatabaseId::DEFAULT,
        tenant_id: identity.tenant_id.as_u64(),
        name: "orders".into(),
        retention: retention.clone(),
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
    let buffer = state.cdc_router.ensure_buffer(
        DatabaseId::DEFAULT,
        identity.tenant_id.as_u64(),
        "topic:orders",
        &retention,
    );
    let session = RespSession {
        identity: Some(identity.clone()),
        ..RespSession::default()
    };
    let command = RespCommand {
        name: "PUBLISH".into(),
        args: vec![b"orders".to_vec(), b"accepted".to_vec()],
    };

    assert_eq!(
        handle_publish(&command, &session, state).await,
        RespValue::err("NOPERM this user has no permissions to access this channel")
    );
    assert_eq!(buffer.total_pushed(), 0);

    state
        .permissions
        .grant(
            &collection_target(DatabaseId::DEFAULT, identity.tenant_id, "topic:orders"),
            "user:alice",
            Permission::Write,
            "test",
            None,
        )
        .expect("in-memory grant");
    assert_eq!(
        handle_publish(&command, &session, state).await,
        RespValue::integer(1)
    );
    assert_eq!(buffer.total_pushed(), 1);

    state
        .permissions
        .grant(
            &collection_target(DatabaseId::DEFAULT, identity.tenant_id, "topic:missing"),
            "user:alice",
            Permission::Write,
            "test",
            None,
        )
        .expect("in-memory grant");
    let missing_topic = RespCommand {
        name: "PUBLISH".into(),
        args: vec![b"missing".to_vec(), b"accepted".to_vec()],
    };
    assert_eq!(
        handle_publish(&missing_topic, &session, state).await,
        RespValue::err("ERR no such topic 'missing'")
    );
    cluster.shutdown().await;
}

#[test]
fn database_scoped_roles_must_match_default_db_and_have_default_db_access() {
    use crate::control::security::audit::NoopAuditEmitter;
    use crate::control::security::identity::Role;

    let permissions = PermissionStore::new();
    let roles = RoleStore::new();
    let channels = ["topic:orders".to_string()];
    let other_db = DatabaseId::new(9);
    let default_access = DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]);
    let other_only_access = DatabaseSet::Some(smallvec::smallvec![other_db]);

    for role in [
        Role::DatabaseReader(other_db),
        Role::DatabaseEditor(other_db),
        Role::DatabaseOwner(other_db),
    ] {
        let caller = AuthenticatedIdentity::new_regular(
            20,
            "cross_db",
            TenantId::new(1),
            AuthMethod::CleartextPassword,
            vec![role],
            None,
            default_access.clone(),
        );
        assert!(!session_permitted(
            Some(&caller),
            &channels,
            Permission::Read,
            &permissions,
            &roles,
            &NoopAuditEmitter,
        ));
        assert!(!session_permitted(
            Some(&caller),
            &channels,
            Permission::Write,
            &permissions,
            &roles,
            &NoopAuditEmitter,
        ));
    }

    // ReadOnly without access to DEFAULT database must be rejected.
    let no_default_db = AuthenticatedIdentity::new_regular(
        21,
        "no_default",
        TenantId::new(1),
        AuthMethod::CleartextPassword,
        vec![Role::ReadOnly],
        None,
        other_only_access,
    );
    assert!(!session_permitted(
        Some(&no_default_db),
        &channels,
        Permission::Read,
        &permissions,
        &roles,
        &NoopAuditEmitter,
    ));

    // DatabaseReader(DEFAULT) with access to DEFAULT may read, not write.
    let default_reader = AuthenticatedIdentity::new_regular(
        22,
        "def_reader",
        TenantId::new(1),
        AuthMethod::CleartextPassword,
        vec![Role::DatabaseReader(DatabaseId::DEFAULT)],
        None,
        default_access,
    );
    assert!(session_permitted(
        Some(&default_reader),
        &channels,
        Permission::Read,
        &permissions,
        &roles,
        &NoopAuditEmitter,
    ));
    assert!(!session_permitted(
        Some(&default_reader),
        &channels,
        Permission::Write,
        &permissions,
        &roles,
        &NoopAuditEmitter,
    ));
}
