use std::sync::Arc;
use std::sync::atomic::Ordering;

use nodedb_types::{DatabaseId, Hlc, TenantId};

use super::*;
use crate::control::security::identity::Role;
use crate::control::security::permission_tree::PermissionTreeDef;
use crate::control::security::predicate::{CompareOp, PredicateValue, RlsPredicate};
use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};
use crate::control::security::rls::RlsPolicy;
use crate::event::cdc::stream_def::{
    CompactionConfig, LateDataPolicy, OpFilter, RetentionConfig, StreamFormat,
};

fn sample_stream(owner: &str, roles: Vec<String>) -> ChangeStreamDef {
    ChangeStreamDef {
        database_id: DatabaseId::DEFAULT,
        tenant_id: 1,
        name: "sink_stream".into(),
        collection: "orders".into(),
        op_filter: OpFilter::all(),
        format: StreamFormat::Json,
        retention: RetentionConfig::default(),
        compaction: CompactionConfig::default(),
        webhook: crate::event::webhook::WebhookConfig {
            url: "https://hooks.example.com/hook".into(),
            ..Default::default()
        },
        late_data: LateDataPolicy::default(),
        kafka: crate::event::kafka::KafkaDeliveryConfig::default(),
        owner: owner.into(),
        created_at: 0,
        subscriber_roles: roles,
        modification_hlc: Hlc::ZERO,
    }
}

fn sample_event(collection: &str) -> CdcEvent {
    CdcEvent {
        sequence: 1,
        partition: 0,
        collection: collection.into(),
        op: "INSERT".into(),
        row_id: "o1".into(),
        event_time: 0,
        lsn: 10,
        index: 10,
        epoch: 0,
        database_id: DatabaseId::DEFAULT,
        tenant_id: 1,
        new_value: Some(serde_json::json!({"id": "o1", "amount": 50})),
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

fn setup_state_with_owner(owner: &str, roles: Vec<Role>) -> (tempfile::TempDir, Arc<SharedState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
    state
        .credentials
        .create_service_account(owner, TenantId::new(1), roles, vec![DatabaseId::DEFAULT])
        .expect("create service account");
    (dir, state)
}

#[tokio::test]
async fn allows_authorized_owner_when_no_policies_apply() {
    let (_dir, state) = setup_state_with_owner("sink_owner", vec![Role::ReadOnly]);
    let def = sample_stream("sink_owner", vec!["readonly".into()]);
    let event = sample_event("orders");

    assert!(allow_sink_delivery(&state, &def, &event).await);
    assert_eq!(
        state
            .system_metrics
            .as_ref()
            .map_or(0, |m| m.cdc_sink_events_withheld.load(Ordering::Relaxed)),
        0
    );
}

#[tokio::test]
async fn drops_event_when_owner_loses_read_or_is_deactivated() {
    let (_dir, state) = setup_state_with_owner("sink_owner", vec![Role::ReadOnly]);
    let def = sample_stream("sink_owner", vec!["readonly".into()]);
    let event = sample_event("orders");

    state
        .credentials
        .update_roles("sink_owner", vec![Role::Custom("ungranted".into())])
        .expect("revoke read role");
    assert!(
        !allow_sink_delivery(&state, &def, &event).await,
        "lost Read grant must withhold sink delivery"
    );
    assert_eq!(
        state
            .system_metrics
            .as_ref()
            .map_or(0, |m| m.cdc_sink_events_withheld.load(Ordering::Relaxed)),
        1
    );

    state
        .credentials
        .update_roles("sink_owner", vec![Role::ReadOnly])
        .expect("restore read role");
    assert!(allow_sink_delivery(&state, &def, &event).await);

    state
        .credentials
        .drop_user("sink_owner")
        .expect("deactivate/drop user");
    assert!(
        !allow_sink_delivery(&state, &def, &event).await,
        "dropped/deactivated owner must withhold sink delivery"
    );
    assert_eq!(
        state
            .system_metrics
            .as_ref()
            .map_or(0, |m| m.cdc_sink_events_withheld.load(Ordering::Relaxed)),
        2
    );
}

#[tokio::test]
async fn drops_event_when_read_rls_policy_is_added_after_stream_creation() {
    let (_dir, state) = setup_state_with_owner("sink_owner", vec![Role::ReadOnly]);
    let def = sample_stream("sink_owner", vec!["readonly".into()]);
    let event = sample_event("orders");

    state
        .rls
        .create_policy(RlsPolicy {
            name: "late_read_rls".into(),
            collection: "orders".into(),
            display_collection: "orders".into(),
            tenant_id: 1,
            policy_type: PolicyType::Read,
            compiled_predicate: Some(RlsPredicate::Compare {
                field: "owner".into(),
                op: CompareOp::Eq,
                value: PredicateValue::AuthRef("username".into()),
            }),
            mode: Default::default(),
            on_deny: Default::default(),
            enabled: true,
            created_by: "admin".into(),
            created_at: 0,
        })
        .expect("create read rls policy");

    assert!(
        !allow_sink_delivery(&state, &def, &event).await,
        "late read RLS policy must halt sink delivery"
    );
    assert_eq!(
        state
            .system_metrics
            .as_ref()
            .map_or(0, |m| m.cdc_sink_events_withheld.load(Ordering::Relaxed)),
        1
    );
}

#[tokio::test]
async fn drops_event_when_permission_tree_is_registered_on_source() {
    let (_dir, state) = setup_state_with_owner("sink_owner", vec![Role::ReadOnly]);
    let def = sample_stream("sink_owner", vec!["readonly".into()]);
    let event = sample_event("orders");

    {
        let mut cache = state.permission_cache.write().await;
        cache.register_tree_def(
            TreeKey::new(DatabaseId::DEFAULT, 1, "orders"),
            PermissionTreeDef {
                resource_column: "id".into(),
                graph_index: "orders_tree".into(),
                permission_table: "orders_grants".into(),
                levels: vec!["none".into(), "viewer".into()],
                read_level: "viewer".into(),
                write_level: "viewer".into(),
                delete_level: "viewer".into(),
            },
        );
    }

    assert!(
        !allow_sink_delivery(&state, &def, &event).await,
        "permission tree on source collection must halt sink delivery"
    );
    assert_eq!(
        state
            .system_metrics
            .as_ref()
            .map_or(0, |m| m.cdc_sink_events_withheld.load(Ordering::Relaxed)),
        1
    );
}

#[tokio::test]
async fn drops_event_when_primary_key_is_redacted_for_captured_roles() {
    let (_dir, state) = setup_state_with_owner("sink_owner", vec![Role::ReadOnly]);
    let def = sample_stream("sink_owner", vec!["readonly".into()]);
    let event = sample_event("orders");

    state.redaction.create_policy(RedactionPolicy {
        name: "mask_non_pk".into(),
        tenant_id: 1,
        collection: "orders".into(),
        display_collection: "orders".into(),
        for_role: "readonly".into(),
        rules: vec![RedactionRule {
            field: "amount".into(),
            mode: RedactionMode::Null,
        }],
    });
    assert!(
        allow_sink_delivery(&state, &def, &event).await,
        "non-PK redaction should redact fields rather than block sink delivery"
    );

    state.redaction.create_policy(RedactionPolicy {
        name: "mask_pk".into(),
        tenant_id: 1,
        collection: "orders".into(),
        display_collection: "orders".into(),
        for_role: "readonly".into(),
        rules: vec![RedactionRule {
            field: "id".into(),
            mode: RedactionMode::Hash,
        }],
    });
    assert!(
        !allow_sink_delivery(&state, &def, &event).await,
        "redacted primary key must withhold sink delivery"
    );
    assert_eq!(
        state
            .system_metrics
            .as_ref()
            .map_or(0, |m| m.cdc_sink_events_withheld.load(Ordering::Relaxed)),
        1
    );
}
