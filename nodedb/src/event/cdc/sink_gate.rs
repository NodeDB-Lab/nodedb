// SPDX-License-Identifier: BUSL-1.1

//! Delivery-time authorization and policy gate for external CDC sinks (webhook
//! and Kafka).
//!
//! Change streams push committed row payloads to external endpoints without a
//! live reader session, so each event must re-verify right before delivery:
//!
//! 1. The stream creator (`def.owner`) still exists, is active, is not
//!    blacklisted/suspended, and still holds `Permission::Read` on
//!    `event.collection` in `event.database_id`.
//! 2. No enabled, non-vacuous read RLS policy now applies to `event.collection`.
//! 3. No permission tree now governs `event.collection`.
//! 4. No redaction rule affecting `def.subscriber_roles` (or any role when
//!    empty) covers the collection's primary-key column, since CDC envelopes
//!    carry `row_id` unmasked.
//!
//! Disallowed events are dropped (incrementing `cdc_sink_events_withheld` and
//! emitting a rate-limited warning) so the consumer group cursor advances past
//! them without retrying forever.

use nodedb_types::QualifiedCollection;

use crate::control::security::audit::NoopAuditEmitter;
use crate::control::security::auth_context::AuthStatus;
use crate::control::security::auth_fence::view::apply_committed_tree_defs;
use crate::control::security::auth_lease::lease_status;
use crate::control::security::blacklist::store::user_entry_id;
use crate::control::security::identity::{AuthMethod, Permission};
use crate::control::security::permission_tree::TreeKey;
use crate::control::security::rls::PolicyType;
use crate::control::security::session_identity::stored_user_identity;
use crate::control::server::shared::authorization::authorize_collection;
use crate::control::server::shared::ddl::neutral::change_read_gate::collection_primary_key_columns;
use crate::control::state::SharedState;
use crate::event::cdc::event::CdcEvent;
use crate::event::cdc::redaction_warn::{self, WithheldReason};
use crate::event::cdc::stream_def::ChangeStreamDef;

/// Check whether `event` may be delivered to an external sink configured by
/// `def`. Returns `false` when the creator, RLS, permission-tree, or primary-key
/// redaction check refuses delivery.
///
/// Any `permission_cache` read guard is acquired inside a local scope and
/// dropped before returning so sink loops never hold guards across `.await`.
pub async fn allow_sink_delivery(
    state: &SharedState,
    def: &ChangeStreamDef,
    event: &CdcEvent,
) -> bool {
    if !creator_still_authorized(state, def, event) {
        return false;
    }

    let qualified = QualifiedCollection::new(event.database_id, &event.collection);
    let has_read_policy = state
        .rls
        .read_policies(event.tenant_id, qualified.as_str())
        .iter()
        .any(|policy| {
            policy.enabled
                && policy.compiled_predicate.is_some()
                && matches!(policy.policy_type, PolicyType::Read | PolicyType::All)
        });
    if has_read_policy {
        record_withheld(
            state,
            event,
            &def.name,
            WithheldReason::SinkPolicyDenied,
            "an enabled read RLS policy now governs this collection",
        );
        return false;
    }

    apply_committed_tree_defs(state).await;
    if !lease_status(state, std::time::Instant::now()).admits_planning() {
        record_withheld(
            state,
            event,
            &def.name,
            WithheldReason::SinkPolicyDenied,
            "authorization lease is invalid, cannot confirm permission-tree state",
        );
        return false;
    }
    let has_permission_tree = {
        let cache = state.permission_cache.read().await;
        let key = TreeKey::new(event.database_id, event.tenant_id, &event.collection);
        cache.tree_defs_using_graph(&key)
    };
    if has_permission_tree {
        record_withheld(
            state,
            event,
            &def.name,
            WithheldReason::SinkPolicyDenied,
            "a permission tree now governs this collection",
        );
        return false;
    }

    let pk_cols = match collection_primary_key_columns(
        state.credentials.catalog(),
        event.database_id,
        event.tenant_id,
        &event.collection,
    ) {
        Ok(pk_cols) => pk_cols,
        Err(_) => {
            record_withheld(
                state,
                event,
                &def.name,
                WithheldReason::SinkPolicyDenied,
                "the collection's primary-key columns cannot be read",
            );
            return false;
        }
    };
    let pk_redacted = if def.subscriber_roles.is_empty() {
        pk_cols.iter().any(|pk| {
            state.redaction.has_rule_for_field_any_role(
                event.tenant_id,
                Some(qualified.as_str()),
                pk,
            )
        })
    } else {
        pk_cols.iter().any(|pk| {
            state.redaction.has_rule_for_field(
                event.tenant_id,
                qualified.as_str(),
                &def.subscriber_roles,
                pk,
            )
        })
    };
    if pk_redacted {
        record_withheld(
            state,
            event,
            &def.name,
            WithheldReason::SinkPrimaryKeyRedacted,
            "a redaction rule covers this collection's primary-key column",
        );
        return false;
    }

    true
}

fn creator_still_authorized(state: &SharedState, def: &ChangeStreamDef, event: &CdcEvent) -> bool {
    let Some(user) = state.credentials.get_user(&def.owner) else {
        record_withheld(
            state,
            event,
            &def.name,
            WithheldReason::SinkCreatorDenied,
            "stream owner no longer exists or is inactive",
        );
        return false;
    };

    let entry_id = user_entry_id(user.user_id, &user.username);
    let scoped_key = crate::control::security::jit::auth_user::namespaced_auth_user_key(
        user.tenant_id.as_u64(),
        crate::control::security::jit::auth_user::LOCAL_PROVIDER,
        &entry_id,
    );
    if state.blacklist.check_user(&entry_id).is_some()
        || state.blacklist.check_user(&scoped_key).is_some()
        || state
            .auth_users
            .get_status(&scoped_key)
            .is_some_and(AuthStatus::is_blocked)
        || state
            .orgs
            .orgs_for_user(&entry_id)
            .iter()
            .any(|org| !state.orgs.is_active(org))
    {
        record_withheld(
            state,
            event,
            &def.name,
            WithheldReason::SinkCreatorDenied,
            "stream owner account is blacklisted or suspended",
        );
        return false;
    }

    let Some(creator_identity) = stored_user_identity(state, &def.owner, AuthMethod::Trust) else {
        record_withheld(
            state,
            event,
            &def.name,
            WithheldReason::SinkCreatorDenied,
            "stream owner identity could not be resolved",
        );
        return false;
    };
    if !creator_identity.is_superuser && creator_identity.tenant_id.as_u64() != event.tenant_id {
        record_withheld(
            state,
            event,
            &def.name,
            WithheldReason::SinkCreatorDenied,
            "stream owner no longer belongs to the event tenant",
        );
        return false;
    }
    if authorize_collection(
        &creator_identity,
        event.database_id,
        &event.collection,
        Permission::Read,
        &state.permissions,
        &state.roles,
        &NoopAuditEmitter,
    )
    .is_err()
    {
        record_withheld(
            state,
            event,
            &def.name,
            WithheldReason::SinkCreatorDenied,
            "stream owner no longer holds Read permission on the source collection",
        );
        return false;
    }

    true
}

fn record_withheld(
    state: &SharedState,
    event: &CdcEvent,
    stream_name: &str,
    reason: WithheldReason,
    detail: &str,
) {
    if let Some(metrics) = &state.system_metrics {
        metrics.record_cdc_sink_withheld();
    }
    if redaction_warn::should_warn(event.tenant_id, &event.collection, reason) {
        tracing::warn!(
            stream = %stream_name,
            collection = %event.collection,
            tenant_id = event.tenant_id,
            row_id = %event.row_id,
            offset = %event.offset_token(),
            reason = detail,
            "CDC sink event withheld by delivery-time security gate"
        );
    }
}

#[cfg(test)]
mod tests {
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

    fn setup_state_with_owner(
        owner: &str,
        roles: Vec<Role>,
    ) -> (tempfile::TempDir, Arc<SharedState>) {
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
}
