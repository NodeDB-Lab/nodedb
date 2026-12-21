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
#[path = "sink_gate_tests.rs"]
mod tests;
