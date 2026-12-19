// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `LIVE SELECT * FROM <collection>` subscription setup.
//!
//! Validates syntax through `nodedb_sql::parse_live_select`, enforces
//! [`super::change_read_gate::gate_change_collection`] before registering a
//! change-stream subscriber, and preserves quoted collection case across both
//! pgwire and WebSocket RPC transports.

use crate::bridge::scan_filter::ScanFilter;
use crate::control::change_stream::{ChangeEvent, Subscription};
use crate::control::security::auth_context::AuthContext;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::rls::RlsPolicyStore;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::result::DdlError;
use super::change_read_gate;

/// Opened change-stream subscription for a `LIVE SELECT` statement.
pub struct LiveSelectSubscription {
    pub subscription: Subscription,
    pub subscription_id: u64,
    pub channel: String,
    pub collection: String,
}

/// Parse `sql`, authorize `identity` on the target collection in `database_id`,
/// and register a live change-stream subscription.
pub async fn subscribe_live_select(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<LiveSelectSubscription, DdlError> {
    let spec = nodedb_sql::parse_live_select(sql)
        .map_err(|error| DdlError::from_sql_error(error, identity.tenant_id))?;

    change_read_gate::gate_change_collection(
        state,
        identity,
        database_id,
        &spec.collection,
        "LIVE SELECT",
    )
    .await?;

    let subscription = state.change_stream.subscribe_in_database(
        Some(spec.collection.clone()),
        Some(identity.tenant_id),
        database_id,
    );
    let subscription_id = subscription.id;
    let channel = format!("live_{}", spec.collection);

    Ok(LiveSelectSubscription {
        subscription,
        subscription_id,
        channel,
        collection: spec.collection,
    })
}

/// Parse `sql`, authorize `identity` on the target collection allowing RLS read
/// policies (permission trees and redacted PKs remain refused with `0A000`),
/// and register a live change-stream subscription. Callers MUST filter every
/// emitted frame through [`live_event_passes_rls`].
pub async fn subscribe_live_select_with_rls_filter(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<LiveSelectSubscription, DdlError> {
    let spec = nodedb_sql::parse_live_select(sql)
        .map_err(|error| DdlError::from_sql_error(error, identity.tenant_id))?;

    change_read_gate::gate_change_collection_allowing_rls(
        state,
        identity,
        database_id,
        &spec.collection,
        "LIVE SELECT",
    )
    .await?;

    let subscription = state.change_stream.subscribe_in_database(
        Some(spec.collection.clone()),
        Some(identity.tenant_id),
        database_id,
    );
    let subscription_id = subscription.id;
    let channel = format!("live_{}", spec.collection);

    Ok(LiveSelectSubscription {
        subscription,
        subscription_id,
        channel,
        collection: spec.collection,
    })
}

/// Evaluate a collection's combined RLS read policy in-memory against a single
/// change event. Fail-closed: returns `false` if policy compilation fails, an
/// `$auth.*` reference is unresolved, `document_id == "*"`, `event.after` is
/// `None`, or the filter fails to deserialize or evaluate to `true`.
pub fn live_event_passes_rls(
    rls: &RlsPolicyStore,
    auth: &AuthContext,
    collection: &str,
    event: &ChangeEvent,
    crs: &nodedb_crs::CrsContext<'_>,
) -> bool {
    let compiled =
        match rls.combined_read_predicate_with_auth(auth.tenant_id.as_u64(), collection, auth) {
            Ok(Some(bytes)) => bytes,
            Ok(None) | Err(_) => return false,
        };
    if compiled.is_empty() {
        return true;
    }
    if event.document_id.as_str() == "*" {
        return false;
    }
    let Some(after) = event.after.as_ref() else {
        return false;
    };
    let filters: Vec<ScanFilter> = match zerompk::from_msgpack(&compiled) {
        Ok(f) => f,
        Err(_) => return false,
    };
    let Ok(doc_mp) = nodedb_types::json_to_msgpack(after) else {
        return false;
    };
    matches!(
        ScanFilter::all_match_binary(&filters, &doc_mp, crs),
        Ok(true)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::change_stream::ChangeOperation;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::control::security::predicate::{
        CompareOp, PolicyMode, PredicateValue, RlsPredicate,
    };
    use crate::control::security::rls::types::{PolicyType, RlsPolicy};
    use crate::types::{Lsn, TenantId};
    use nodedb_types::RowIdentity;

    fn test_auth(user_id: u64, username: &str) -> AuthContext {
        let identity = AuthenticatedIdentity::new_regular(
            user_id,
            username,
            TenantId::new(1),
            AuthMethod::ScramSha256,
            vec![Role::ReadWrite],
            None,
            DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
        );
        AuthContext::from_identity(&identity, "s_live".into())
    }

    fn event(doc_id: &str, after: Option<serde_json::Value>) -> ChangeEvent {
        ChangeEvent {
            lsn: Lsn::new(1),
            tenant_id: TenantId::new(1),
            collection: "orders".into(),
            document_id: RowIdentity::from_user_key(doc_id),
            operation: ChangeOperation::Insert,
            timestamp_ms: 1,
            after,
        }
    }

    #[test]
    fn live_event_passes_rls_filters_and_fails_closed() {
        let rls = RlsPolicyStore::new();
        rls.create_policy(RlsPolicy {
            name: "own_orders".into(),
            collection: "orders".into(),
            display_collection: "orders".into(),
            tenant_id: 1,
            policy_type: PolicyType::Read,
            mode: PolicyMode::Permissive,
            on_deny: Default::default(),
            compiled_predicate: Some(RlsPredicate::Compare {
                field: "owner".into(),
                op: CompareOp::Eq,
                value: PredicateValue::AuthRef("username".into()),
            }),
            enabled: true,
            created_by: "admin".into(),
            created_at: 0,
        })
        .expect("create policy");

        let alice = test_auth(1, "alice");
        let bob = test_auth(2, "bob");
        let crs = nodedb_crs::CrsContext::builtin_only();

        let alice_ev = event("doc-1", Some(serde_json::json!({"owner": "alice"})));
        assert!(live_event_passes_rls(
            &rls, &alice, "orders", &alice_ev, &crs
        ));
        assert!(!live_event_passes_rls(
            &rls, &bob, "orders", &alice_ev, &crs
        ));

        // Fail closed when `after` is None or `document_id` is wildcard "*".
        let no_after = event("doc-2", None);
        assert!(!live_event_passes_rls(
            &rls, &alice, "orders", &no_after, &crs
        ));
        let wildcard = event("*", Some(serde_json::json!({"owner": "alice"})));
        assert!(!live_event_passes_rls(
            &rls, &alice, "orders", &wildcard, &crs
        ));
    }
}
