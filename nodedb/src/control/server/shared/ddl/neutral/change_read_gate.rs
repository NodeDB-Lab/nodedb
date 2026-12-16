// SPDX-License-Identifier: BUSL-1.1

//! Shared authorization, policy, redaction, and open-feed identity gates for
//! change-stream read surfaces.
//!
//! Every client-facing change feed (`LIVE SELECT`, `SHOW CHANGES`, HTTP CDC
//! SSE/poll, HTTP stream SSE/poll, WS live/resume, and `SELECT * FROM STREAM`)
//! emits `document_id` (and for stream consumers row payloads) from committed
//! writes. None of those surfaces filter emitted rows through an arbitrary query
//! predicate or permission-tree join at read time, so all of them share one
//! admission gate here:
//!
//! 1. Caller database access + RBAC `Permission::Read` on the target collection.
//! 2. Refusal (`0A000`) while an RLS read policy or permission tree governs it.
//! 3. Refusal (`0A000`) when a column-redaction rule for the caller's roles
//!    covers the collection's primary-key column (change feeds emit `document_id`
//!    unmasked, so a redacted key cannot be disclosed).
//! 4. Release of any `permission_cache` read guard before returning, so callers
//!    never hold an async lock across downstream `.await` or `yield` points.
//! 5. Open-feed identity re-validation ([`current_delivery_identity`]) enforcing
//!    blacklist/status revocation, dynamic role/key refresh, and OIDC token
//!    expiry before each delivery.

use std::sync::Arc;

use nodedb_types::{CollectionKey, CollectionType, DatabaseId, QualifiedCollection, TenantId};

use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::auth_context::AuthStatus;
use crate::control::security::blacklist::store::user_entry_id;
use crate::control::security::catalog::{StoredCollection, SystemCatalog};
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity};
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::security::session_identity::rebuild_session_identity;
use crate::control::security::time::now_ms;
use crate::control::server::shared::authorization::authorize_database;
use crate::control::state::SharedState;

use super::super::result::DdlError;
use super::read_gate::CollectionReadGate;
use super::refuse_gate::RefusingReadGate;

const FEATURE_NOT_SUPPORTED: &str = "0A000";

/// Re-validate an authenticated identity before delivering an event on an open
/// change feed, returning the current live identity or `None` to halt delivery.
///
/// Enforces the emergency lockdown, user blacklist, account/org suspension, OIDC bearer token expiry,
/// API key validity, and live role/database-grant resolution from the credential
/// store. Preserves a superuser's active `SET TENANT` override across refresh.
pub fn current_delivery_identity(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
) -> Option<AuthenticatedIdentity> {
    if identity.is_internal_service() {
        return Some(identity.clone());
    }

    // An emergency lockdown ends every feed a non-superuser holds open.
    if state.emergency.is_locked_down() && !identity.is_superuser {
        return None;
    }

    let entry_id = user_entry_id(identity.user_id, &identity.username);
    let scoped_key = crate::control::security::jit::auth_user::namespaced_auth_user_key(
        identity.tenant_id.as_u64(),
        identity.auth_user_provider(),
        &entry_id,
    );
    if state.blacklist.check_user(&entry_id).is_some()
        || state.blacklist.check_user(&scoped_key).is_some()
    {
        return None;
    }
    if state
        .auth_users
        .get_status(&scoped_key)
        .is_some_and(AuthStatus::is_blocked)
    {
        return None;
    }
    for org_id in state.orgs.orgs_for_user(&entry_id) {
        if !state.orgs.is_active(&org_id) {
            return None;
        }
    }

    if identity.auth_method == AuthMethod::OidcBearer {
        if identity
            .token_expiry_ms
            .is_some_and(|expires_at| now_ms() >= expires_at)
        {
            return None;
        }
        return Some(identity.clone());
    }

    let mut current = rebuild_session_identity(state, identity)?;
    if current.is_superuser && current.tenant_id != identity.tenant_id {
        current.tenant_id = identity.tenant_id;
    }
    Some(current)
}

/// Gate a single collection for change-feed reading (`LIVE SELECT`,
/// `SHOW CHANGES`, `/v1/cdc/<collection>`, single-collection change stream).
///
/// Returns the caller's resolved role names for downstream row redaction.
/// All `permission_cache` read guards are released before returning.
pub async fn gate_change_collection(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &str,
    what: &str,
) -> Result<Vec<String>, DdlError> {
    let gate = CollectionReadGate::open(state, identity, database_id, collection)?;
    gate.refuse_if_read_policy(collection, what)?;
    gate.refuse_if_permission_tree(collection, what).await?;
    let roles = gate.auth().roles.clone();
    refuse_if_primary_key_redacted(
        state,
        database_id,
        gate.tenant_id(),
        collection,
        &roles,
        what,
    )?;
    Ok(roles)
}

/// Gate a wildcard (`*`) change feed in `database_id`.
///
/// Requires `Permission::Read` on every active collection in `database_id`,
/// refuses on any non-vacuous read RLS policy or permission tree in the tenant
/// for non-superusers, and refuses when any role's redaction rule covers a
/// collection's primary key in `database_id`. Drops all read guards before
/// returning.
pub async fn gate_change_wildcard(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    what: &str,
) -> Result<Vec<String>, DdlError> {
    let gate = RefusingReadGate::for_request(state, identity, database_id)?;
    gate.authorize_every_collection()?;
    gate.refuse_if_any_read_policy(what)?;

    if !gate.auth().is_superuser() {
        let has_tree = {
            let cache =
                crate::control::security::auth_fence::permission_view(state, gate.tenant_id())
                    .await
                    .map_err(|e| DdlError::from_error(&e))?;
            cache.has_tree_defs_for_tenant(gate.tenant_id().as_u64())
        };
        if has_tree {
            return Err(DdlError::new(
                FEATURE_NOT_SUPPORTED,
                format!(
                    "permission tree is not supported with {what}: a governed collection cannot \
                     be filtered for a wildcard change feed"
                ),
            ));
        }
    }

    refuse_if_any_wildcard_pk_redacted(state, database_id, gate.tenant_id(), what)?;
    Ok(gate.auth().roles.clone())
}

/// Gate a change-stream read target (`stream_name` in `database_id`), handling
/// `topic:<name>`, single-collection streams, and wildcard (`*`) streams.
///
/// All `permission_cache` read guards are dropped before returning so callers
/// can `.await` stream consumption safely afterward.
pub async fn gate_change_stream_target(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    stream_name: &str,
    what: &str,
) -> Result<Vec<String>, DdlError> {
    let emitter = ArcAuditEmitter(Arc::clone(&state.audit));
    authorize_database(identity, database_id, &emitter)
        .map_err(|error| DdlError::from_error(&crate::Error::from(error)))?;

    if let Some(topic_name) = stream_name.strip_prefix("topic:") {
        let gate =
            CollectionReadGate::open(state, identity, database_id, &format!("topic:{topic_name}"))?;
        return Ok(gate.auth().roles.clone());
    }

    if let Some(stream_def) =
        state
            .stream_registry
            .get(database_id, identity.tenant_id.as_u64(), stream_name)
    {
        if stream_def.is_wildcard() {
            return gate_change_wildcard(state, identity, database_id, what).await;
        }
        return gate_change_collection(state, identity, database_id, &stream_def.collection, what)
            .await;
    }

    let scope = RequestAuthScope::for_database(identity, state.auth_stores(), database_id)?;
    Ok(scope.auth().roles.clone())
}

/// Refuse a change feed (`0A000`) when any redaction rule for `roles` covers
/// `collection`'s declared or built-in primary-key column.
pub(crate) fn refuse_if_primary_key_redacted(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection: &str,
    roles: &[String],
    what: &str,
) -> Result<(), DdlError> {
    let bare = CollectionKey::from_relation_name(database_id, collection)
        .map(|key| key.name().to_string())
        .map_err(|e| DdlError::new(FEATURE_NOT_SUPPORTED, e.to_string()))?;
    if bare.is_empty() {
        return Ok(());
    }
    let qualified = QualifiedCollection::from_request(database_id, collection)
        .map(|q| q.as_str().to_string())
        .map_err(|e| DdlError::new(FEATURE_NOT_SUPPORTED, e.to_string()))?;
    let pk_cols = collection_primary_key_columns(
        state.credentials.catalog(),
        database_id,
        tenant_id.as_u64(),
        &bare,
    )
    .map_err(|e| DdlError::from_error(&e))?;
    for pk in &pk_cols {
        if state
            .redaction
            .has_rule_for_field(tenant_id.as_u64(), &qualified, roles, pk)
        {
            return Err(DdlError::new(
                FEATURE_NOT_SUPPORTED,
                format!(
                    "redaction policy on primary-key column '{pk}' of '{collection}' is not \
                     supported with {what}: change feeds cannot emit a redacted primary key"
                ),
            ));
        }
    }
    Ok(())
}

/// Refuse a wildcard feed (`0A000`) when any role's redaction policy covers the
/// primary-key column of any collection in `database_id`.
pub(crate) fn refuse_if_any_wildcard_pk_redacted(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    what: &str,
) -> Result<(), DdlError> {
    for policy in state.redaction.policies_for_tenant(tenant_id.as_u64()) {
        if policy.rules.is_empty() {
            continue;
        }
        let Ok(key) = CollectionKey::from_qualified_str(database_id, &policy.collection) else {
            continue;
        };
        let pk_cols = collection_primary_key_columns(
            state.credentials.catalog(),
            database_id,
            tenant_id.as_u64(),
            key.name(),
        )
        .map_err(|e| DdlError::from_error(&e))?;
        if policy
            .rules
            .iter()
            .any(|rule| pk_cols.iter().any(|pk| pk == &rule.field))
        {
            return Err(DdlError::new(
                FEATURE_NOT_SUPPORTED,
                format!(
                    "redaction policy on primary-key column of '{}' is not supported with \
                     {what}: change feeds cannot emit a redacted primary key",
                    key.name()
                ),
            ));
        }
    }
    Ok(())
}

/// Resolve the declared or built-in primary-key column names for `bare_collection`.
///
/// Used by both Control-Plane change-feed admission and Event-Plane sink
/// delivery re-checks so primary-key redaction rules are evaluated identically.
/// A collection with no active descriptor yields the built-in `id` and `key`
/// names. A catalog read error is returned, so no caller evaluates redaction
/// against columns it guessed.
pub(crate) fn collection_primary_key_columns(
    catalog: &SystemCatalog,
    database_id: DatabaseId,
    tenant_id: u64,
    bare_collection: &str,
) -> crate::Result<Vec<String>> {
    let Some(stored) = catalog
        .get_collection(database_id, tenant_id, bare_collection)?
        .filter(|c| c.is_active)
    else {
        return Ok(vec!["id".to_string(), "key".to_string()]);
    };
    Ok(primary_key_columns_for_stored(&stored))
}

/// Primary-key column names for an active `StoredCollection` descriptor.
pub(crate) fn primary_key_columns_for_stored(stored: &StoredCollection) -> Vec<String> {
    use nodedb_types::columnar::DocumentMode;

    if !stored.declared_primary_key.is_empty() {
        return stored.declared_primary_key.clone();
    }
    match &stored.collection_type {
        CollectionType::Document(DocumentMode::Strict(schema)) => {
            let pks: Vec<String> = schema
                .columns
                .iter()
                .filter(|c| c.primary_key)
                .map(|c| c.name.clone())
                .collect();
            if pks.is_empty() {
                vec!["id".to_string()]
            } else {
                pks
            }
        }
        CollectionType::Document(DocumentMode::Schemaless) => vec!["id".to_string()],
        CollectionType::KeyValue(config) => {
            let pks: Vec<String> = config
                .schema
                .columns
                .iter()
                .filter(|c| c.primary_key)
                .map(|c| c.name.clone())
                .collect();
            if pks.is_empty() {
                vec!["key".to_string()]
            } else {
                pks
            }
        }
        CollectionType::Columnar(profile) => {
            if profile.is_timeseries() {
                Vec::new()
            } else {
                vec!["id".to_string()]
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::apikey::CreateKeyParams;
    use crate::control::security::identity::{DatabaseSet, Role};
    use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};
    use crate::wal::WalManager;

    fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("change-read-gate.wal")).expect("wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("shared state");
        (dir, state)
    }

    #[test]
    fn oidc_token_expiry_halts_delivery_identity_when_expired() {
        let (_dir, state) = test_state();
        let tenant = TenantId::new(1);

        let valid = AuthenticatedIdentity::new_regular(
            101,
            "oidc-reader",
            tenant,
            AuthMethod::OidcBearer,
            vec![Role::ReadOnly],
            None,
            DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
        )
        .with_token_expiry_ms(now_ms().saturating_add(60_000));
        assert!(
            current_delivery_identity(&state, &valid).is_some(),
            "unexpired OIDC token must remain valid"
        );

        let expired = valid.with_token_expiry_ms(now_ms().saturating_sub(1));
        assert!(
            current_delivery_identity(&state, &expired).is_none(),
            "expired OIDC token must be rejected on open feeds"
        );

        let exact_boundary = AuthenticatedIdentity::new_regular(
            102,
            "oidc-boundary",
            tenant,
            AuthMethod::OidcBearer,
            vec![Role::ReadOnly],
            None,
            DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
        )
        .with_token_expiry_ms(0);
        assert!(
            current_delivery_identity(&state, &exact_boundary).is_none(),
            "epoch-0 expiry must already be expired"
        );
    }

    #[test]
    fn stored_user_revocation_and_deactivation_refresh_on_delivery_identity() {
        let (_dir, state) = test_state();
        let tenant = TenantId::new(1);
        let user_id = state
            .credentials
            .create_service_account(
                "feed-sa",
                tenant,
                vec![Role::ReadOnly],
                vec![DatabaseId::DEFAULT],
            )
            .expect("create service account");
        let token = state
            .api_keys
            .create_key(
                CreateKeyParams {
                    username: "feed-sa",
                    user_id,
                    tenant_id: tenant,
                    expires_secs: 0,
                    scope: vec![],
                    accessible_databases: vec![DatabaseId::DEFAULT],
                },
                Some(state.credentials.catalog()),
            )
            .expect("create api key");
        let key_record = state.api_keys.verify_key(&token).expect("api key record");
        let identity = state.api_keys.to_identity(
            &key_record,
            vec![Role::ReadOnly],
            false,
            DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
        );

        let refreshed = current_delivery_identity(&state, &identity).expect("active user valid");
        assert_eq!(refreshed.roles, vec![Role::ReadOnly]);

        // Role change takes effect immediately on re-resolution.
        state
            .credentials
            .update_roles("feed-sa", vec![Role::Custom("restricted".into())])
            .expect("update roles");
        let after_role_change =
            current_delivery_identity(&state, &identity).expect("role change still active");
        assert_eq!(
            after_role_change.roles,
            vec![Role::Custom("restricted".into())]
        );

        // User deactivation/drop halts open-feed delivery.
        state
            .credentials
            .drop_user("feed-sa")
            .expect("drop service account");
        assert!(
            current_delivery_identity(&state, &identity).is_none(),
            "dropped/deactivated user must halt delivery"
        );
    }

    #[tokio::test]
    async fn primary_key_redaction_refuses_change_feed_while_non_pk_redaction_allows() {
        let (_dir, state) = test_state();
        let tenant = TenantId::new(1);
        let identity = AuthenticatedIdentity::new_regular(
            77,
            "redacted-reader",
            tenant,
            AuthMethod::Trust,
            vec![Role::ReadOnly],
            None,
            DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
        );

        state.redaction.create_policy(RedactionPolicy {
            name: "mask_ssn".into(),
            tenant_id: tenant.as_u64(),
            collection: "users".into(),
            display_collection: "users".into(),
            for_role: "readonly".into(),
            rules: vec![RedactionRule {
                field: "ssn".into(),
                mode: RedactionMode::Mask("***".into()),
            }],
        });
        assert!(
            gate_change_collection(
                &state,
                &identity,
                DatabaseId::DEFAULT,
                "users",
                "LIVE SELECT"
            )
            .await
            .is_ok(),
            "non-PK column redaction must still permit metadata-only change feeds"
        );

        state.redaction.create_policy(RedactionPolicy {
            name: "mask_pk".into(),
            tenant_id: tenant.as_u64(),
            collection: "users".into(),
            display_collection: "users".into(),
            for_role: "readonly".into(),
            rules: vec![RedactionRule {
                field: "id".into(),
                mode: RedactionMode::Hash,
            }],
        });
        let err = gate_change_collection(
            &state,
            &identity,
            DatabaseId::DEFAULT,
            "users",
            "LIVE SELECT",
        )
        .await
        .expect_err("redacted primary key must refuse change feed");
        assert_eq!(err.sqlstate, FEATURE_NOT_SUPPORTED);
    }

    #[test]
    fn catalog_read_error_refuses_change_feed_admission() {
        let (_dir, state) = test_state();
        state
            .credentials
            .catalog()
            .fail_next_collection_read_for_test();
        let result = refuse_if_primary_key_redacted(
            &state,
            DatabaseId::DEFAULT,
            TenantId::new(1),
            "users",
            &["readonly".to_string()],
            "LIVE SELECT",
        );
        assert!(
            result.is_err(),
            "an unreadable collection definition must refuse the feed"
        );
        assert!(
            collection_primary_key_columns(
                state.credentials.catalog(),
                DatabaseId::DEFAULT,
                1,
                "users"
            )
            .is_ok(),
            "a readable catalog with no such collection yields the built-in names"
        );
    }
}
