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

/// Gate a single collection for a caller that evaluates RLS read predicates
/// in-memory on every emitted frame (`/v1/ws` `LIVE SELECT`).
///
/// Still enforces database access, RBAC `Permission::Read`, permission-tree
/// refusal (`0A000`), and primary-key redaction refusal (`0A000`).
pub async fn gate_change_collection_allowing_rls(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &str,
    what: &str,
) -> Result<Vec<String>, DdlError> {
    let gate = CollectionReadGate::open(state, identity, database_id, collection)?;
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

async fn gate_change_wildcard_inner(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    what: &str,
    allow_rls: bool,
) -> Result<Vec<String>, DdlError> {
    let gate = RefusingReadGate::for_request(state, identity, database_id)?;
    gate.authorize_every_collection()?;
    if !allow_rls {
        gate.refuse_if_any_read_policy(what)?;
    }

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

async fn gate_change_stream_target_inner(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    stream_name: &str,
    what: &str,
    allow_rls: bool,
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
            return gate_change_wildcard_inner(state, identity, database_id, what, allow_rls).await;
        }
        return if allow_rls {
            gate_change_collection_allowing_rls(
                state,
                identity,
                database_id,
                &stream_def.collection,
                what,
            )
            .await
        } else {
            gate_change_collection(state, identity, database_id, &stream_def.collection, what).await
        };
    }

    let scope = RequestAuthScope::for_database(identity, state.auth_stores(), database_id)?;
    Ok(scope.auth().roles.clone())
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
    gate_change_wildcard_inner(state, identity, database_id, what, false).await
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
    gate_change_stream_target_inner(state, identity, database_id, stream_name, what, false).await
}

/// Gate a wildcard (`*`) change feed for a caller that evaluates RLS read
/// predicates in-memory on every emitted frame (push `SubscribeChangeStream`).
///
/// Still enforces database access, `Permission::Read` on every active
/// collection, permission-tree refusal (`0A000`), and PK redaction refusal
/// (`0A000`).
pub async fn gate_change_wildcard_allowing_rls(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    what: &str,
) -> Result<Vec<String>, DdlError> {
    gate_change_wildcard_inner(state, identity, database_id, what, true).await
}

/// Gate a change-stream read target (`stream_name` in `database_id`) for a
/// caller that evaluates RLS read predicates in-memory on every emitted frame.
///
/// Supports single-collection, wildcard (`*`), and `topic:<name>` streams while
/// still refusing permission trees and redacted primary keys.
pub async fn gate_change_stream_target_allowing_rls(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    stream_name: &str,
    what: &str,
) -> Result<Vec<String>, DdlError> {
    gate_change_stream_target_inner(state, identity, database_id, stream_name, what, true).await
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
#[path = "change_read_gate_tests.rs"]
mod tests;
