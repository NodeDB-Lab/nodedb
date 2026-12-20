// SPDX-License-Identifier: BUSL-1.1

//! Session identity construction from stored users and API keys.

use nodedb_types::id::DatabaseId;
use smallvec::SmallVec;

use crate::control::security::apikey::ApiKeyRecord;
use crate::control::security::credential::record::UserRecord;
use crate::control::security::identity::{
    AuthMethod, AuthenticatedIdentity, CatalogPrincipal, DatabaseSet,
};
use crate::control::state::SharedState;
use crate::types::TenantId;

/// Build the owner's `DatabaseSet` from a `UserRecord`.
///
/// - Superuser → `DatabaseSet::All`.
/// - Service account with non-empty `accessible_databases` → `DatabaseSet::Some(...)`.
/// - Regular user → databases from `_system.database_grants`, always including `DEFAULT`.
pub(crate) fn build_owner_database_set(state: &SharedState, user: &UserRecord) -> DatabaseSet {
    if user.is_superuser {
        return DatabaseSet::All;
    }
    if user.is_service_account && !user.accessible_databases.is_empty() {
        return DatabaseSet::Some(SmallVec::from_iter(
            user.accessible_databases.iter().copied(),
        ));
    }
    // Regular user or legacy service account: read from database_grants.
    let db_ids = state
        .credentials
        .catalog()
        .list_user_grant_databases(user.user_id)
        .ok()
        .unwrap_or_else(|| vec![DatabaseId::DEFAULT]);
    DatabaseSet::Some(SmallVec::from_iter(db_ids))
}

/// Resolve a stored object owner's live identity from `state.credentials`.
///
/// Fails closed with [`crate::Error::RejectedAuthz`] if the owner does not
/// exist, is inactive, belongs to another tenant (unless superuser), or is
/// blocked by lockdown or the user blacklist. Preserves live `is_superuser`,
/// roles, and `accessible_databases` so RLS policies apply to the owner
/// identically to direct queries.
pub(crate) fn resolve_live_owner_identity(
    state: &SharedState,
    owner: &str,
    expected_tenant: TenantId,
    subject: &str,
    surface: &str,
) -> crate::Result<AuthenticatedIdentity> {
    let deny = |reason: String| crate::Error::RejectedAuthz {
        tenant_id: expected_tenant,
        resource: reason,
    };

    let user = state
        .credentials
        .get_user_including_inactive(owner)
        .ok_or_else(|| deny(format!("{subject} owner '{owner}' does not exist")))?;

    if !user.is_active {
        return Err(deny(format!("{subject} owner '{owner}' is inactive")));
    }

    if !user.is_superuser && user.tenant_id != expected_tenant {
        return Err(deny(format!(
            "{subject} owner '{owner}' does not belong to tenant {}",
            expected_tenant.as_u64()
        )));
    }

    let default_database =
        (user.default_database_id != 0).then(|| DatabaseId::new(user.default_database_id));
    let accessible_databases = build_owner_database_set(state, &user);

    let identity = AuthenticatedIdentity::from_catalog_principal(CatalogPrincipal {
        user_id: user.user_id,
        username: user.username,
        tenant_id: expected_tenant,
        auth_method: AuthMethod::Trust,
        roles: user.roles,
        is_superuser: user.is_superuser,
        default_database,
        accessible_databases,
    });
    // The object acts on behalf of its owner. Lockdown and the ban list bind
    // it as they bind the owner's own session.
    crate::control::server::session_auth::check_lockdown(state, &identity, surface)?;
    crate::control::server::session_auth::check_blacklist(state, &identity, surface)?;
    Ok(identity)
}

/// Build a session identity from a persisted user, including live database grants.
///
/// [`CredentialStore::to_identity`](crate::control::security::credential::CredentialStore::to_identity)
/// only materializes credential fields. Session bind must additionally resolve the
/// user's default database and the current `_system.database_grants` set.
pub fn stored_user_identity(
    state: &SharedState,
    username: &str,
    method: AuthMethod,
) -> Option<AuthenticatedIdentity> {
    let user = state.credentials.get_user(username)?;
    let mut identity = state.credentials.to_identity(username, method)?;
    identity.default_database =
        (user.default_database_id != 0).then(|| DatabaseId::new(user.default_database_id));
    identity.accessible_databases = build_owner_database_set(state, &user);
    Some(identity)
}

/// Build the identity of a verified API key from its owner's current record.
pub(crate) fn api_key_record_identity(
    state: &SharedState,
    key_record: &ApiKeyRecord,
) -> Option<AuthenticatedIdentity> {
    let user = state.credentials.get_user(&key_record.username)?;
    if user.user_id != key_record.user_id || user.tenant_id != key_record.tenant_id {
        return None;
    }

    let owner_set = build_owner_database_set(state, &user);

    // Compute effective database set: owner_set ∩ key_set.
    // Empty key.accessible_databases means "inherit from owner at this bind" — live,
    // not a snapshot, so subsequent owner narrowing is automatically honored.
    let key_set = if key_record.accessible_databases.is_empty() {
        owner_set.clone()
    } else {
        DatabaseSet::Some(SmallVec::from_iter(
            key_record.accessible_databases.iter().copied(),
        ))
    };
    let effective = owner_set.intersect(&key_set);

    let mut identity =
        state
            .api_keys
            .to_identity(key_record, user.roles, user.is_superuser, effective);
    identity.default_database =
        (user.default_database_id != 0).then(|| DatabaseId::new(user.default_database_id));
    Some(identity)
}

/// The current form of a session's identity, or `None` when it no longer stands.
///
/// `None` covers a dropped or inactive user, a name that returned under a new
/// id, and a revoked or expired API key. Not for an OIDC identity, which has no
/// credential-store record.
pub fn rebuild_session_identity(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
) -> Option<AuthenticatedIdentity> {
    let current = match &identity.api_key_id {
        Some(key_id) => {
            let key_record = state
                .api_keys
                .get_key(key_id)
                .filter(ApiKeyRecord::is_valid)?;
            api_key_record_identity(state, &key_record)?
        }
        None => stored_user_identity(state, &identity.username, identity.auth_method.clone())?,
    };
    (current.user_id == identity.user_id).then_some(current)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::apikey::{CreateKeyParams, KeyScope};
    use crate::control::security::identity::{Permission, Role};
    use crate::types::TenantId;
    use crate::wal::WalManager;

    #[test]
    fn api_key_record_identity_preserves_and_rebuilds_scope_ceiling() {
        let dir = tempfile::tempdir().expect("create test directory");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("construct shared state");

        let user_id = state
            .credentials
            .create_service_account(
                "scoped-svc",
                TenantId::new(1),
                vec![Role::TenantAdmin],
                vec![DatabaseId::DEFAULT],
            )
            .expect("create service account");

        let scope = vec![KeyScope {
            permission: "read".into(),
            collection: "orders".into(),
        }];
        let token = state
            .api_keys
            .create_key(
                CreateKeyParams {
                    username: "scoped-svc",
                    user_id,
                    tenant_id: TenantId::new(1),
                    expires_secs: 0,
                    scope: scope.clone(),
                    accessible_databases: vec![],
                },
                None,
            )
            .expect("create scoped key");

        let record = state.api_keys.verify_key(&token).expect("verify key");
        let built = api_key_record_identity(&state, &record).expect("build identity");
        assert_eq!(built.api_key_scopes, Some(scope.clone()));
        assert!(built.allows_api_key_scope(Permission::Read, Some("orders")));
        assert!(!built.allows_api_key_scope(Permission::Write, Some("orders")));
        assert!(!built.allows_api_key_scope(Permission::Read, Some("users")));

        let rebuilt = rebuild_session_identity(&state, &built).expect("rebuild identity");
        assert_eq!(rebuilt.api_key_scopes, Some(scope));
    }
}
