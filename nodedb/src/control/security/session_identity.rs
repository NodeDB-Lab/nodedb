// SPDX-License-Identifier: BUSL-1.1

//! Session identity construction from stored users and API keys.

use nodedb_types::id::DatabaseId;
use smallvec::SmallVec;

use crate::control::security::apikey::ApiKeyRecord;
use crate::control::security::credential::record::UserRecord;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::control::state::SharedState;

/// The databases opened to user `user_id`, who holds `roles`: `DEFAULT`, every
/// database with a row in `_system.database_grants`, and the database of each
/// database-scoped role. The role alone opens its database, so a change that
/// takes the role away closes it too.
pub(crate) fn granted_databases<'a>(
    state: &SharedState,
    user_id: u64,
    roles: impl IntoIterator<Item = &'a Role>,
) -> crate::Result<SmallVec<[DatabaseId; 4]>> {
    let mut databases = SmallVec::from_vec(
        state
            .credentials
            .catalog()
            .list_user_grant_databases(user_id)?,
    );
    for database in roles.into_iter().filter_map(Role::database) {
        if !databases.contains(&database) {
            databases.push(database);
        }
    }
    Ok(databases)
}

/// Build the owner's `DatabaseSet` from a `UserRecord`.
///
/// - Superuser → `DatabaseSet::All`.
/// - Service account with non-empty `accessible_databases` → `DatabaseSet::Some(...)`.
/// - Regular user → [`granted_databases`], always including `DEFAULT`.
pub(crate) fn build_owner_database_set(state: &SharedState, user: &UserRecord) -> DatabaseSet {
    if user.is_superuser {
        return DatabaseSet::All;
    }
    if user.is_service_account && !user.accessible_databases.is_empty() {
        return DatabaseSet::Some(SmallVec::from_iter(
            user.accessible_databases.iter().copied(),
        ));
    }
    // Regular user or legacy service account.
    DatabaseSet::Some(
        granted_databases(state, user.user_id, &user.roles)
            .unwrap_or_else(|_| SmallVec::from_iter([DatabaseId::DEFAULT])),
    )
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
#[path = "session_identity_tests.rs"]
mod tests;
