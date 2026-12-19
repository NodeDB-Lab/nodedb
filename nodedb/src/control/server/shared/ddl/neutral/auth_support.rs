// SPDX-License-Identifier: BUSL-1.1

//! Shared helpers for the protocol-neutral `user` / `role` DDL families:
//! the tenant-admin gate, single-tag status construction, role-name parsing,
//! and the `IF [NOT] EXISTS` token strippers.
//!
//! Errors are the protocol-neutral [`DdlError`].

use nodedb_types::error::sqlstate;
use nodedb_types::id::DatabaseId;

use crate::control::security::audit::AuditEvent;
use crate::control::security::catalog::StoredUser;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, Role};
use crate::control::state::SharedState;

use super::super::result::{DdlError, DdlResult};

/// The scope names one whitespace-split token of a scope list holds.
/// `'a','b'` is one token, so it splits on the comma before the quotes go.
pub(super) fn scope_names_in(token: &str) -> impl Iterator<Item = String> + '_ {
    token
        .split(',')
        .map(|name| name.trim().trim_matches('\''))
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
}

/// Build a single-tag status result.
pub(super) fn status(command: &str) -> Vec<DdlResult> {
    vec![DdlResult::Status {
        command: command.to_string(),
        rows_affected: None,
    }]
}

/// Require that the identity is superuser or tenant_admin.
///
/// It does NOT emit an audit record on denial and returns SQLSTATE 42501.
pub(super) fn require_tenant_admin(
    identity: &AuthenticatedIdentity,
    action: &str,
) -> Result<(), DdlError> {
    if identity.is_superuser || identity.has_role(&Role::TenantAdmin) {
        Ok(())
    } else {
        Err(DdlError::new(
            "42501",
            format!("permission denied: only superuser or tenant_admin can {action}"),
        ))
    }
}

/// True when `role` names the built-in superuser role (case-insensitive).
pub(super) fn is_superuser_role(role: &Role) -> bool {
    matches!(role, Role::Superuser)
        || matches!(role, Role::Custom(name) if name.eq_ignore_ascii_case("superuser"))
}

/// True when `role` names the built-in cluster_admin role (case-insensitive).
pub(super) fn is_cluster_admin_role(role: &Role) -> bool {
    matches!(role, Role::ClusterAdmin)
        || matches!(role, Role::Custom(name) if name.eq_ignore_ascii_case("cluster_admin"))
}

/// True when `user` carries the superuser authority or role.
pub(super) fn is_stored_superuser(user: &StoredUser) -> bool {
    user.is_superuser || user.roles.iter().any(|r| is_superuser_role(&parse_role(r)))
}

/// Refuse assigning or revoking the superuser or cluster_admin role unless the
/// caller is superuser. Returns SQLSTATE 42501.
pub(super) fn require_superuser_for_role(
    identity: &AuthenticatedIdentity,
    role: &Role,
) -> Result<(), DdlError> {
    if !identity.is_superuser {
        if is_superuser_role(role) {
            return Err(DdlError::new(
                sqlstate::INSUFFICIENT_PRIVILEGE,
                "permission denied: only superuser can assign the superuser role",
            ));
        }
        if is_cluster_admin_role(role) {
            return Err(DdlError::new(
                sqlstate::INSUFFICIENT_PRIVILEGE,
                "permission denied: only superuser can assign the cluster_admin role",
            ));
        }
    }
    Ok(())
}

/// Require `DatabaseOwner(db)`, `ClusterAdmin`, or `Superuser`.
///
/// Accepts `Option<DatabaseId>` so callers authorize before revealing whether
/// the target database exists. Emits `AuditEvent::PermissionDenied` and returns
/// SQLSTATE 42501 on denial.
pub(super) fn require_database_owner_or_higher(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    db_id: Option<DatabaseId>,
    action: &str,
) -> Result<(), DdlError> {
    let allowed = identity.is_superuser
        || identity.has_cluster_admin()
        || db_id.is_some_and(|id| identity.is_database_owner(id));
    if allowed {
        Ok(())
    } else {
        state.audit_record_with_db(
            AuditEvent::PermissionDenied,
            Some(identity.tenant_id),
            db_id,
            &identity.username,
            action,
        );
        Err(DdlError::new(
            sqlstate::INSUFFICIENT_PRIVILEGE,
            format!(
                "permission denied: {action} requires database_owner of this database, \
                 cluster_admin, or superuser"
            ),
        ))
    }
}

/// Refuse managing or altering a superuser account unless the caller is superuser.
pub(super) fn require_superuser_for_target(
    identity: &AuthenticatedIdentity,
    target: &StoredUser,
    action: &str,
) -> Result<(), DdlError> {
    if is_stored_superuser(target) && !identity.is_superuser {
        return Err(DdlError::new(
            "42501",
            format!("permission denied: only superuser can {action} a superuser account"),
        ));
    }
    Ok(())
}

/// True when `identity` authenticates as local account `(target_user_id, target_username)`.
///
/// Excludes `AuthMethod::OidcBearer` (external bearer claims do not prove
/// ownership of a local credential-store account) and internal service
/// identities, and checks both `user_id` and `username` so synthetic
/// identities outside the catalog cannot collide by ID.
pub(super) fn is_own_account(
    identity: &AuthenticatedIdentity,
    target_user_id: u64,
    target_username: &str,
) -> bool {
    !matches!(identity.auth_method, AuthMethod::OidcBearer)
        && !identity.is_internal_service()
        && identity.user_id == target_user_id
        && identity.username == target_username
}

/// Require `username` to resolve to an active user in the caller's tenant
/// (unless the caller is superuser).
pub(super) fn require_owner_candidate(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    username: &str,
) -> Result<(), DdlError> {
    super::role_checks::visible_user_in_or_missing(state, identity, username).map(|_| ())
}

/// Parse a role name string into a `Role`.
///
/// Known roles map to their enum variants; unknown names become `Role::Custom`.
/// `Role::from_str` is `Infallible`, so the `Err` arm is unreachable.
pub(super) fn parse_role(name: &str) -> Role {
    match name.parse() {
        Ok(role) => role,
        Err(e) => match e {},
    }
}

/// Strip a leading `IF NOT EXISTS` clause that sits immediately after the
/// `keyword_count` leading DDL keyword tokens. Returns whether the clause was
/// present and the token slice with the clause removed.
pub(super) fn strip_if_not_exists<'a>(
    parts: &[&'a str],
    keyword_count: usize,
) -> (bool, Vec<&'a str>) {
    if parts.len() >= keyword_count + 3
        && parts[keyword_count].eq_ignore_ascii_case("IF")
        && parts[keyword_count + 1].eq_ignore_ascii_case("NOT")
        && parts[keyword_count + 2].eq_ignore_ascii_case("EXISTS")
    {
        let mut remaining: Vec<&str> = parts[..keyword_count].to_vec();
        remaining.extend_from_slice(&parts[keyword_count + 3..]);
        (true, remaining)
    } else {
        (false, parts.to_vec())
    }
}

/// Strip a leading `IF EXISTS` clause that sits immediately after the
/// `keyword_count` leading DDL keyword tokens. Counterpart of
/// [`strip_if_not_exists`] for `DROP` statements.
pub(super) fn strip_if_exists<'a>(parts: &[&'a str], keyword_count: usize) -> (bool, Vec<&'a str>) {
    if parts.len() >= keyword_count + 2
        && parts[keyword_count].eq_ignore_ascii_case("IF")
        && parts[keyword_count + 1].eq_ignore_ascii_case("EXISTS")
    {
        let mut remaining: Vec<&str> = parts[..keyword_count].to_vec();
        remaining.extend_from_slice(&parts[keyword_count + 2..]);
        (true, remaining)
    } else {
        (false, parts.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::TenantId;

    fn dummy_stored_user(user_id: u64, is_superuser: bool, roles: Vec<&str>) -> StoredUser {
        StoredUser {
            user_id,
            username: format!("u_{user_id}"),
            tenant_id: 1,
            password_hash: String::new(),
            scram_salt: Vec::new(),
            scram_salted_password: Vec::new(),
            roles: roles.into_iter().map(str::to_string).collect(),
            is_superuser,
            is_active: true,
            is_service_account: false,
            created_at: 0,
            updated_at: 0,
            password_expires_at: 0,
            must_change_password: false,
            password_changed_at: 0,
            default_database_id: 0,
            accessible_databases: Vec::new(),
            superuser_since: 0,
        }
    }

    #[test]
    fn is_own_account_matches_local_id_and_excludes_oidc_bearer() {
        let scram = AuthenticatedIdentity::new_regular(
            42,
            "alice",
            TenantId::new(1),
            AuthMethod::ScramSha256,
            vec![Role::ReadWrite],
            None,
            AuthenticatedIdentity::default_database_set(false),
        );
        let oidc = AuthenticatedIdentity::new_regular(
            42,
            "alice",
            TenantId::new(1),
            AuthMethod::OidcBearer,
            vec![Role::ReadWrite],
            None,
            AuthenticatedIdentity::default_database_set(false),
        );
        let internal = AuthenticatedIdentity::new_internal_service(
            42,
            "alice",
            TenantId::new(1),
            vec![Role::ReadWrite],
            false,
            None,
            AuthenticatedIdentity::default_database_set(false),
        );

        assert!(is_own_account(&scram, 42, "alice"));
        assert!(!is_own_account(&scram, 43, "alice"));
        assert!(!is_own_account(&scram, 42, "bob"));
        assert!(!is_own_account(&oidc, 42, "alice"));
        assert!(!is_own_account(&internal, 42, "alice"));
    }

    #[test]
    fn require_superuser_for_target_blocks_tenant_admin() {
        let su_by_flag = dummy_stored_user(1, true, vec!["readwrite"]);
        let su_by_role = dummy_stored_user(2, false, vec!["SUPERUSER"]);
        let regular = dummy_stored_user(3, false, vec!["readwrite"]);

        let ta = AuthenticatedIdentity::new_regular(
            10,
            "ta",
            TenantId::new(1),
            AuthMethod::ScramSha256,
            vec![Role::TenantAdmin],
            None,
            AuthenticatedIdentity::default_database_set(false),
        );
        let su = AuthenticatedIdentity::new_internal_service(
            1,
            "nodedb",
            TenantId::new(0),
            vec![Role::Superuser],
            true,
            None,
            AuthenticatedIdentity::default_database_set(true),
        );

        assert_eq!(
            require_superuser_for_target(&ta, &su_by_flag, "alter")
                .expect_err("tenant admin cannot alter superuser")
                .sqlstate,
            "42501"
        );
        assert_eq!(
            require_superuser_for_target(&ta, &su_by_role, "drop")
                .expect_err("tenant admin cannot drop superuser")
                .sqlstate,
            "42501"
        );
        assert!(require_superuser_for_target(&ta, &regular, "alter").is_ok());
        assert!(require_superuser_for_target(&su, &su_by_flag, "alter").is_ok());
    }

    #[test]
    fn require_superuser_for_role_blocks_cluster_admin_and_superuser() {
        let ta = AuthenticatedIdentity::new_regular(
            10,
            "ta",
            TenantId::new(1),
            AuthMethod::ScramSha256,
            vec![Role::TenantAdmin],
            None,
            AuthenticatedIdentity::default_database_set(false),
        );
        let ta_and_ca = AuthenticatedIdentity::new_regular(
            11,
            "ta_ca",
            TenantId::new(1),
            AuthMethod::ScramSha256,
            vec![Role::TenantAdmin, Role::ClusterAdmin],
            None,
            AuthenticatedIdentity::default_database_set(false),
        );
        let su = AuthenticatedIdentity::new_internal_service(
            1,
            "nodedb",
            TenantId::new(0),
            vec![Role::Superuser],
            true,
            None,
            AuthenticatedIdentity::default_database_set(true),
        );

        for name in ["superuser", "SUPERUSER", "cluster_admin", "CLUSTER_ADMIN"] {
            let role = parse_role(name);
            for caller in [&ta, &ta_and_ca] {
                let err = require_superuser_for_role(caller, &role)
                    .expect_err("non-superuser must not assign or revoke privileged role");
                assert_eq!(err.sqlstate, "42501");
            }
            assert!(require_superuser_for_role(&su, &role).is_ok());
        }
        assert!(require_superuser_for_role(&ta, &parse_role("readwrite")).is_ok());
    }

    #[test]
    fn require_database_owner_or_higher_enforces_database_scope() {
        use crate::bridge::dispatch::Dispatcher;
        use crate::wal::WalManager;
        use std::sync::Arc;

        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("auth-support.wal")).expect("wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 16);
        let state = SharedState::new(dispatcher, wal).expect("state");

        let db2 = DatabaseId::new(2);
        let db3 = DatabaseId::new(3);
        let ta = AuthenticatedIdentity::new_regular(
            10,
            "ta",
            TenantId::new(1),
            AuthMethod::ScramSha256,
            vec![Role::TenantAdmin],
            None,
            AuthenticatedIdentity::default_database_set(false),
        );
        let owner_db2 = AuthenticatedIdentity::new_regular(
            11,
            "owner2",
            TenantId::new(1),
            AuthMethod::ScramSha256,
            vec![Role::DatabaseOwner(db2)],
            None,
            AuthenticatedIdentity::default_database_set(false),
        );
        let ca = AuthenticatedIdentity::new_regular(
            12,
            "ca",
            TenantId::new(1),
            AuthMethod::ScramSha256,
            vec![Role::ClusterAdmin],
            None,
            AuthenticatedIdentity::default_database_set(false),
        );
        let su = AuthenticatedIdentity::new_internal_service(
            1,
            "su",
            TenantId::new(0),
            vec![Role::Superuser],
            true,
            None,
            AuthenticatedIdentity::default_database_set(true),
        );

        assert_eq!(
            require_database_owner_or_higher(&state, &ta, Some(db2), "grant on db")
                .expect_err("bare tenant_admin denied")
                .sqlstate,
            "42501"
        );
        assert_eq!(
            require_database_owner_or_higher(&state, &owner_db2, Some(db3), "grant on db")
                .expect_err("owner of other db denied")
                .sqlstate,
            "42501"
        );
        assert_eq!(
            require_database_owner_or_higher(&state, &owner_db2, None, "grant on db")
                .expect_err("owner denied on unresolved db without leaking existence")
                .sqlstate,
            "42501"
        );
        assert!(
            require_database_owner_or_higher(&state, &owner_db2, Some(db2), "grant on db").is_ok()
        );
        assert!(require_database_owner_or_higher(&state, &ca, Some(db2), "grant on db").is_ok());
        assert!(require_database_owner_or_higher(&state, &su, Some(db2), "grant on db").is_ok());
    }
}

#[cfg(test)]
mod scope_list_tests {
    use super::scope_names_in;

    #[test]
    fn a_token_without_a_space_after_the_comma_holds_every_name() {
        let names: Vec<String> = scope_names_in("'a','b'").collect();
        assert_eq!(names, ["a", "b"]);
        let names: Vec<String> = scope_names_in("'a',").collect();
        assert_eq!(names, ["a"]);
        assert_eq!(scope_names_in("''").count(), 0);
    }
}
