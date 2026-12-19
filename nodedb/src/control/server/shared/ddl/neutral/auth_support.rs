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
#[path = "auth_support_tests.rs"]
mod tests;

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
