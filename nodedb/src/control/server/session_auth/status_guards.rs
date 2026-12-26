// SPDX-License-Identifier: BUSL-1.1

//! Account status (`read_only`, `restricted`, `suspended`, `banned`) and
//! API-key scope ceiling guards enforced at request admission.

use crate::control::security::auth_context::{AuthContext, AuthStatus};
use crate::control::security::escalation::{
    AuthViolation, ViolationSubject, record_auth_violation,
};
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::security::permission::parse_permission;
use crate::control::state::SharedState;

use super::guards::scoped_auth_user_key;

/// Resolve the most restrictive account status across `auth_ctx` and `state.auth_users`.
pub fn effective_account_status(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    auth_ctx: &AuthContext,
) -> AuthStatus {
    let (_, scoped_key) = scoped_auth_user_key(identity);
    match state.auth_users.get_status(&scoped_key) {
        Some(store_status) => auth_ctx.status.most_restrictive(store_status),
        None => auth_ctx.status,
    }
}

/// Enforce account status (`Active`, `ReadOnly`, `Restricted`, `Suspended`, `Banned`)
/// for an incoming request operation.
pub fn check_account_status_for_operation(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    auth_ctx: &AuthContext,
    peer_addr: &str,
    operation: &str,
) -> crate::Result<()> {
    let status = effective_account_status(state, identity, auth_ctx);
    match status {
        AuthStatus::Active => Ok(()),
        AuthStatus::Suspended
        | AuthStatus::Banned
        | AuthStatus::PendingVerification
        | AuthStatus::PendingDeletion
        | AuthStatus::Deactivated => Err(deny_account_status(
            state,
            identity,
            peer_addr,
            &format!("auth user '{}' denied: account {status}", identity.username),
            format!("account {status}"),
        )),
        AuthStatus::ReadOnly => {
            if is_mutating_operation(operation) {
                Err(deny_account_status(
                    state,
                    identity,
                    peer_addr,
                    &format!(
                        "read-only user '{}' denied mutating operation '{operation}'",
                        identity.username
                    ),
                    format!("account {status} does not allow write operations"),
                ))
            } else {
                Ok(())
            }
        }
        AuthStatus::Restricted => {
            if is_mutating_operation(operation) {
                return Err(deny_account_status(
                    state,
                    identity,
                    peer_addr,
                    &format!(
                        "restricted user '{}' denied mutating operation '{operation}'",
                        identity.username
                    ),
                    format!("account {status} does not allow write operations"),
                ));
            }
            let grants = resolve_restriction_grants(state, auth_ctx);
            if !restriction_allows_operation(&grants, operation) {
                return Err(deny_account_status(
                    state,
                    identity,
                    peer_addr,
                    &format!(
                        "restricted user '{}' denied operation '{operation}': missing scope",
                        identity.username
                    ),
                    format!("restricted account lacks scope for '{operation}'"),
                ));
            }
            Ok(())
        }
    }
}

/// Enforce that the caller's effective account status permits write operations (`Active` only).
pub fn check_write_status(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    auth_ctx: &AuthContext,
    peer_addr: &str,
) -> crate::Result<()> {
    check_account_status_for_operation(state, identity, auth_ctx, peer_addr, "write")
}

/// Enforce `Restricted` collection-level scope grants and write-status restriction.
pub fn check_restricted_collection_access(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    auth_ctx: &AuthContext,
    peer_addr: &str,
    collection: &str,
    permission: Permission,
) -> crate::Result<()> {
    let status = effective_account_status(state, identity, auth_ctx);
    if status.is_blocked() {
        return Err(deny_account_status(
            state,
            identity,
            peer_addr,
            &format!("auth user '{}' denied: account {status}", identity.username),
            format!("account {status}"),
        ));
    }
    if !status.allows_write() && is_write_permission(permission) {
        return Err(deny_account_status(
            state,
            identity,
            peer_addr,
            &format!(
                "user '{}' with status {status} denied {:?} on '{collection}'",
                identity.username, permission
            ),
            format!("account {status} does not allow write operations"),
        ));
    }
    if status == AuthStatus::Restricted {
        let grants = resolve_restriction_grants(state, auth_ctx);
        if !restriction_grants_cover(&grants, permission, Some(collection)) {
            return Err(deny_account_status(
                state,
                identity,
                peer_addr,
                &format!(
                    "restricted user '{}' lacks {:?} scope on '{collection}'",
                    identity.username, permission
                ),
                format!(
                    "restricted account lacks {:?} scope on '{collection}'",
                    permission
                ),
            ));
        }
    }
    Ok(())
}

/// Enforce API key scope ceiling at request admission.
pub fn check_api_key_scope_admission(
    identity: &AuthenticatedIdentity,
    operation: &str,
) -> crate::Result<()> {
    if identity.api_key_scopes.is_none() {
        return Ok(());
    }
    let any_perm = [
        Permission::Read,
        Permission::Write,
        Permission::Create,
        Permission::Drop,
        Permission::Alter,
        Permission::Admin,
        Permission::Monitor,
        Permission::Execute,
        Permission::Backup,
    ];
    let required: &[Permission] = match operation {
        "point_put" | "kv_put" | "crdt_apply" | "write" | "insert" | "update" | "delete"
        | "promql_write" => &[Permission::Write],
        "ddl" | "auth_exchange_key" => &[
            Permission::Write,
            Permission::Create,
            Permission::Alter,
            Permission::Drop,
            Permission::Admin,
        ],
        "copy_from" => &[Permission::Write, Permission::Backup, Permission::Admin],
        "point_get"
        | "kv_get"
        | "stream_poll"
        | "cdc_poll"
        | "text_search"
        | "hybrid_search"
        | "graph_path"
        | "aggregate"
        | "promql_query"
        | "promql_query_range"
        | "promql_metadata"
        | "promql_series"
        | "promql_labels"
        | "promql_label_values" => &[Permission::Read],
        "document_scan" | "kv_scan" | "vector_search" | "graph_hop" => &[
            Permission::Read,
            Permission::Write,
            Permission::Create,
            Permission::Alter,
            Permission::Drop,
            Permission::Admin,
        ],
        "status" => &[Permission::Read, Permission::Monitor, Permission::Admin],
        _ => &any_perm,
    };
    if required
        .iter()
        .any(|&perm| identity.allows_api_key_scope(perm, None))
    {
        Ok(())
    } else {
        Err(crate::Error::RejectedAuthz {
            tenant_id: identity.tenant_id,
            resource: format!("API key scope denies operation '{operation}'"),
        })
    }
}

fn deny_account_status(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    peer_addr: &str,
    detail: &str,
    resource: String,
) -> crate::Error {
    record_auth_violation(
        state,
        AuthViolation {
            subject: ViolationSubject::AuditOnly,
            tenant_id: Some(identity.tenant_id),
            source: peer_addr,
            detail,
        },
    );
    crate::Error::RejectedAuthz {
        tenant_id: identity.tenant_id,
        resource,
    }
}

fn is_mutating_operation(operation: &str) -> bool {
    matches!(
        operation,
        "point_put"
            | "kv_put"
            | "crdt_apply"
            | "auth_exchange_key"
            | "write"
            | "insert"
            | "update"
            | "delete"
            | "ddl"
            | "copy_from"
            | "promql_write"
    )
}

fn is_write_permission(permission: Permission) -> bool {
    matches!(
        permission,
        Permission::Write
            | Permission::Create
            | Permission::Drop
            | Permission::Alter
            | Permission::Admin
    )
}

fn resolve_restriction_grants(
    state: &SharedState,
    auth_ctx: &AuthContext,
) -> Vec<(Option<Permission>, String)> {
    let mut grants = Vec::new();
    for entry in auth_ctx.restricted_scope_entries() {
        let defined = state.scope_defs.resolve(entry);
        if !defined.is_empty() {
            for (perm_str, coll) in defined {
                if perm_str == "*" {
                    grants.push((None, coll));
                } else if let Some(perm) = parse_permission(&perm_str) {
                    grants.push((Some(perm), coll));
                }
            }
        } else if let Some((perm_str, coll)) = entry.split_once(':') {
            let perm_str = perm_str.trim();
            let coll = coll.trim();
            if coll.is_empty() {
                continue;
            }
            if perm_str == "*" {
                grants.push((None, coll.to_string()));
            } else if let Some(perm) = parse_permission(perm_str) {
                grants.push((Some(perm), coll.to_string()));
            }
        }
    }
    grants
}

fn restriction_grants_cover(
    grants: &[(Option<Permission>, String)],
    permission: Permission,
    collection: Option<&str>,
) -> bool {
    grants.iter().any(|(perm_opt, coll)| {
        perm_opt.is_none_or(|p| p == permission)
            && match collection {
                None => true,
                Some(target) => coll == "*" || coll == target,
            }
    })
}

fn restriction_allows_operation(grants: &[(Option<Permission>, String)], operation: &str) -> bool {
    let allowed_perms: &[Permission] = match operation {
        "status" => &[Permission::Read, Permission::Monitor, Permission::Admin],
        "admit_door" | "sql" | "auth_session_create" | "auth_session_delete" | "native_op" => &[
            Permission::Read,
            Permission::Execute,
            Permission::Backup,
            Permission::Monitor,
            Permission::Admin,
        ],
        _ => &[Permission::Read],
    };
    allowed_perms
        .iter()
        .any(|&perm| restriction_grants_cover(grants, perm, None))
}

#[cfg(test)]
#[path = "status_guards_tests.rs"]
mod tests;
