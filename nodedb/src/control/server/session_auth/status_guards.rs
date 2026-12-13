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
        | AuthStatus::PendingDeletion => Err(deny_account_status(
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
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use nodedb_types::DatabaseId;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::apikey::KeyScope;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::control::security::jit::auth_user::{
        AuthUserRecord, LOCAL_PROVIDER, namespaced_auth_user_key,
    };
    use crate::types::TenantId;
    use crate::wal::WalManager;

    fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("create test directory");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("construct shared state");
        (state, dir)
    }

    fn identity(user_id: u64) -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_regular(
            user_id,
            "alice",
            TenantId::new(1),
            AuthMethod::ScramSha256,
            vec![Role::ReadWrite],
            None,
            DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
        )
    }

    #[test]
    fn read_only_status_permits_reads_and_blocks_writes_from_auth_users_and_context() {
        let (state, _dir) = test_state();
        let id = identity(51);
        state
            .auth_users
            .upsert(AuthUserRecord {
                id: namespaced_auth_user_key(1, LOCAL_PROVIDER, "51"),
                username: "alice".into(),
                email: String::new(),
                tenant_id: 1,
                provider: LOCAL_PROVIDER.into(),
                first_seen: 0,
                last_seen: 0,
                is_active: true,
                status: AuthStatus::ReadOnly,
                is_external: false,
                synced_claims: HashMap::new(),
                escalation_suspensions: 0,
            })
            .expect("seed read_only auth user");

        let ctx = AuthContext::from_identity(&id, "s_ro".into());
        assert_eq!(
            effective_account_status(&state, &id, &ctx),
            AuthStatus::ReadOnly
        );
        assert!(
            check_account_status_for_operation(&state, &id, &ctx, "127.0.0.1", "point_get").is_ok()
        );
        assert!(
            check_account_status_for_operation(&state, &id, &ctx, "127.0.0.1", "point_put")
                .is_err()
        );
        assert!(
            check_account_status_for_operation(&state, &id, &ctx, "127.0.0.1", "kv_put").is_err()
        );
        assert!(check_write_status(&state, &id, &ctx, "127.0.0.1").is_err());
    }

    #[test]
    fn restricted_status_enforces_write_ban_and_scope_ceiling() {
        let (state, _dir) = test_state();
        let id = identity(52);
        state
            .scope_defs
            .define(
                "orders:read",
                vec![("read".into(), "orders".into())],
                vec![],
                "admin",
            )
            .expect("define scope");

        let mut no_scopes_ctx = AuthContext::from_identity(&id, "s_res_empty".into());
        no_scopes_ctx.status = AuthStatus::Restricted;
        // Fails closed without scopes.
        assert!(
            check_account_status_for_operation(
                &state,
                &id,
                &no_scopes_ctx,
                "127.0.0.1",
                "point_get"
            )
            .is_err()
        );
        assert!(check_write_status(&state, &id, &no_scopes_ctx, "127.0.0.1").is_err());

        let mut scoped_ctx = AuthContext::from_identity(&id, "s_res_scoped".into());
        scoped_ctx.status = AuthStatus::Restricted;
        scoped_ctx.permissions = vec!["orders:read".into()];

        assert!(
            check_account_status_for_operation(&state, &id, &scoped_ctx, "127.0.0.1", "point_get")
                .is_ok()
        );
        assert!(
            check_account_status_for_operation(&state, &id, &scoped_ctx, "127.0.0.1", "point_put")
                .is_err()
        );
        assert!(
            check_restricted_collection_access(
                &state,
                &id,
                &scoped_ctx,
                "127.0.0.1",
                "orders",
                Permission::Read,
            )
            .is_ok()
        );
        assert!(
            check_restricted_collection_access(
                &state,
                &id,
                &scoped_ctx,
                "127.0.0.1",
                "secrets",
                Permission::Read,
            )
            .is_err()
        );
        assert!(
            check_restricted_collection_access(
                &state,
                &id,
                &scoped_ctx,
                "127.0.0.1",
                "orders",
                Permission::Write,
            )
            .is_err()
        );
    }

    #[test]
    fn api_key_scope_admission_blocks_unauthorized_operations() {
        let read_only_key = identity(53).with_api_key_scopes(vec![KeyScope {
            permission: "read".into(),
            collection: "orders".into(),
        }]);
        assert!(check_api_key_scope_admission(&read_only_key, "point_get").is_ok());
        assert!(check_api_key_scope_admission(&read_only_key, "kv_get").is_ok());
        assert!(check_api_key_scope_admission(&read_only_key, "point_put").is_err());
        assert!(check_api_key_scope_admission(&read_only_key, "kv_put").is_err());
        assert!(check_api_key_scope_admission(&read_only_key, "crdt_apply").is_err());
        assert!(check_api_key_scope_admission(&read_only_key, "auth_exchange_key").is_err());

        let write_only_key = identity(54).with_api_key_scopes(vec![KeyScope {
            permission: "write".into(),
            collection: "orders".into(),
        }]);
        assert!(check_api_key_scope_admission(&write_only_key, "point_put").is_ok());
        assert!(check_api_key_scope_admission(&write_only_key, "kv_get").is_err());
    }
}
