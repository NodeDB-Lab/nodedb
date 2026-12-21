use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::audit::AuditEvent;
use crate::control::security::identity::{AuthMethod, Role};
use crate::types::TenantId;
use crate::wal::WalManager;

fn state(dir: &tempfile::TempDir) -> Arc<SharedState> {
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("roles.wal")).expect("open WAL"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    SharedState::new(dispatcher, wal).expect("shared state")
}

fn external(tenant: u64, roles: Vec<Role>) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        7,
        "idp-alice",
        TenantId::new(tenant),
        AuthMethod::OidcBearer,
        roles,
        None,
        AuthenticatedIdentity::default_database_set(false),
    )
}

fn auth_failures(state: &SharedState) -> Vec<String> {
    state
        .audit
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .query_by_event(&AuditEvent::AuthFailure)
        .into_iter()
        .map(|entry| entry.detail.clone())
        .collect()
}

#[test]
fn an_undefined_claimed_role_refuses_the_login() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = state(&dir);
    let identity = external(5, vec![Role::ReadOnly, Role::Custom("ghost".into())]);

    match refuse_undefined_roles(&state, &identity) {
        Err(crate::Error::ExternalRoleUndefined {
            subject,
            role,
            tenant_id,
        }) => {
            assert_eq!(subject, "idp-alice");
            assert_eq!(role, "ghost");
            assert_eq!(tenant_id, 5);
        }
        other => panic!("expected ExternalRoleUndefined, got {other:?}"),
    }
    let failures = auth_failures(&state);
    assert!(
        failures.is_empty(),
        "the bearer route records the refusal, so the policy writes nothing: {failures:?}"
    );
}

#[test]
fn a_defined_role_of_the_bound_tenant_is_accepted() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = state(&dir);
    state
        .roles
        .create_role("analyst", TenantId::new(5), None, None)
        .expect("create role");

    refuse_undefined_roles(
        &state,
        &external(5, vec![Role::ReadWrite, Role::Custom("analyst".into())]),
    )
    .expect("a defined role is accepted");
    assert!(auth_failures(&state).is_empty());
}

#[test]
fn a_role_defined_only_in_another_tenant_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = state(&dir);
    state
        .roles
        .create_role("analyst", TenantId::new(5), None, None)
        .expect("create role");

    assert!(matches!(
        refuse_undefined_roles(&state, &external(6, vec![Role::Custom("analyst".into())])),
        Err(crate::Error::ExternalRoleUndefined { .. })
    ));
}
