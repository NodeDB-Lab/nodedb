use super::*;
use crate::types::TenantId;

fn identity(tenant_id: u64, roles: Vec<Role>, is_superuser: bool) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        1,
        "test",
        TenantId::new(tenant_id),
        roles,
        is_superuser,
        None,
        AuthenticatedIdentity::default_database_set(is_superuser),
    )
}

#[test]
fn redaction_scope_requires_admin_and_reserves_cross_tenant_for_superusers() {
    let ordinary = identity(7, Vec::new(), false);
    let admin = identity(7, vec![Role::TenantAdmin], false);
    let superuser = identity(7, Vec::new(), true);

    assert_eq!(
        authorize_redaction_scope(&ordinary, None)
            .unwrap_err()
            .sqlstate,
        "42501"
    );
    assert_eq!(
        authorize_redaction_scope(&admin, None).expect("own tenant"),
        7
    );
    assert_eq!(
        authorize_redaction_scope(&admin, Some(8))
            .unwrap_err()
            .sqlstate,
        "42501"
    );
    assert_eq!(
        authorize_redaction_scope(&superuser, Some(8)).expect("superuser"),
        8
    );
}
