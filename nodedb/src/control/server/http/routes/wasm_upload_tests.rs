use super::*;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::types::{DatabaseId, TenantId};

fn identity(roles: Vec<Role>, databases: DatabaseSet) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        7,
        "writer",
        TenantId::new(9),
        AuthMethod::ApiKey,
        roles,
        Some(DatabaseId::DEFAULT),
        databases,
    )
}

#[test]
fn unauthorized_identity_is_rejected_before_catalog_or_proposal() {
    let identity = identity(
        vec![Role::ReadWrite],
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    );

    assert!(matches!(
        require_tenant_admin_for_database(&identity, DatabaseId::DEFAULT),
        Err(ApiError::Forbidden(_))
    ));
}

#[test]
fn tenant_admin_cannot_bypass_selected_database_scope() {
    let identity = identity(
        vec![Role::TenantAdmin],
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    );

    assert!(matches!(
        require_tenant_admin_for_database(&identity, DatabaseId::new(42)),
        Err(ApiError::Forbidden(_))
    ));
}

#[test]
fn oversized_module_is_rejected_by_handler_defense_in_depth_limit() {
    let body = Bytes::from(vec![0; MAX_WASM_MODULE_BYTES + 1]);

    assert!(matches!(
        reject_oversized_body(&body),
        Err(ApiError::HttpStatus(413, _))
    ));
}

#[test]
fn an_upload_goes_out_only_over_the_row_it_was_checked_against() {
    let mut checked = StoredFunction::wasm_for_test("f", Some("old".into()), None);
    checked.descriptor_version = 3;
    let mut current = checked.clone();
    checked.wasm_hash = Some("new".into());
    assert!(is_same_definition(&checked, Some(&current)));

    current.descriptor_version = 4;
    assert!(!is_same_definition(&checked, Some(&current)), "altered");
    current.descriptor_version = 3;
    current.modification_hlc = nodedb_types::Hlc::new(9, 0);
    assert!(!is_same_definition(&checked, Some(&current)), "recreated");
    assert!(!is_same_definition(&checked, None), "dropped");
}
