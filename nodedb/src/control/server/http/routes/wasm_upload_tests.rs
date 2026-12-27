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
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    let mut held = StoredFunction::wasm_for_test("f", Some("old".into()), None);
    held.descriptor_version = 3;
    catalog.put_function(&held).expect("put");
    let mut checked = held.clone();
    checked.wasm_hash = Some("new".into());
    assert!(refuse_changed(&catalog, &checked).is_ok());

    let conflicts = |catalog: &SystemCatalog| {
        matches!(
            refuse_changed(catalog, &checked),
            Err(ApiError::HttpStatus(409, _))
        )
    };
    held.descriptor_version = 4;
    catalog.put_function(&held).expect("alter");
    assert!(conflicts(&catalog), "altered");

    held.descriptor_version = 3;
    held.modification_hlc = nodedb_types::Hlc::new(9, 0);
    catalog.put_function(&held).expect("recreate");
    assert!(conflicts(&catalog), "recreated");

    let empty = SystemCatalog::open_in_memory().expect("catalog");
    assert!(conflicts(&empty), "dropped");
}
