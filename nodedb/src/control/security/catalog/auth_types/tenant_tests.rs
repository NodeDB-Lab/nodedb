use super::*;

/// A four-field tenant row without `admin_username`.
#[derive(zerompk::ToMessagePack)]
struct TenantWithoutAdmin {
    tenant_id: u64,
    name: String,
    created_at: u64,
    is_active: bool,
}

#[test]
fn a_row_without_admin_is_refused() {
    let bytes = zerompk::to_msgpack_vec(&TenantWithoutAdmin {
        tenant_id: 7,
        name: "acme".to_string(),
        created_at: 11,
        is_active: true,
    })
    .unwrap();

    assert!(zerompk::from_msgpack::<StoredTenant>(&bytes).is_err());
}

#[test]
fn a_full_row_round_trips() {
    let tenant = StoredTenant {
        tenant_id: 7,
        name: "acme".to_string(),
        created_at: 11,
        is_active: true,
        admin_username: "admin".to_string(),
    };
    let bytes = zerompk::to_msgpack_vec(&tenant).unwrap();
    assert_eq!(
        zerompk::from_msgpack::<StoredTenant>(&bytes).unwrap(),
        tenant
    );
}
