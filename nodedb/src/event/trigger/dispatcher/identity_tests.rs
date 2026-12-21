use super::*;

#[test]
fn trigger_identity_is_superuser() {
    let id = trigger_identity(TenantId::new(5));
    assert!(id.is_superuser());
    assert_eq!(id.tenant_id, TenantId::new(5));
}
