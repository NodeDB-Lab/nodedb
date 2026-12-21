use super::*;

fn row(db: u64, tenant_id: u64, provider: &str) -> EncryptedFcmProvider {
    EncryptedFcmProvider {
        database_id: DatabaseId::new(db),
        tenant_id,
        provider: provider.into(),
        project_id: "demo-project".into(),
        client_email: "fcm@demo.iam.gserviceaccount.com".into(),
        private_key_id: "kid-1".into(),
        sealed_private_key_pem: vec![1, 2, 3, 4],
        updated_at_ms: 100,
    }
}

#[test]
fn push_provider_rows_round_trip() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    catalog.put_push_provider(&row(1, 10, "fcm")).expect("put");
    catalog.put_push_provider(&row(2, 10, "fcm")).expect("put");
    assert_eq!(
        catalog
            .get_push_provider(DatabaseId::new(1), 10, "fcm")
            .expect("get"),
        Some(row(1, 10, "fcm"))
    );
    assert_eq!(
        catalog
            .list_push_providers(DatabaseId::new(1), 10)
            .expect("list")
            .len(),
        1
    );
    assert_eq!(
        catalog.list_all_push_providers().expect("list all").len(),
        2
    );
    assert!(
        catalog
            .delete_push_provider(DatabaseId::new(1), 10, "fcm")
            .expect("delete")
    );
    assert!(
        !catalog
            .delete_push_provider(DatabaseId::new(1), 10, "fcm")
            .expect("delete again")
    );
    assert_eq!(
        catalog
            .get_push_provider(DatabaseId::new(1), 10, "fcm")
            .expect("get"),
        None
    );
}
