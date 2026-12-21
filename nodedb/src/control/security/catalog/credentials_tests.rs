use super::*;
use crate::control::security::source_credential::CredentialKind;

fn row(tenant_id: u64, name: &str) -> StoredCredential {
    StoredCredential {
        tenant_id,
        name: name.into(),
        kind: CredentialKind::Bearer,
        sealed: vec![1, 2, 3],
        owner: "nodedb".into(),
        created_at_ms: 1,
    }
}

#[test]
fn rows_round_trip_per_tenant() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    catalog.put_credential(&row(1, "b")).expect("put");
    catalog.put_credential(&row(1, "a")).expect("put");
    catalog.put_credential(&row(12, "c")).expect("put");
    let names: Vec<String> = catalog
        .list_credentials(1)
        .expect("list")
        .into_iter()
        .map(|c| c.name)
        .collect();
    assert_eq!(names, vec!["a".to_string(), "b".to_string()]);
    assert_eq!(
        catalog.get_credential(1, "a").expect("get"),
        Some(row(1, "a"))
    );
    assert!(catalog.delete_credential(1, "a").expect("delete"));
    assert!(!catalog.delete_credential(1, "a").expect("delete"));
    assert_eq!(catalog.get_credential(1, "a").expect("get"), None);
}
