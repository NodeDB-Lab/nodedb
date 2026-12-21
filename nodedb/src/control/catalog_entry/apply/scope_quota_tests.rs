use super::*;
use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::catalog_entry::{apply, decode, encode};

fn open_catalog() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (dir, catalog)
}

fn sample() -> StoredScopeQuota {
    StoredScopeQuota {
        scope_name: "ops:all".to_string(),
        max_tokens: 1_000_000,
        period_secs: 2_592_000,
        enforcement: "hard".to_string(),
        warning_threshold: 0.75,
    }
}

#[test]
fn put_scope_quota_roundtrips_through_codec() {
    let entry = CatalogEntry::PutScopeQuota(Box::new(sample()));
    let decoded = decode(&encode(&entry).unwrap()).unwrap();
    match decoded {
        CatalogEntry::PutScopeQuota(stored) => assert_eq!(*stored, sample()),
        other => panic!("unexpected variant: {}", other.kind()),
    }
}

#[test]
fn delete_scope_quota_roundtrips_through_codec() {
    let entry = CatalogEntry::DeleteScopeQuota {
        scope_name: "ops:all".to_string(),
    };
    let decoded = decode(&encode(&entry).unwrap()).unwrap();
    match decoded {
        CatalogEntry::DeleteScopeQuota { scope_name } => assert_eq!(scope_name, "ops:all"),
        other => panic!("unexpected variant: {}", other.kind()),
    }
}

#[test]
fn apply_writes_and_removes_the_scope_quota_row() {
    let (_dir, catalog) = open_catalog();
    apply::apply_to(&CatalogEntry::PutScopeQuota(Box::new(sample())), &catalog).unwrap();
    let stored = catalog.load_all_scope_quotas().unwrap();
    assert_eq!(stored, vec![sample()]);

    apply::apply_to(
        &CatalogEntry::DeleteScopeQuota {
            scope_name: "ops:all".to_string(),
        },
        &catalog,
    )
    .unwrap();
    assert!(catalog.load_all_scope_quotas().unwrap().is_empty());
}

#[test]
fn apply_skips_the_validation_the_leader_already_ran() {
    let (_dir, catalog) = open_catalog();
    // `hrad` fails `QuotaEnforcement::parse`; apply must still write it.
    let record = StoredScopeQuota {
        enforcement: "hrad".to_string(),
        ..sample()
    };
    put(&record, &catalog).expect("apply put_scope_quota");
    assert_eq!(catalog.load_all_scope_quotas().unwrap(), vec![record]);
}

#[test]
fn deleting_an_absent_scope_quota_is_a_noop() {
    let (_dir, catalog) = open_catalog();
    delete("never-defined", &catalog).expect("delete absent scope quota");
}
