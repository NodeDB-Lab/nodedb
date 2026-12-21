use super::*;
use crate::control::security::catalog::types::SystemCatalog;

fn make_catalog() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (dir, catalog)
}

fn group(database_id: u64, tenant_id: u64, name: &str, terms: &[&str]) -> StoredSynonymGroup {
    StoredSynonymGroup {
        database_id,
        tenant_id,
        name: name.into(),
        terms: terms.iter().map(|t| (*t).to_string()).collect(),
        created_at: 1000,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

#[test]
fn put_and_load() {
    let (_dir, cat) = make_catalog();
    cat.put_synonym_group(&group(2, 1, "db_terms", &["database", "db", "datastore"]))
        .unwrap();

    let all = cat.load_all_synonym_groups().unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].name, "db_terms");
    assert_eq!(all[0].terms.len(), 3);
}

#[test]
fn delete_synonym_group() {
    let (_dir, cat) = make_catalog();
    cat.put_synonym_group(&group(2, 1, "g1", &["a", "b"]))
        .unwrap();
    assert!(cat.delete_synonym_group(2, 1, "g1").unwrap());
    assert!(!cat.delete_synonym_group(2, 1, "g1").unwrap());
    assert!(cat.get_synonym_group(2, 1, "g1").unwrap().is_none());
}

#[test]
fn tenant_isolation() {
    let (_dir, cat) = make_catalog();
    cat.put_synonym_group(&group(2, 1, "g", &["a"])).unwrap();
    cat.put_synonym_group(&group(2, 2, "g", &["b"])).unwrap();

    let t1 = cat.load_synonym_groups_for_tenant(2, 1).unwrap();
    assert_eq!(t1.len(), 1);
    assert_eq!(t1[0].terms, vec!["a"]);

    let t2 = cat.load_synonym_groups_for_tenant(2, 2).unwrap();
    assert_eq!(t2.len(), 1);
    assert_eq!(t2[0].terms, vec!["b"]);
}

#[test]
fn load_in_database_excludes_another_database() {
    let (_dir, cat) = make_catalog();
    cat.put_synonym_group(&group(2, 1, "g", &["a"])).unwrap();
    cat.put_synonym_group(&group(2, 5, "g", &["b"])).unwrap();
    cat.put_synonym_group(&group(3, 1, "g", &["c"])).unwrap();

    assert_eq!(cat.load_synonym_groups_in_database(2).unwrap().len(), 2);
    assert_eq!(cat.load_synonym_groups_in_database(3).unwrap().len(), 1);
}

/// One name, two databases, one tenant: each database keeps its own group,
/// and a delete in one leaves the other whole. Drop the `database_id`
/// segment from the key and this fails.
#[test]
fn synonym_groups_of_one_database_survive_a_delete_in_another() {
    let (_dir, cat) = make_catalog();

    cat.put_synonym_group(&group(1, 7, "colours", &["red", "crimson"]))
        .unwrap();
    cat.put_synonym_group(&group(2, 7, "colours", &["blue", "azure"]))
        .unwrap();

    assert_eq!(
        cat.get_synonym_group(1, 7, "colours")
            .unwrap()
            .unwrap()
            .terms,
        vec!["red", "crimson"]
    );
    assert_eq!(
        cat.get_synonym_group(2, 7, "colours")
            .unwrap()
            .unwrap()
            .terms,
        vec!["blue", "azure"]
    );

    assert!(cat.delete_synonym_group(1, 7, "colours").unwrap());

    assert!(cat.get_synonym_group(1, 7, "colours").unwrap().is_none());
    assert_eq!(
        cat.get_synonym_group(2, 7, "colours")
            .unwrap()
            .unwrap()
            .terms,
        vec!["blue", "azure"],
        "the other database keeps its group"
    );
}
