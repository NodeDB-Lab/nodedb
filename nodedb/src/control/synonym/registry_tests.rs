use super::*;

fn group(database_id: u64, tenant_id: u64, name: &str, term: &str) -> StoredSynonymGroup {
    StoredSynonymGroup {
        database_id,
        tenant_id,
        name: name.into(),
        terms: vec![term.into()],
        created_at: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

/// `exists` answers per database, so a CREATE of the same name in a second
/// database is not refused as a duplicate. Drop the `database_id` segment
/// from the key and this fails.
#[test]
fn a_group_in_one_database_does_not_block_the_same_name_in_another() {
    let reg = SynonymRegistry::new();
    reg.register(group(1, 7, "colours", "red"));

    assert!(reg.exists(1, 7, "colours"));
    assert!(
        !reg.exists(2, 7, "colours"),
        "the second database has no such group, so CREATE must be accepted"
    );

    reg.register(group(2, 7, "colours", "blue"));
    assert_eq!(reg.get(1, 7, "colours").unwrap().terms, vec!["red"]);
    assert_eq!(reg.get(2, 7, "colours").unwrap().terms, vec!["blue"]);

    assert!(reg.unregister(1, 7, "colours"));
    assert!(!reg.exists(1, 7, "colours"));
    assert!(
        reg.exists(2, 7, "colours"),
        "the other database keeps its group"
    );
}

#[test]
fn list_for_tenant_is_scoped_to_one_database() {
    let reg = SynonymRegistry::new();
    reg.register(group(1, 7, "a", "x"));
    reg.register(group(1, 7, "b", "y"));
    reg.register(group(2, 7, "a", "z"));

    assert_eq!(reg.list_for_tenant(1, 7).len(), 2);
    assert_eq!(reg.list_for_tenant(2, 7).len(), 1);
}
