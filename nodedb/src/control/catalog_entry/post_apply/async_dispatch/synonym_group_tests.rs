use super::*;

fn stored() -> StoredSynonymGroup {
    StoredSynonymGroup {
        database_id: 7,
        tenant_id: 3,
        name: "db_terms".to_string(),
        terms: vec!["database".to_string(), "db".to_string()],
        created_at: 42,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

/// The fan-out carries the group's own database, so a group created in one
/// database never installs itself in another's cores.
#[test]
fn the_fanout_carries_the_groups_own_database() {
    let entry = stored();
    let fanout = target(&entry);
    assert_eq!(fanout.database_id, 7);
    assert_eq!(fanout.tenant_id, 3);
    assert_eq!(fanout.detail, "db_terms");
    assert_eq!(fanout.collection, SYNONYM_SENTINEL_COLLECTION);
}

/// The delete fan-out addresses the same database the put fan-out
/// installed under, so a DROP reaches the group the CREATE made.
#[test]
fn delete_targets_the_database_that_holds_the_group() {
    let entry = stored();
    let put = target(&entry);
    let delete = fanout_for(entry.database_id, entry.tenant_id, &entry.name);
    assert_eq!(put.database_id, delete.database_id);
    assert_eq!(put.tenant_id, delete.tenant_id);
    assert_eq!(put.detail, delete.detail);
}
