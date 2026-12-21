use nodedb_array::types::ArrayId;
use nodedb_types::{DatabaseId, Hlc, TenantId};

use super::*;

const TENANT: u64 = 3;

fn array(db: u64, name: &str, incarnation: Hlc) -> (ObjectKey, ArrayCatalogEntry) {
    let entry = ArrayCatalogEntry {
        array_id: ArrayId::in_database(TenantId::new(TENANT), DatabaseId::new(db), name),
        name: name.to_string(),
        schema_msgpack: Vec::new(),
        schema_hash: 7,
        created_at_ms: 0,
        prefix_bits: 8,
        audit_retain_ms: None,
        minimum_audit_retain_ms: None,
        modification_hlc: incarnation,
        incarnation,
    };
    ((db, TENANT, name.to_string()), entry)
}

#[test]
fn a_moved_compaction_point_is_owed_and_a_held_one_is_not() {
    let key = |name: &str| (2, TENANT, name.to_string());
    let before = HashMap::from([
        (key("held"), "{\"1\":4}".to_string()),
        (key("behind"), "{\"1\":4}".to_string()),
    ]);
    let after = HashMap::from([
        (key("held"), "{\"1\":4}".to_string()),
        (key("behind"), "{\"1\":9}".to_string()),
        (key("new"), "{\"1\":2}".to_string()),
    ]);
    let mut owed: Vec<(String, String)> = owed_compactions(&before, &after)
        .into_iter()
        .map(|row| (row.collection, row.target_version_json))
        .collect();
    owed.sort();
    assert_eq!(
        owed,
        vec![
            ("behind".to_string(), "{\"1\":9}".to_string()),
            ("new".to_string(), "{\"1\":2}".to_string()),
        ]
    );
}

#[test]
fn a_move_keeps_the_incarnation() {
    let (key, entry) = array(1, "grid", Hlc::new(10, 0));
    let before = HashMap::from([(key.clone(), entry.clone())]);
    let after = HashMap::from([array(2, "grid", Hlc::new(10, 0))]);
    assert_eq!(move_target(&key, &entry, &before, &after), Some(2));
}

#[test]
fn a_same_named_array_in_another_database_is_not_a_move() {
    let (key, entry) = array(1, "grid", Hlc::new(10, 0));
    let before = HashMap::from([(key.clone(), entry.clone())]);
    let after = HashMap::from([array(2, "grid", Hlc::new(11, 0))]);
    assert_eq!(move_target(&key, &entry, &before, &after), None);
}

#[test]
fn an_unstamped_array_is_never_a_move() {
    let (key, entry) = array(1, "grid", Hlc::ZERO);
    let before = HashMap::from([(key.clone(), entry.clone())]);
    let after = HashMap::from([array(2, "grid", Hlc::ZERO)]);
    assert_eq!(move_target(&key, &entry, &before, &after), None);
}
