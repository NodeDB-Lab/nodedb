use super::*;

#[test]
fn a_borrowed_key_finds_the_owned_entry() {
    let mut map: hashbrown::HashMap<DocConfigKey, u8> = hashbrown::HashMap::new();
    map.insert(
        (DatabaseId::new(3), TenantId::new(7), "notes".to_string()),
        1,
    );
    let found = map.get(&DocConfigRef {
        database_id: DatabaseId::new(3),
        tenant_id: TenantId::new(7),
        collection: "notes",
    });
    assert_eq!(found, Some(&1));
    let other = map.get(&DocConfigRef {
        database_id: DatabaseId::new(3),
        tenant_id: TenantId::new(8),
        collection: "notes",
    });
    assert_eq!(other, None);
}
