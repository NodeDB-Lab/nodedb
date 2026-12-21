use super::*;

fn inventory_of(objects: &[(u64, u64, &str)]) -> Inventory {
    let mut inventory = Inventory::default();
    for (database, tenant, name) in objects {
        inventory.collections.insert(
            (*database, *tenant, (*name).to_string()),
            StoredCollection::stamped_for_test(*tenant, name, "owner"),
        );
    }
    inventory
}

#[test]
fn an_object_that_changed_database_marks_its_source_scope() {
    let before = inventory_of(&[(70, 5, "orders"), (70, 6, "users"), (72, 5, "kept")]);
    let after = inventory_of(&[(71, 5, "orders"), (70, 6, "users"), (72, 5, "kept")]);

    let scopes = before.moved_tenant_scopes(&after);

    assert_eq!(scopes, HashSet::from([(70, 5)]));
}

#[test]
fn a_plain_drop_marks_no_scope() {
    let before = inventory_of(&[(70, 5, "orders")]);
    let after = inventory_of(&[]);

    assert!(before.moved_tenant_scopes(&after).is_empty());
}
