use super::*;

#[test]
fn pseudo_keys_are_scoped_per_tenant() {
    assert_ne!(
        permission_tree_version_key(1),
        permission_tree_version_key(2)
    );
    assert_ne!(rls_version_key(1), rls_version_key(2));
    assert_ne!(permission_tree_version_key(1), rls_version_key(1));
}

#[test]
fn array_key_round_trips_only_in_its_scope() {
    let key = array_version_key(7, 3, "scene");
    assert_eq!(array_of_key(&key, 7, 3), Some("scene"));
    assert_eq!(array_of_key(&key, 7, 4), None);
    assert_eq!(array_of_key(&key, 8, 3), None);
    assert_eq!(
        array_of_key(&continuous_aggregate_version_key(7, 3, "scene"), 7, 3),
        None
    );
}
