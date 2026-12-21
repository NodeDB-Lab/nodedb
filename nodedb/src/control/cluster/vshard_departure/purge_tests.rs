use super::*;

#[test]
fn only_collections_homed_on_a_departed_vshard_are_named() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    let names = ["dp_a", "dp_b", "dp_c", "dp_d", "dp_e", "dp_f"];
    for name in names {
        let stored =
            crate::control::security::catalog::StoredCollection::stamped_for_test(1, name, "o");
        catalog
            .put_collection(DatabaseId::DEFAULT, &stored)
            .expect("put");
    }
    let home = |name: &str| {
        nodedb_cluster::routing::vshard_for_collection(CollectionKey::from_bare(
            DatabaseId::DEFAULT,
            name,
        ))
    };
    let departed = BTreeSet::from([home("dp_a")]);
    let named: Vec<String> = departed_collections(&catalog, &departed)
        .expect("collections")
        .into_iter()
        .map(|c| c.name)
        .collect();
    let expected: Vec<String> = names
        .iter()
        .filter(|name| home(name) == home("dp_a"))
        .map(|name| name.to_string())
        .collect();
    assert_eq!(named, expected);
    assert!(
        departed_collections(&catalog, &BTreeSet::new())
            .expect("none")
            .is_empty()
    );
}
