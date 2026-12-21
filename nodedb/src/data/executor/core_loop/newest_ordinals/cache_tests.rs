use super::*;

fn key(collection: &str, vshard: u32) -> SliceKey {
    SliceKey {
        vshard: VShardId::new(vshard),
        db: DatabaseId::DEFAULT,
        tenant: TenantId::new(1),
        collection: Box::from(collection),
    }
}

#[test]
fn a_raise_moves_known_values_only() {
    let mut cache = NewestOrdinals::default();
    cache.raise(&key("c", 3), 50);
    assert_eq!(cache.slice(&key("c", 3)), None, "unknown stays unknown");

    cache.set_slice(key("c", 3), None);
    cache.set_vshard(VShardId::new(3), Some(10));
    cache.raise(&key("c", 3), 50);
    assert_eq!(cache.slice(&key("c", 3)), Some(Some(50)));
    assert_eq!(cache.vshard(VShardId::new(3)), Some(Some(50)));

    cache.raise(&key("c", 3), 20);
    assert_eq!(
        cache.slice(&key("c", 3)),
        Some(Some(50)),
        "an older version never lowers the newest"
    );
}

#[test]
fn forgetting_a_collection_forgets_its_slices_and_their_vshards() {
    let mut cache = NewestOrdinals::default();
    cache.set_slice(key("c", 3), Some(5));
    cache.set_slice(key("c", 4), Some(6));
    cache.set_slice(key("d", 5), Some(7));
    for v in [3, 4, 5, 9] {
        cache.set_vshard(VShardId::new(v), Some(1));
    }
    cache.forget_collection(DatabaseId::DEFAULT, TenantId::new(1), "c", VShardId::new(9));
    assert_eq!(cache.slice(&key("c", 3)), None);
    assert_eq!(cache.slice(&key("c", 4)), None);
    assert_eq!(cache.slice(&key("d", 5)), Some(Some(7)));
    assert_eq!(cache.vshard(VShardId::new(3)), None);
    assert_eq!(cache.vshard(VShardId::new(9)), None);
    assert_eq!(cache.vshard(VShardId::new(5)), Some(Some(1)));
}

#[test]
fn a_qualified_name_names_its_database() {
    assert_eq!(
        collection_vshard(DatabaseId::new(7), "7/orders").unwrap(),
        nodedb_types::CollectionKey::from_bare(DatabaseId::new(7), "orders").vshard()
    );
}
