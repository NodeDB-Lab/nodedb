use nodedb_types::{CollectionKey, DatabaseId, Surrogate};

use super::PrefetchedSurrogates;

#[test]
fn answers_are_kept_per_collection_and_key() {
    let users = CollectionKey::from_bare(DatabaseId::DEFAULT, "users");
    let orders = CollectionKey::from_bare(DatabaseId::DEFAULT, "orders");
    let mut prefetched = PrefetchedSurrogates::default();
    prefetched.insert(users, b"alice", Some(Surrogate::new(7)));
    prefetched.insert(users, b"bob", None);

    assert_eq!(
        prefetched.get(users, b"alice"),
        Some(Some(Surrogate::new(7)))
    );
    assert_eq!(prefetched.bound(users, b"alice"), Some(Surrogate::new(7)));
    assert_eq!(prefetched.get(users, b"bob"), Some(None));
    assert_eq!(prefetched.bound(users, b"bob"), None);
    assert_eq!(prefetched.get(users, b"carol"), None);
    assert_eq!(prefetched.get(orders, b"alice"), None);
}

#[test]
fn fresh_identities_are_taken_in_draw_order_per_collection() {
    let users = CollectionKey::from_bare(DatabaseId::DEFAULT, "users");
    let orders = CollectionKey::from_bare(DatabaseId::DEFAULT, "orders");
    let mut prefetched = PrefetchedSurrogates::default();
    prefetched.push_fresh(users, (Surrogate::new(3), "3".to_string()));
    prefetched.push_fresh(users, (Surrogate::new(4), "4".to_string()));

    assert_eq!(prefetched.take_fresh(orders), None);
    assert_eq!(
        prefetched.take_fresh(users),
        Some((Surrogate::new(3), "3".to_string()))
    );
    assert_eq!(
        prefetched.take_fresh(users),
        Some((Surrogate::new(4), "4".to_string()))
    );
    assert_eq!(prefetched.take_fresh(users), None);
}

#[test]
fn a_rewound_pass_takes_the_same_fresh_identities_again() {
    let users = CollectionKey::from_bare(DatabaseId::DEFAULT, "users");
    let mut prefetched = PrefetchedSurrogates::default();
    prefetched.push_fresh(users, (Surrogate::new(3), "3".to_string()));
    prefetched.push_fresh(users, (Surrogate::new(4), "4".to_string()));
    assert_eq!(
        prefetched.take_fresh(users).map(|f| f.0),
        Some(Surrogate::new(3))
    );

    let mark = prefetched.fresh_mark();
    assert_eq!(
        prefetched.take_fresh(users).map(|f| f.0),
        Some(Surrogate::new(4))
    );
    prefetched.rewind_fresh(&mark);
    assert_eq!(
        prefetched.take_fresh(users).map(|f| f.0),
        Some(Surrogate::new(4))
    );
}

#[test]
fn array_keys_are_kept_per_row_batch_until_forgotten() {
    use nodedb_array::types::coord::value::CoordValue;

    use super::ArrayCellKeys;

    let scene = CollectionKey::from_bare(DatabaseId::DEFAULT, "scene");
    let rows = vec![1u8, 2];
    let other_rows = vec![1u8, 2];
    let mut prefetched = PrefetchedSurrogates::default();
    prefetched.keep_array_keys(
        scene,
        &rows,
        ArrayCellKeys {
            coords: vec![vec![CoordValue::Int64(1)], vec![CoordValue::Int64(2)]],
            pks: vec![b"a".to_vec(), b"b".to_vec()],
            surrogates: vec![Surrogate::new(4), Surrogate::new(5)],
        },
    );

    let kept = prefetched.array_keys(scene, &rows).expect("kept");
    assert_eq!(kept.pks[1], b"b".to_vec());
    assert_eq!(kept.surrogates[1], Surrogate::new(5));
    assert!(prefetched.array_keys(scene, &other_rows).is_none());
    assert!(prefetched.array_keys(scene, &rows[..1]).is_none());

    prefetched.forget_array_keys();
    assert!(prefetched.array_keys(scene, &rows).is_none());
}

#[test]
fn misses_are_kept_per_collection_until_taken() {
    let users = CollectionKey::from_bare(DatabaseId::DEFAULT, "users");
    let orders = CollectionKey::from_bare(DatabaseId::DEFAULT, "orders");
    let prefetched = PrefetchedSurrogates::default();
    prefetched.record_bind_miss(users, b"a");
    prefetched.record_bind_miss(users, b"a");
    prefetched.record_lookup_miss(orders, b"o");
    prefetched.record_fresh_miss(users);
    prefetched.record_fresh_miss(users);

    let misses = prefetched.take_misses();
    assert_eq!(misses.len(), 4);
    assert_eq!(misses.collection_names(), "orders, users");
    for (key, recorded) in misses.iter() {
        if key.name() == "users" {
            assert_eq!(recorded.binds.len(), 1);
            assert_eq!(recorded.fresh, 2);
        } else {
            assert!(recorded.lookups.contains(b"o".as_slice()));
        }
    }
    assert!(prefetched.take_misses().is_empty());
}
