use super::*;

fn gained(name: &str) -> CollectionChange {
    CollectionChange {
        gained: Some(name.into()),
        lost: None,
    }
}

fn lost(name: &str) -> CollectionChange {
    CollectionChange {
        gained: None,
        lost: Some(name.into()),
    }
}

#[test]
fn interest_counts_sessions_per_collection() {
    let mut interest = CollectionInterest::default();
    let db = DatabaseId::new(7);

    interest.apply(1, db, &gained("orders"));
    interest.apply(1, db, &gained("orders"));
    assert!(interest.any(1, db, "orders"));
    assert!(!interest.any(1, db, "users"));
    assert!(!interest.any(2, db, "orders"));
    assert!(!interest.any(1, DatabaseId::new(8), "orders"));

    interest.apply(1, db, &lost("orders"));
    assert!(interest.any(1, db, "orders"));
    interest.apply(1, db, &lost("orders"));
    assert!(!interest.any(1, db, "orders"));
    assert!(interest.counts.is_empty());
}

#[test]
fn moving_interest_releases_the_old_collection() {
    let mut interest = CollectionInterest::default();
    let db = DatabaseId::new(7);

    interest.apply(1, db, &gained("orders"));
    interest.apply(
        1,
        db,
        &CollectionChange {
            gained: Some("users".into()),
            lost: Some("orders".into()),
        },
    );

    assert!(!interest.any(1, db, "orders"));
    assert!(interest.any(1, db, "users"));
}
