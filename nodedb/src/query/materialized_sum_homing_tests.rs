use super::*;

/// The two planes' questions are the same question: a target that is
/// co-resident homes to the source's own vShard, by construction.
#[test]
fn co_residency_agrees_with_the_target_home() {
    let db = DatabaseId::DEFAULT;
    for i in 0..256 {
        let source = format!("src_{i}");
        let target = format!("dst_{i}");
        let source_key = CollectionKey::from_bare(db, &source);
        let co_resident = sum_target_is_co_resident(source_key, &target);
        let same_home = source_key.vshard() == sum_target_vshard(db, &target);
        assert_eq!(co_resident, same_home);
    }
}

/// A collection is always co-resident with itself, whichever database it
/// lives in — the qualification must not make a name differ from itself.
#[test]
fn a_collection_is_co_resident_with_itself() {
    for db in [DatabaseId::DEFAULT, DatabaseId::new(7)] {
        let qualified = nodedb_types::QualifiedCollection::new(db, "ledger");
        let source = CollectionKey::from_qualified(db, &qualified).expect("qualified");
        assert!(sum_target_is_co_resident(source, "ledger"));
    }
}

/// Cross-shard is the common case, so the helper must actually report it —
/// a function that always answered "co-resident" would silently restore the
/// broken behaviour this exists to replace.
#[test]
fn distinct_collections_are_usually_cross_shard() {
    let db = DatabaseId::DEFAULT;
    let cross = (0..512)
        .filter(|i| {
            let source = format!("src_{i}");
            !sum_target_is_co_resident(CollectionKey::from_bare(db, &source), &format!("dst_{i}"))
        })
        .count();
    assert!(
        cross > 256,
        "co-residency must be the exception, not the rule: {cross}/512 cross-shard"
    );
}
