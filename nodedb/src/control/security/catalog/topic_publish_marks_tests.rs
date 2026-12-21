use super::*;
use crate::control::security::catalog::types::SystemCatalog;

fn origin(partition: u32, index: u64) -> PublishOrigin {
    PublishOrigin {
        partition,
        position: CdcOffset::data_event(0, index, 1),
    }
}

fn claim(catalog: &SystemCatalog, topic: &str, origin: PublishOrigin) -> bool {
    let txn = catalog.db.begin_write().expect("write txn");
    let claimed = claim_origin(&txn, (DatabaseId::DEFAULT, 1, topic), &origin).expect("claim");
    txn.commit().expect("commit");
    claimed
}

#[test]
fn a_position_is_claimed_once_per_topic_and_partition() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    assert!(claim(&catalog, "feed", origin(3, 10)));
    assert!(
        !claim(&catalog, "feed", origin(3, 10)),
        "a repeat is refused"
    );
    assert!(
        !claim(&catalog, "feed", origin(3, 9)),
        "a lower one is refused"
    );
    assert!(claim(&catalog, "feed", origin(3, 11)));
    assert!(
        claim(&catalog, "feed", origin(4, 1)),
        "partitions are apart"
    );
    assert!(claim(&catalog, "feeds", origin(3, 1)), "topics are apart");

    let txn = catalog.db.begin_write().expect("write txn");
    forget_topic_marks(&txn, DatabaseId::DEFAULT, 1, "feed").expect("forget");
    txn.commit().expect("commit");
    assert!(
        claim(&catalog, "feed", origin(3, 1)),
        "a dropped topic has no marks"
    );
    assert!(
        !claim(&catalog, "feeds", origin(3, 1)),
        "another topic keeps its marks"
    );
}
