use super::*;
use crate::types::{DatabaseId, TenantId};

fn key() -> CollKey {
    (DatabaseId::DEFAULT, TenantId::new(1), "docs".to_string())
}

fn id() -> RowIdentity {
    RowIdentity::from_user_key("r1")
}

fn bounds(from_ms: i64, until_ms: i64) -> ValidTimeBounds {
    ValidTimeBounds::new(from_ms, until_ms).expect("interval")
}

#[test]
fn a_staged_put_holds_its_interval_until_a_delete() {
    let mut overlay = TxnOverlay::new();
    assert_eq!(
        overlay.staged_validity(&key(), 1).expect("read"),
        StagedValidity::Unstaged
    );
    overlay
        .insert_put_valid(key(), 1, &id(), vec![0x80], bounds(10, 20))
        .expect("stage");
    assert_eq!(
        overlay.staged_validity(&key(), 1).expect("read"),
        StagedValidity::Interval(bounds(10, 20))
    );
    overlay.insert_tombstone(key(), 1, &id()).expect("delete");
    assert_eq!(
        overlay.staged_validity(&key(), 1).expect("read"),
        StagedValidity::Deleted
    );
}

#[test]
fn a_savepoint_rollback_restores_the_earlier_interval() {
    let mut overlay = TxnOverlay::new();
    overlay
        .insert_put_valid(key(), 1, &id(), vec![0x80], bounds(10, 20))
        .expect("stage");
    let marker = overlay.journal_len();
    overlay
        .insert_put_valid(key(), 1, &id(), vec![0x80], bounds(10, 15))
        .expect("restage");
    overlay.rollback_to(marker).expect("rollback");
    assert_eq!(
        overlay.staged_validity(&key(), 1).expect("read"),
        StagedValidity::Interval(bounds(10, 20))
    );
}
