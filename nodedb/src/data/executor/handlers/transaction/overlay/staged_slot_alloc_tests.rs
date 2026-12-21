use super::*;
use crate::data::executor::handlers::spill::tiered::SpillSpace;
use crate::types::{DatabaseId, TenantId};

fn coll() -> CollKey {
    (DatabaseId::new(1), TenantId::new(1), "k".to_string())
}

fn id(name: &str) -> RowIdentity {
    RowIdentity::from_user_key(name)
}

#[test]
fn allocate_slot_skips_occupied_slots_and_preserves_wal_surrogate_across_spill() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut overlay = TxnOverlay::with_spill(SpillSpace::new(dir.path().join("txn"), "doc", 0));
    let ck = coll();

    overlay
        .insert_put(ck.clone(), 5, &id("a"), vec![1])
        .expect("stage a");
    assert!(overlay.slot_occupied(&ck, 5).expect("occupied"));
    assert!(!overlay.slot_occupied(&ck, 6).expect("free"));

    let s1 = overlay.allocate_slot(&ck).expect("alloc s1");
    let s2 = overlay.allocate_slot(&ck).expect("alloc s2");
    assert_ne!(s1, s2);
    assert_ne!(s1, 0);
    assert_ne!(s2, 0);

    overlay
        .insert_put_with_wal_surrogate(ck.clone(), s1, &id("b"), vec![2], 5)
        .expect("stage b");
    assert_eq!(overlay.wal_surrogate(&ck, 5).expect("a wal"), 5);
    assert_eq!(overlay.wal_surrogate(&ck, s1).expect("b wal"), 5);

    let marker = overlay.journal_len();
    overlay
        .insert_put_with_wal_surrogate(ck.clone(), s1, &id("b"), vec![3], 9)
        .expect("overwrite wal");
    assert_eq!(overlay.wal_surrogate(&ck, s1).expect("updated wal"), 9);

    overlay.rollback_to(marker).expect("rollback");
    assert_eq!(overlay.wal_surrogate(&ck, s1).expect("restored wal"), 5);
}
