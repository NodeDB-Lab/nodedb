use super::*;

fn key(lsn: u64) -> SinkEventKey {
    SinkEventKey {
        core: 0,
        lsn,
        occurrence: 0,
        delete: false,
        collection: "orders".into(),
        row_kind: 0,
        row: format!("o-{lsn}"),
    }
}

#[test]
fn a_key_is_packaged_once_and_sequences_survive_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let ledger = CrdtLedger::open(dir.path()).expect("open");
        assert_eq!(
            ledger
                .claim(Some(&key(1)), "orders", "orders")
                .expect("claim"),
            Some(1)
        );
        assert_eq!(
            ledger
                .claim(Some(&key(1)), "orders", "orders")
                .expect("claim"),
            None
        );
        assert_eq!(
            ledger.claim(None, "orders", "orders").expect("claim"),
            Some(2)
        );
    }
    let ledger = CrdtLedger::open(dir.path()).expect("reopen");
    assert_eq!(
        ledger
            .claim(Some(&key(1)), "orders", "orders")
            .expect("claim"),
        None
    );
    assert_eq!(
        ledger
            .claim(Some(&key(2)), "orders", "orders")
            .expect("claim"),
        Some(3)
    );

    ledger.prune(0, 1).expect("prune");
    // A pruned key is below the watermark and never delivered again; the
    // ledger no longer holds it.
    assert_eq!(
        ledger
            .claim(Some(&key(1)), "orders", "orders")
            .expect("claim"),
        Some(4)
    );
    assert_eq!(
        ledger
            .claim(Some(&key(2)), "orders", "orders")
            .expect("claim"),
        None
    );
}

#[test]
fn a_new_counter_continues_from_its_seed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ledger = CrdtLedger::open(dir.path()).expect("open");
    for lsn in 1..=3 {
        ledger
            .claim(Some(&key(lsn)), "orders", "orders")
            .expect("claim");
    }

    assert_eq!(
        ledger
            .claim(Some(&key(4)), "0:1:orders", "orders")
            .expect("claim"),
        Some(4)
    );
    // The new counter now has its own entry; the seed no longer moves it.
    assert_eq!(
        ledger
            .claim(Some(&key(5)), "0:1:orders", "orders")
            .expect("claim"),
        Some(5)
    );
    // A counter whose seed was never claimed starts at one.
    assert_eq!(
        ledger
            .claim(Some(&key(6)), "0:2:invoices", "invoices")
            .expect("claim"),
        Some(1)
    );
}
