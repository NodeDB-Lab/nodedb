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
            ledger.claim(Some(&key(1)), "orders").expect("claim"),
            Some(1)
        );
        assert_eq!(ledger.claim(Some(&key(1)), "orders").expect("claim"), None);
        assert_eq!(ledger.claim(None, "orders").expect("claim"), Some(2));
    }
    let ledger = CrdtLedger::open(dir.path()).expect("reopen");
    assert_eq!(ledger.claim(Some(&key(1)), "orders").expect("claim"), None);
    assert_eq!(
        ledger.claim(Some(&key(2)), "orders").expect("claim"),
        Some(3)
    );

    ledger.prune(0, 1).expect("prune");
    // A pruned key is below the watermark and never delivered again; the
    // ledger no longer holds it.
    assert_eq!(
        ledger.claim(Some(&key(1)), "orders").expect("claim"),
        Some(4)
    );
    assert_eq!(ledger.claim(Some(&key(2)), "orders").expect("claim"), None);
}
