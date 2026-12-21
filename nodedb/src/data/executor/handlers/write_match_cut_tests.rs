use super::*;

#[test]
fn a_write_matches_current_state_or_the_block_snapshot() {
    assert_eq!(
        write_match_cut(&SystemTimeScope::Current, "UPDATE"),
        Ok(None)
    );
    let snapshot = SystemTimeScope::TxnSnapshot {
        ordinal: 42,
        cut_marker: 3,
    };
    assert_eq!(write_match_cut(&snapshot, "UPDATE"), Ok(Some(42)));
    for historical in [
        SystemTimeScope::AsOf(7),
        SystemTimeScope::Pinned {
            ordinal: 9,
            cut_marker: 0,
        },
        SystemTimeScope::AllVersions,
    ] {
        assert!(write_match_cut(&historical, "UPDATE").is_err());
    }
}

#[test]
fn an_autocommit_write_refuses_a_snapshot() {
    assert_eq!(
        autocommit_match_cut(&SystemTimeScope::Current, "DELETE"),
        Ok(())
    );
    let snapshot = SystemTimeScope::TxnSnapshot {
        ordinal: 42,
        cut_marker: 0,
    };
    assert!(autocommit_match_cut(&snapshot, "DELETE").is_err());
}
