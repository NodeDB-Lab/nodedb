use super::*;

#[test]
fn a_resolve_pass_matches_the_target_at_the_block_snapshot() {
    let snapshot = SystemTimeScope::TxnSnapshot {
        ordinal: 42,
        cut_marker: 1,
    };
    assert_eq!(join_target_cut(&snapshot, true, "MERGE"), Ok(Some(42)));
    assert_eq!(
        join_target_cut(&SystemTimeScope::Current, true, "MERGE"),
        Ok(None)
    );
}

#[test]
fn a_write_pass_matches_the_current_target_only() {
    assert_eq!(
        join_target_cut(&SystemTimeScope::Current, false, "UPDATE ... FROM"),
        Ok(None)
    );
    let snapshot = SystemTimeScope::TxnSnapshot {
        ordinal: 42,
        cut_marker: 1,
    };
    assert!(join_target_cut(&snapshot, false, "UPDATE ... FROM").is_err());
    assert!(join_target_cut(&SystemTimeScope::AsOf(7), true, "MERGE").is_err());
}
