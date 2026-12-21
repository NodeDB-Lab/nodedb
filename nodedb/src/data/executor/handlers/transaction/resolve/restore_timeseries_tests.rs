use super::*;

/// A TRUNCATE at or below the cut preceded the RESTORE: its rows
/// install. One above it followed the RESTORE and ends them: nothing
/// installs.
#[test]
fn a_truncate_after_the_cut_ends_the_restored_rows() {
    assert!(!truncated_after_cut(None, 3_000));
    assert!(!truncated_after_cut(Some(2_000), 3_000));
    assert!(!truncated_after_cut(Some(3_000), 3_000));
    assert!(truncated_after_cut(Some(3_001), 3_000));
}
