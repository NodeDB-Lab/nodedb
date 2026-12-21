use super::*;

#[test]
fn an_audit_window_is_capped_at_the_horizon() {
    let now_ms = 1_000_000;
    assert_eq!(audit_horizon(now_ms, 0, 9), None, "no window keeps all");
    assert_eq!(
        audit_horizon(now_ms, 1_000, i64::MAX),
        Some(nodedb_types::ms_to_ordinal_upper(999_000))
    );
    assert_eq!(audit_horizon(now_ms, 1_000, 5), Some(5));
}
