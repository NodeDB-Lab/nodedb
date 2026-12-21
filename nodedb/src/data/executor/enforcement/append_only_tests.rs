use super::*;

fn opts(append_only: bool) -> EnforcementOptions {
    EnforcementOptions {
        append_only,
        ..Default::default()
    }
}

/// A hash-chained collection as DDL builds one: `HASH_CHAIN` implies
/// `APPEND_ONLY`.
fn chained() -> EnforcementOptions {
    EnforcementOptions {
        append_only: true,
        hash_chain: true,
        ..Default::default()
    }
}

#[test]
fn insert_allowed_on_hash_chain() {
    assert!(check_point_put("ledger", &chained(), &None).is_ok());
}

/// A rewritten row reads as tampering to `VERIFY_HASH_CHAIN`, so the
/// update is refused.
#[test]
fn update_rejected_on_hash_chain() {
    let old = Some(vec![1, 2, 3]);
    assert!(matches!(
        check_point_put("ledger", &chained(), &old),
        Err(ErrorCode::AppendOnlyViolation { .. })
    ));
    assert!(matches!(
        check_point_update("ledger", &chained()),
        Err(ErrorCode::AppendOnlyViolation { .. })
    ));
}

/// Removing a link has the same effect as rewriting one: the next row's
/// stored hash stops matching the sequence that survives.
#[test]
fn delete_rejected_on_hash_chain() {
    assert!(matches!(
        check_point_delete("ledger", &chained()),
        Err(ErrorCode::AppendOnlyViolation { .. })
    ));
}

#[test]
fn update_allowed_when_neither_flag_is_set() {
    assert!(check_point_update("ledger", &opts(false)).is_ok());
}

#[test]
fn update_rejected_on_append_only_without_the_prior_bytes() {
    assert!(check_point_update("ledger", &opts(true)).is_err());
}

#[test]
fn insert_allowed_on_append_only() {
    assert!(check_point_put("ledger", &opts(true), &None).is_ok());
}

#[test]
fn update_rejected_on_append_only() {
    let old = Some(vec![1, 2, 3]);
    assert!(check_point_put("ledger", &opts(true), &old).is_err());
}

#[test]
fn update_allowed_when_not_append_only() {
    let old = Some(vec![1, 2, 3]);
    assert!(check_point_put("ledger", &opts(false), &old).is_ok());
}

#[test]
fn delete_rejected_on_append_only() {
    assert!(check_point_delete("ledger", &opts(true)).is_err());
}

#[test]
fn delete_allowed_when_not_append_only() {
    assert!(check_point_delete("ledger", &opts(false)).is_ok());
}
