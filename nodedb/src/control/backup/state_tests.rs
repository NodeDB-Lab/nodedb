use super::*;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::types::TenantId;

fn test_identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        1,
        "restore-user",
        TenantId::new(7),
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    )
}

#[test]
fn append_then_take() {
    let s = RestoreState::new();
    s.begin(
        1,
        RestorePending::new(7, false, false, 1024, test_identity()),
    );
    s.append(1, b"hello ").unwrap();
    s.append(1, b"world").unwrap();
    let p = s.take(1).unwrap();
    assert_eq!(p.tenant_id, 7);
    assert_eq!(p.bytes, b"hello world");
    assert!(s.take(1).is_none());
}

#[test]
fn append_without_begin_fails() {
    let s = RestoreState::new();
    assert_eq!(s.append(99, b"x"), Err(AppendError::NotPending));
}

#[test]
fn append_respects_cap() {
    let s = RestoreState::new();
    s.begin(1, RestorePending::new(7, false, false, 4, test_identity()));
    s.append(1, b"abc").unwrap();
    assert_eq!(s.append(1, b"de"), Err(AppendError::OverCap { cap: 4 }));
}

#[test]
fn cancel_drops_state() {
    let s = RestoreState::new();
    s.begin(
        1,
        RestorePending::new(7, false, false, 1024, test_identity()),
    );
    s.cancel(1);
    assert_eq!(s.append(1, b"x"), Err(AppendError::NotPending));
}
