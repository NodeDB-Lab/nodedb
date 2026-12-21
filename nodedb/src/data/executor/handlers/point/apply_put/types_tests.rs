use super::*;

/// A verdict with no Control-Plane twin keeps its code instead of
/// becoming a storage error.
#[test]
fn an_unmapped_verdict_keeps_its_code() {
    let code = ErrorCode::TypeGuardViolation {
        collection: "orders".into(),
        detail: "amount must be positive".into(),
    };
    match map_enforcement_error(code.clone()) {
        crate::Error::DataPlane(kept) => assert_eq!(kept, code),
        other => panic!("expected the typed verdict, got {other:?}"),
    }
}
