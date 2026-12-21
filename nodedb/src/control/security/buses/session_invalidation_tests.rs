use super::*;

#[tokio::test]
async fn session_invalidation_bus_produce_consume() {
    let (bus, mut rx) = SessionInvalidationBus::new();
    bus.publish(SessionInvalidated {
        user_id: 42,
        reason: SessionInvalidationReason::UserDropped,
    });
    let event = rx.recv().await.expect("should receive event");
    assert_eq!(event.user_id, 42);
    assert!(matches!(
        event.reason,
        SessionInvalidationReason::UserDropped
    ));
}

#[test]
fn reason_as_str_covers_all_variants() {
    let variants = [
        SessionInvalidationReason::UserDropped,
        SessionInvalidationReason::UserDeactivated,
        SessionInvalidationReason::RoleGranted,
        SessionInvalidationReason::RoleRevoked,
        SessionInvalidationReason::RoleAltered,
    ];
    for v in &variants {
        assert!(!v.as_str().is_empty());
    }
}

#[test]
fn hard_revoke_correct_for_all_variants() {
    assert!(SessionInvalidationReason::UserDropped.is_hard_revoke());
    assert!(SessionInvalidationReason::UserDeactivated.is_hard_revoke());
    assert!(!SessionInvalidationReason::RoleGranted.is_hard_revoke());
    assert!(!SessionInvalidationReason::RoleRevoked.is_hard_revoke());
    assert!(!SessionInvalidationReason::RoleAltered.is_hard_revoke());
}
