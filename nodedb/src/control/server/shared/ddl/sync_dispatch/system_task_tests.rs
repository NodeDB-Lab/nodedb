use super::*;

#[test]
fn every_system_task_carries_the_user_source() {
    for reason in [
        SystemReason::RetentionEnforcement,
        SystemReason::ClusterSnapshot,
        SystemReason::DdlApply,
        SystemReason::CatalogMaintenance,
        SystemReason::EventPlane,
        SystemReason::AdmittedContinuation,
    ] {
        assert_eq!(reason.event_source(), crate::event::EventSource::User);
    }
}
