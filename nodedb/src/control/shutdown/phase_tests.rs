use super::*;

#[test]
fn next_is_exhaustive_and_terminates() {
    // Walk the entire chain — must reach Closed without looping.
    let mut phase = ShutdownPhase::Running;
    let mut count = 0usize;
    loop {
        count += 1;
        assert!(count < 20, "phase chain did not terminate");
        match phase.next() {
            Some(next) => phase = next,
            None => {
                assert_eq!(phase, ShutdownPhase::Closed);
                break;
            }
        }
    }
    // Exactly 8 phases (Running … Closed).
    assert_eq!(count, 8);
}

#[test]
fn closed_has_no_next() {
    assert_eq!(ShutdownPhase::Closed.next(), None);
}

#[test]
fn running_is_less_than_closed() {
    assert!(ShutdownPhase::Running < ShutdownPhase::Closed);
    assert!(ShutdownPhase::DrainingListeners < ShutdownPhase::WalFsync);
}

#[test]
fn labels_are_unique() {
    use std::collections::HashSet;
    let phases = [
        ShutdownPhase::Running,
        ShutdownPhase::DrainingListeners,
        ShutdownPhase::DrainingControlPlane,
        ShutdownPhase::DrainingDataPlane,
        ShutdownPhase::DrainingEventPlane,
        ShutdownPhase::PersistingWatermarks,
        ShutdownPhase::WalFsync,
        ShutdownPhase::Closed,
    ];
    let labels: HashSet<_> = phases.iter().map(|p| p.label()).collect();
    assert_eq!(labels.len(), phases.len());
}
