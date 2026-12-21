use super::*;
use crate::control::startup::StartupSequencer;

#[test]
fn observe_starting_before_serving() {
    // A pre-fired gate (used by test helpers) reports Ok immediately.
    let gate = StartupGate::pre_fired();
    let state = observe(&gate);
    assert!(matches!(state, HealthState::Ok));

    // With a pending gate the sequencer stays at Boot — reports Starting.
    let (seq3, gate3) = StartupSequencer::new();
    let _g = seq3.register_gate(StartupPhase::WalRecovery, "test-subsystem");
    let state = observe(&gate3);
    assert!(matches!(state, HealthState::Starting { .. }));
}

#[test]
fn observe_failed_returns_failed_state() {
    let (seq, gate) = StartupSequencer::new();
    seq.fail(StartupError::SubsystemFailed {
        phase: StartupPhase::WalRecovery,
        subsystem: "test".into(),
        reason: "injected failure".into(),
    });
    let state = observe(&gate);
    assert!(matches!(state, HealthState::Failed { .. }));
}

#[test]
fn to_http_response_503_when_starting() {
    let (seq, gate) = StartupSequencer::new();
    let _g = seq.register_gate(StartupPhase::WalRecovery, "test");
    let state = observe(&gate);
    let (code, body) = to_http_response(&state);
    assert_eq!(code, axum::http::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["status"], "starting");
}

#[test]
fn to_http_response_200_when_ready() {
    let gate = StartupGate::pre_fired();
    let state = observe(&gate);
    let (code, _body) = to_http_response(&state);
    assert_eq!(code, axum::http::StatusCode::OK);
}

#[test]
fn native_status_display() {
    assert_eq!(NativeStatus::Ok.to_string(), "OK");
    assert_eq!(NativeStatus::Starting.to_string(), "Starting");
    assert_eq!(NativeStatus::Failed.to_string(), "Failed");
}

/// Boot reaches `GatewayEnable` before it listens on the client
/// protocols. The node reports starting until the final phase.
#[test]
fn observe_starting_until_serving() {
    let (seq, gate) = StartupSequencer::new();
    let gateway = seq.register_gate(StartupPhase::GatewayEnable, "gateway");
    let serving = seq.register_gate(StartupPhase::Serving, "serving");
    gateway.fire();
    assert_eq!(gate.current_phase(), StartupPhase::GatewayEnable);
    assert!(matches!(
        observe(&gate),
        HealthState::Starting {
            phase: StartupPhase::GatewayEnable
        }
    ));

    serving.fire();
    assert_eq!(gate.current_phase(), StartupPhase::Serving);
    assert!(matches!(observe(&gate), HealthState::Ok));
}
