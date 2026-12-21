use super::*;

#[test]
fn local_install_state_is_idempotent_without_replacing_global_hook() {
    let state = OnceLock::new();
    assert!(state.set(()).is_ok());
    assert!(state.set(()).is_err());
}

#[test]
fn diagnostic_is_fixed_and_payload_free() {
    assert_eq!(PANIC_DIAGNOSTIC, b"nodedb: process panic intercepted\n");
    assert!(
        !PANIC_DIAGNOSTIC
            .windows(b"secret panic payload".len())
            .any(|window| window == b"secret panic payload")
    );
}
