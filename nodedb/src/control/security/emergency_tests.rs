#[test]
fn the_boot_override_covers_only_a_lockdown_set_before_the_boot() {
    let state = EmergencyState::default();
    assert!(!state.boot_override_covers(1));
    state.mark_boot_override();
    assert!(state.boot_override_covers(1));
    assert!(!state.boot_override_covers(u64::MAX));
}

#[test]
fn a_satisfied_approval_names_its_first_approver_once() {
    let state = EmergencyState::default();
    assert!(
        state
            .submit_two_party_approval("EMERGENCY LOCKDOWN", "a")
            .is_pending()
    );
    assert_eq!(
        state.submit_two_party_approval("EMERGENCY LOCKDOWN", "b"),
        TwoPartyApproval::Satisfied {
            first_approver: "a".into()
        }
    );
    assert!(
        state
            .submit_two_party_approval("EMERGENCY LOCKDOWN", "b")
            .is_pending(),
        "a satisfied approval is consumed"
    );
}
use super::*;

#[test]
fn lockdown_lifecycle() {
    let state = EmergencyState::default();
    assert!(!state.is_locked_down());

    state.lockdown("security incident");
    assert!(state.is_locked_down());
    assert_eq!(state.lockdown_reason(), "security incident");

    state.unlock();
    assert!(!state.is_locked_down());
}

#[test]
fn two_party_auth() {
    let state = EmergencyState::default();

    // First approval — pending.
    assert!(
        state
            .submit_two_party_approval("EMERGENCY LOCKDOWN", "admin_alice")
            .is_pending()
    );

    // Same person — still pending.
    assert!(
        state
            .submit_two_party_approval("EMERGENCY LOCKDOWN", "admin_alice")
            .is_pending()
    );

    // Different person — satisfied.
    assert!(
        !state
            .submit_two_party_approval("EMERGENCY LOCKDOWN", "admin_bob")
            .is_pending()
    );
}

#[test]
fn break_glass_no_file() {
    let state = EmergencyState::default();
    assert!(!state.validate_break_glass("any_key"));
}

#[test]
fn an_approval_stamped_ahead_of_the_clock_does_not_panic() {
    let state = EmergencyState::default();
    // The clock stepped back after the first approval.
    state
        .two_party
        .pending
        .write()
        .unwrap()
        .insert("EMERGENCY UNLOCK".into(), ("a".into(), now_secs() + 3_600));
    assert!(
        !state
            .submit_two_party_approval("EMERGENCY UNLOCK", "b")
            .is_pending()
    );
}

#[test]
fn requires_two_party_check() {
    let state = EmergencyState::default();
    assert!(state.requires_two_party("EMERGENCY LOCKDOWN REASON 'test'"));
    assert!(state.requires_two_party("IMPERSONATE AUTH USER 'x'"));
    assert!(state.requires_two_party("DROP TENANT 42"));
    assert!(!state.requires_two_party("SELECT * FROM users"));
}

#[test]
fn a_persistent_lockdown_keeps_who_set_it_and_clears_on_unlock() {
    let state = EmergencyState::default();
    state.install_persistent("incident", "root", 99);
    assert!(state.is_locked_down());
    let info = state.lockdown_info().expect("lockdown info");
    assert!(info.persistent);
    assert_eq!(info.set_by, "root");
    assert_eq!(info.set_at_ms, 99);
    assert_eq!(state.lockdown_reason(), "incident");

    state.unlock();
    assert!(!state.is_locked_down());
    assert!(state.lockdown_info().is_none());
}

#[test]
fn a_transient_lockdown_is_not_persistent() {
    let state = EmergencyState::default();
    state.lockdown("drill");
    let info = state.lockdown_info().expect("lockdown info");
    assert!(!info.persistent);
}

#[test]
fn a_checked_approval_stays_until_it_is_spent() {
    let state = EmergencyState::default();
    let check = |approver: &str| state.check_two_party_approval("DROP TENANT 9", approver);
    assert!(check("a").is_pending());
    let satisfied = TwoPartyApproval::Satisfied {
        first_approver: "a".to_string(),
    };
    assert_eq!(check("b"), satisfied);
    assert_eq!(check("b"), satisfied, "a check spends nothing");

    state.spend_two_party_approval("DROP TENANT 9", "c");
    assert_eq!(
        check("b"),
        satisfied,
        "another first approver spends nothing"
    );

    state.spend_two_party_approval("drop tenant 9", "a");
    assert!(check("b").is_pending(), "the spent approval is gone");
}
