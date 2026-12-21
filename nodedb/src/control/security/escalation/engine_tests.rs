use super::*;

fn config(suspend: u32, ban: u32, window: u64) -> EscalationConfig {
    EscalationConfig {
        enabled: true,
        suspend_after_violations: suspend,
        ban_after_suspensions: ban,
        violation_window_secs: window,
        ..Default::default()
    }
}

#[test]
fn disabled_by_default() {
    let engine = EscalationEngine::default();
    assert!(!engine.is_enabled());
    for _ in 0..100 {
        assert!(engine.record_violation("u1").is_none());
    }
    assert_eq!(engine.tracked_users(), 0);
}

#[test]
fn no_escalation_below_threshold() {
    let engine = EscalationEngine::new(config(5, 3, 3600));
    for _ in 0..4 {
        assert!(engine.record_violation("u1").is_none());
    }
}

#[test]
fn auto_suspend_at_threshold() {
    let engine = EscalationEngine::new(config(3, 3, 0));

    assert!(engine.record_violation("u1").is_none());
    assert!(engine.record_violation("u1").is_none());
    assert_eq!(
        engine.record_violation("u1"),
        Some(Escalation {
            status: AuthStatus::Suspended,
            suspensions: 1,
        })
    );
}

#[test]
fn auto_ban_after_repeated_suspensions() {
    let engine = EscalationEngine::new(config(2, 2, 0));

    // First suspension.
    engine.record_violation("u1");
    assert_eq!(
        engine.record_violation("u1").map(|e| e.status),
        Some(AuthStatus::Suspended)
    );

    // Second suspension → ban.
    engine.record_violation("u1");
    assert_eq!(
        engine.record_violation("u1"),
        Some(Escalation {
            status: AuthStatus::Banned,
            suspensions: 2,
        })
    );
}

#[test]
fn violations_outside_the_window_do_not_accumulate() {
    let engine = EscalationEngine::new(config(3, 3, 60));

    // Two violations timestamped an hour ago fall outside the 60s window
    // and are pruned before the live one is counted.
    {
        let mut state = engine.state.write().expect("tracker lock");
        state.admit("u1", engine.config.max_tracked_users, 0);
        let stale = now_secs().saturating_sub(3_600);
        let tracker = state.trackers.get_mut("u1").expect("tracker present");
        tracker.violations = vec![stale, stale + 1];
    }

    assert!(engine.record_violation("u1").is_none());
    assert_eq!(
        engine.violation_count("u1"),
        1,
        "stale violations must be pruned, not counted"
    );
}

#[test]
fn disabled_when_threshold_is_zero() {
    let engine = EscalationEngine::new(EscalationConfig {
        enabled: true,
        suspend_after_violations: 0,
        ..Default::default()
    });

    for _ in 0..100 {
        assert!(engine.record_violation("u1").is_none());
    }
}

#[test]
fn reset_clears_violations() {
    let engine = EscalationEngine::new(config(3, 3, 3600));

    engine.record_violation("u1");
    engine.record_violation("u1");
    assert_eq!(engine.violation_count("u1"), 2);

    engine.reset("u1");
    assert_eq!(engine.violation_count("u1"), 0);
    assert_eq!(engine.tracked_users(), 0);
}

#[test]
fn tracked_user_map_is_bounded() {
    let engine = EscalationEngine::new(EscalationConfig {
        enabled: true,
        max_tracked_users: 8,
        ..config(5, 3, 3600)
    });

    for i in 0..1_000 {
        engine.record_violation(&format!("u{i}"));
    }

    assert_eq!(engine.tracked_users(), 8);
    assert_eq!(engine.violation_count("u0"), 0, "oldest user was evicted");
    assert_eq!(engine.violation_count("u999"), 1);
}

#[test]
fn zero_max_tracked_users_tracks_nothing() {
    let engine = EscalationEngine::new(EscalationConfig {
        enabled: true,
        max_tracked_users: 0,
        ..config(1, 1, 0)
    });

    assert!(engine.record_violation("u1").is_none());
    assert_eq!(engine.tracked_users(), 0);
}

#[test]
fn hydrated_suspensions_complete_the_ban_ladder() {
    let engine = EscalationEngine::new(config(2, 3, 0));
    // Two suspensions already survived a restart on the auth-user record.
    engine.hydrate_suspensions("u1", 2);

    engine.record_violation("u1");
    assert_eq!(
        engine.record_violation("u1"),
        Some(Escalation {
            status: AuthStatus::Banned,
            suspensions: 3,
        }),
        "the third suspension must ban even though the first two \
         were counted before the restart"
    );
}
