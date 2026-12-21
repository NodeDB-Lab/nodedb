use super::*;
use crate::event::alert::group_key::AlertGroupCell;

/// A one-column text group key that lives for the whole test.
fn key(name: &str) -> &'static AlertGroupKey {
    Box::leak(Box::new(AlertGroupKey::from_cells(vec![
        AlertGroupCell::Text(name.to_string()),
    ])))
}

#[test]
fn fires_after_consecutive_windows() {
    let mgr = HysteresisManager::new();

    // fire_after = 3, need 3 consecutive true evaluations.
    let r1 = mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "alert1",
        group_key: key("g1"),
        condition_met: true,
        value: 91.0,
        fire_after: 3,
        recover_after: 2,
        now_ms: 1000,
    });
    assert_eq!(r1, HysteresisTransition::NoChange);

    let r2 = mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "alert1",
        group_key: key("g1"),
        condition_met: true,
        value: 92.0,
        fire_after: 3,
        recover_after: 2,
        now_ms: 2000,
    });
    assert_eq!(r2, HysteresisTransition::NoChange);

    let r3 = mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "alert1",
        group_key: key("g1"),
        condition_met: true,
        value: 93.0,
        fire_after: 3,
        recover_after: 2,
        now_ms: 3000,
    });
    assert_eq!(r3, HysteresisTransition::Fired);

    // Already Active, consecutive true should not re-fire.
    let r4 = mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "alert1",
        group_key: key("g1"),
        condition_met: true,
        value: 94.0,
        fire_after: 3,
        recover_after: 2,
        now_ms: 4000,
    });
    assert_eq!(r4, HysteresisTransition::NoChange);
}

#[test]
fn recovers_after_consecutive_false() {
    let mgr = HysteresisManager::new();

    // Fire first.
    mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "a",
        group_key: key("g"),
        condition_met: true,
        value: 91.0,
        fire_after: 1,
        recover_after: 2,
        now_ms: 1000,
    });
    let _fired = mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "a",
        group_key: key("g"),
        condition_met: true,
        value: 92.0,
        fire_after: 1,
        recover_after: 2,
        now_ms: 2000,
    });
    // fire_after=1, so first true fires.
    assert_eq!(
        mgr.evaluate(EvaluateParams {
            database_id: 1,
            tenant_id: 1,
            alert_name: "a",
            group_key: key("g"),
            condition_met: true,
            value: 93.0,
            fire_after: 1,
            recover_after: 2,
            now_ms: 1000,
        }),
        HysteresisTransition::NoChange
    );

    // Now recover: need 2 consecutive false.
    let r1 = mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "a",
        group_key: key("g"),
        condition_met: false,
        value: 89.0,
        fire_after: 1,
        recover_after: 2,
        now_ms: 3000,
    });
    assert_eq!(r1, HysteresisTransition::NoChange);

    let r2 = mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "a",
        group_key: key("g"),
        condition_met: false,
        value: 88.0,
        fire_after: 1,
        recover_after: 2,
        now_ms: 4000,
    });
    assert_eq!(r2, HysteresisTransition::Recovered);
}

#[test]
fn interrupted_fire_resets() {
    let mgr = HysteresisManager::new();

    // fire_after=3: 2 true, then 1 false, then 2 true → should not fire.
    mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "a",
        group_key: key("g"),
        condition_met: true,
        value: 91.0,
        fire_after: 3,
        recover_after: 2,
        now_ms: 1000,
    });
    mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "a",
        group_key: key("g"),
        condition_met: true,
        value: 92.0,
        fire_after: 3,
        recover_after: 2,
        now_ms: 2000,
    });
    mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "a",
        group_key: key("g"),
        condition_met: false,
        value: 89.0,
        fire_after: 3,
        recover_after: 2,
        now_ms: 3000,
    }); // resets consecutive_fire
    mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "a",
        group_key: key("g"),
        condition_met: true,
        value: 91.0,
        fire_after: 3,
        recover_after: 2,
        now_ms: 4000,
    });
    let r = mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "a",
        group_key: key("g"),
        condition_met: true,
        value: 92.0,
        fire_after: 3,
        recover_after: 2,
        now_ms: 5000,
    });
    assert_eq!(r, HysteresisTransition::NoChange); // Only 2 consecutive, not 3.
}

#[test]
fn independent_groups() {
    let mgr = HysteresisManager::new();

    let r1 = mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "a",
        group_key: key("device-1"),
        condition_met: true,
        value: 91.0,
        fire_after: 1,
        recover_after: 1,
        now_ms: 1000,
    });
    assert_eq!(r1, HysteresisTransition::Fired);

    // Different group should be independent.
    let r2 = mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "a",
        group_key: key("device-2"),
        condition_met: false,
        value: 80.0,
        fire_after: 1,
        recover_after: 1,
        now_ms: 1000,
    });
    assert_eq!(r2, HysteresisTransition::NoChange); // Cleared, false → no change.

    // device-1 still Active.
    let state = mgr.get_state(1, 1, "a", key("device-1")).unwrap();
    assert_eq!(state.status, AlertStatus::Active);
}

#[test]
fn list_states_for_alert() {
    let mgr = HysteresisManager::new();
    mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "a",
        group_key: key("g1"),
        condition_met: true,
        value: 91.0,
        fire_after: 1,
        recover_after: 1,
        now_ms: 1000,
    });
    mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "a",
        group_key: key("g2"),
        condition_met: true,
        value: 92.0,
        fire_after: 1,
        recover_after: 1,
        now_ms: 1000,
    });
    mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "b",
        group_key: key("g3"),
        condition_met: true,
        value: 93.0,
        fire_after: 1,
        recover_after: 1,
        now_ms: 1000,
    });

    let states = mgr.list_states(1, 1, "a");
    assert_eq!(states.len(), 2);
}

#[test]
fn remove_alert_clears_all_groups() {
    let mgr = HysteresisManager::new();
    mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "a",
        group_key: key("g1"),
        condition_met: true,
        value: 91.0,
        fire_after: 1,
        recover_after: 1,
        now_ms: 1000,
    });
    mgr.evaluate(EvaluateParams {
        database_id: 1,
        tenant_id: 1,
        alert_name: "a",
        group_key: key("g2"),
        condition_met: true,
        value: 92.0,
        fire_after: 1,
        recover_after: 1,
        now_ms: 1000,
    });
    mgr.remove_alert(1, 1, "a");
    assert!(mgr.list_states(1, 1, "a").is_empty());
}

/// Base params for a two-database collision test.
fn params(database_id: u64, condition_met: bool, now_ms: u64) -> EvaluateParams<'static> {
    EvaluateParams {
        database_id,
        tenant_id: 1,
        alert_name: "a",
        group_key: key("g"),
        condition_met,
        value: 91.0,
        fire_after: 3,
        recover_after: 2,
        now_ms,
    }
}

#[test]
fn databases_have_independent_counters() {
    let mgr = HysteresisManager::new();

    for now_ms in [1000, 2000, 3000] {
        let r = mgr.evaluate(params(7, true, now_ms));
        if now_ms == 3000 {
            assert_eq!(r, HysteresisTransition::Fired);
        } else {
            assert_eq!(r, HysteresisTransition::NoChange);
        }
    }

    // Database 8 saw one true window, so it must still be Cleared.
    let r = mgr.evaluate(params(8, true, 4000));
    assert_eq!(r, HysteresisTransition::NoChange);
    let state = mgr.get_state(8, 1, "a", key("g")).expect("state exists");
    assert_eq!(state.status, AlertStatus::Cleared);
    assert_eq!(state.consecutive_fire, 1);

    let other = mgr.get_state(7, 1, "a", key("g")).expect("state exists");
    assert_eq!(other.status, AlertStatus::Active);
}

#[test]
fn remove_alert_leaves_other_database_state() {
    let mgr = HysteresisManager::new();
    mgr.evaluate(params(7, true, 1000));
    mgr.evaluate(params(8, true, 1000));

    mgr.remove_alert(7, 1, "a");

    assert!(mgr.get_state(7, 1, "a", key("g")).is_none());
    assert!(mgr.get_state(8, 1, "a", key("g")).is_some());
    assert_eq!(mgr.list_states(8, 1, "a").len(), 1);
}

#[test]
fn list_states_filters_by_database() {
    let mgr = HysteresisManager::new();
    mgr.evaluate(EvaluateParams {
        group_key: key("g1"),
        ..params(7, true, 1000)
    });
    mgr.evaluate(EvaluateParams {
        group_key: key("g2"),
        ..params(7, true, 1000)
    });
    mgr.evaluate(EvaluateParams {
        group_key: key("g3"),
        ..params(8, true, 1000)
    });

    let mut db7: Vec<String> = mgr
        .list_states(7, 1, "a")
        .into_iter()
        .map(|(g, _)| g.to_string())
        .collect();
    db7.sort();
    assert_eq!(db7, vec!["'g1'".to_string(), "'g2'".to_string()]);

    let db8: Vec<String> = mgr
        .list_states(8, 1, "a")
        .into_iter()
        .map(|(g, _)| g.to_string())
        .collect();
    assert_eq!(db8, vec!["'g3'".to_string()]);
}

/// Integer `1`, text `'1'`, and NULL are three groups with three
/// independent counters.
#[test]
fn typed_groups_keep_independent_state() {
    let mgr = HysteresisManager::new();
    let int = AlertGroupKey::from_cells(vec![AlertGroupCell::Int(1)]);
    let text = AlertGroupKey::from_cells(vec![AlertGroupCell::Text("1".into())]);
    let null = AlertGroupKey::from_cells(vec![AlertGroupCell::Null]);
    for group_key in [&int, &text, &null] {
        mgr.evaluate(EvaluateParams {
            group_key,
            ..params(7, true, 1000)
        });
    }
    assert_eq!(mgr.list_states(7, 1, "a").len(), 3);
    for group_key in [&int, &text, &null] {
        let state = mgr.get_state(7, 1, "a", group_key).expect("state exists");
        assert_eq!(state.consecutive_fire, 1);
    }
}
