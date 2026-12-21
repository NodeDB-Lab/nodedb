use super::*;

#[test]
fn following_to_degraded_when_lag_exceeds_threshold() {
    let now = now_ms();
    // Simulate lag above 5 s.
    let lag = LAG_DEGRADED_MS + 1;
    let t = compute_lag_transition(&MirrorStatus::Following, lag, now);
    assert_eq!(t, LagTransition::BecomeDegraded);
}

#[test]
fn following_unchanged_when_lag_below_threshold() {
    let now = now_ms();
    let t = compute_lag_transition(&MirrorStatus::Following, 100, now);
    assert_eq!(t, LagTransition::Unchanged);
}

#[test]
fn degraded_to_disconnected_after_30s_no_entry() {
    // Simulate last_entry_received 31 s ago.
    let old_received = now_ms().saturating_sub(LAG_DISCONNECTED_MS + 1_000);
    let lag = LAG_DEGRADED_MS + 1;
    let t = compute_lag_transition(&MirrorStatus::Degraded, lag, old_received);
    assert_eq!(t, LagTransition::BecomeDisconnected);
}

#[test]
fn degraded_stays_while_lag_moves_above_the_threshold() {
    let now = now_ms();
    let t = compute_lag_transition(&MirrorStatus::Degraded, LAG_DEGRADED_MS + 9, now);
    assert_eq!(t, LagTransition::Unchanged);
}

#[test]
fn degraded_recovers_to_following_when_lag_drops() {
    let now = now_ms();
    let t = compute_lag_transition(&MirrorStatus::Degraded, 100, now);
    assert_eq!(t, LagTransition::BecomeFollowing);
}

#[test]
fn disconnected_recovers_to_following_when_lag_drops() {
    let now = now_ms();
    let t = compute_lag_transition(&MirrorStatus::Disconnected, 100, now);
    assert_eq!(t, LagTransition::BecomeFollowing);
}

#[test]
fn disconnected_never_rebuilds_on_its_own() {
    let now = now_ms();
    let t = compute_lag_transition(&MirrorStatus::Disconnected, LAG_DEGRADED_MS + 1, now);
    assert_eq!(t, LagTransition::Unchanged);
}

#[test]
fn explicit_statuses_never_move_on_lag() {
    let now = now_ms();
    for status in [
        MirrorStatus::Promoted,
        MirrorStatus::Promoting { final_cut: 3 },
        MirrorStatus::Failed {
            failure: nodedb_types::MirrorFailure::LogTruncated {
                group: 1,
                first_available: 2,
            },
        },
        MirrorStatus::Bootstrapping {
            bytes_done: 0,
            bytes_total: 0,
        },
    ] {
        assert_eq!(
            compute_lag_transition(&status, 999_999, now),
            LagTransition::Unchanged,
            "{status:?}"
        );
    }
}
