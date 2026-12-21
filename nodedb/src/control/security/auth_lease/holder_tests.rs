use std::time::Duration;

use super::*;
use crate::control::security::auth_lease::LeaseTiming;

#[test]
fn a_lease_is_valid_until_its_margin_adjusted_end() {
    let timing = LeaseTiming::from_raft(Duration::from_millis(150), Duration::from_millis(50))
        .expect("timing");
    let holder = LeaseHolder::default();
    let sent_at = Instant::now();
    assert!(!holder.is_valid_at(sent_at));

    holder.install(timing.holder_expiry(sent_at, timing.lease));
    assert!(holder.is_valid_at(sent_at + Duration::from_millis(99)));
    // The leader's lease still runs at 100ms, but the holder's has ended.
    assert!(!holder.is_valid_at(sent_at + Duration::from_millis(100)));
    assert!(!holder.is_valid_at(sent_at + timing.lease));
}

#[tokio::test]
async fn a_recorded_round_wakes_a_subscriber() {
    let holder = LeaseHolder::default();
    let mut rounds = holder.subscribe_rounds();
    assert!(!rounds.has_changed().expect("sender alive"));
    holder.record_attempt(RenewAttempt::Granted { leader_id: 1 });
    tokio::time::timeout(Duration::from_secs(1), rounds.changed())
        .await
        .expect("woken")
        .expect("sender alive");
}

#[test]
fn an_older_grant_never_shortens_the_lease() {
    let holder = LeaseHolder::default();
    let now = Instant::now();
    holder.install(now + Duration::from_millis(200));
    holder.install(now + Duration::from_millis(100));
    assert!(holder.is_valid_at(now + Duration::from_millis(150)));
}
