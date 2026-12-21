use super::*;

#[test]
fn timing_follows_the_raft_configuration() {
    let timing = LeaseTiming::from_raft(Duration::from_millis(150), Duration::from_millis(50))
        .expect("timing");
    assert_eq!(timing.lease, Duration::from_millis(150));
    assert_eq!(timing.skew_margin, Duration::from_millis(50));
    assert_eq!(timing.renew_every, Duration::from_millis(50));
    assert_eq!(timing.reply_margin, Duration::from_millis(50));
    assert_eq!(timing.lapse_grace(), Duration::from_millis(200));
}

/// The grace outlasts a renewal round that started just before the
/// lease lapsed: its coverage wait plus its reply's read timeout.
#[test]
fn the_grace_covers_one_renewal_round_in_flight() {
    let timing = LeaseTiming::from_raft(Duration::from_millis(500), Duration::from_millis(50))
        .expect("timing");
    let longest_round = timing.renew_every + timing.rpc_read_timeout(Duration::ZERO);
    assert!(timing.lapse_grace() >= longest_round);
    assert_eq!(timing.lapse_grace(), Duration::from_millis(550));
}

/// The leader's reply deadline ends strictly inside the holder's read
/// timeout, for a renewal and for a barrier that waits first.
#[test]
fn the_leader_answers_before_the_holder_times_out() {
    let timing = LeaseTiming::from_raft(Duration::from_millis(500), Duration::from_millis(50))
        .expect("timing");
    assert_eq!(timing.leader_budget(), Duration::from_millis(450));
    assert_eq!(timing.rpc_read_timeout(Duration::ZERO), timing.lease);
    for wait in [Duration::ZERO, Duration::from_secs(3)] {
        let leader_done = wait + timing.leader_budget();
        let holder_gives_up = timing.rpc_read_timeout(wait);
        assert!(leader_done < holder_gives_up);
        assert_eq!(holder_gives_up - leader_done, timing.reply_margin);
    }
}

#[test]
fn a_heartbeat_at_or_above_the_election_timeout_is_refused() {
    assert!(LeaseTiming::from_raft(Duration::from_millis(50), Duration::from_millis(50)).is_err());
    assert!(LeaseTiming::from_raft(Duration::from_millis(50), Duration::ZERO).is_err());
}

/// The holder ends its lease a skew margin before the leader does, even
/// when the leader granted at the very moment the request left.
#[test]
fn the_holder_expires_early_by_the_skew_margin() {
    let timing = LeaseTiming::from_raft(Duration::from_millis(150), Duration::from_millis(50))
        .expect("timing");
    let sent_at = Instant::now();
    let holder_end = timing.holder_expiry(sent_at, timing.lease);
    let leader_end = sent_at + timing.lease;
    assert_eq!(leader_end - holder_end, timing.skew_margin);
    // A holder clock slow by a third of the lease still ends first: 100ms
    // of holder time is at most 133ms of real time, inside 150ms.
    let slow_real_elapsed = (holder_end - sent_at).mul_f64(4.0 / 3.0);
    assert!(sent_at + slow_real_elapsed <= leader_end);
}
