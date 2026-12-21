use super::*;

#[test]
fn default_config() {
    let cfg = PresenceConfig::default();
    assert_eq!(cfg.ttl_ms, 30_000);
    assert_eq!(cfg.sweep_interval_ms, 5_000);
    assert_eq!(cfg.max_channels_per_session, 64);
    assert_eq!(cfg.max_subscribers_per_channel, 1024);
}

#[test]
fn peer_state_elapsed() {
    let peer = PeerState {
        user_id: "u1".into(),
        session_id: "s1".into(),
        state: vec![],
        last_seen: Instant::now(),
    };
    // Should be very close to 0.
    assert!(peer.elapsed_ms() < 100);
}
