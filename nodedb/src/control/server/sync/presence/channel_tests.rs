use super::*;

fn make_peer(user_id: &str, session_id: &str) -> PeerState {
    PeerState {
        user_id: user_id.into(),
        session_id: session_id.into(),
        state: vec![0x01, 0x02],
        last_seen: Instant::now(),
    }
}

#[test]
fn upsert_and_broadcast() {
    let mut ch = ChannelState::new("doc:d1".into());
    assert!(ch.is_empty());

    let broadcast = ch.upsert_peer("s1", make_peer("alice", "s1"));
    assert_eq!(broadcast.channel, "doc:d1");
    assert_eq!(broadcast.peers.len(), 1);
    assert_eq!(broadcast.peers[0].user_id, "alice");
    assert_eq!(ch.peer_count(), 1);

    // Second peer.
    let broadcast = ch.upsert_peer("s2", make_peer("bob", "s2"));
    assert_eq!(broadcast.peers.len(), 2);
    assert_eq!(ch.peer_count(), 2);

    // Update existing peer.
    let broadcast = ch.upsert_peer("s1", make_peer("alice", "s1"));
    assert_eq!(broadcast.peers.len(), 2); // Still 2, not 3.
}

#[test]
fn remove_peer() {
    let mut ch = ChannelState::new("doc:d1".into());
    ch.upsert_peer("s1", make_peer("alice", "s1"));
    ch.upsert_peer("s2", make_peer("bob", "s2"));

    let leave = ch.remove_peer("s1").unwrap();
    assert_eq!(leave.user_id, "alice");
    assert_eq!(leave.channel, "doc:d1");
    assert_eq!(ch.peer_count(), 1);

    // Removing non-existent peer returns None.
    assert!(ch.remove_peer("s1").is_none());
}

#[test]
fn sweep_expired() {
    let mut ch = ChannelState::new("doc:d1".into());
    // Insert a peer with last_seen in the past.
    let mut old_peer = make_peer("alice", "s1");
    old_peer.last_seen = Instant::now() - std::time::Duration::from_secs(60);
    ch.upsert_peer("s1", old_peer);
    ch.upsert_peer("s2", make_peer("bob", "s2")); // Fresh peer.

    let leaves = ch.sweep_expired(30_000); // 30s TTL.
    assert_eq!(leaves.len(), 1);
    assert_eq!(leaves[0].user_id, "alice");
    assert_eq!(ch.peer_count(), 1); // Only bob remains.
}

#[test]
fn session_ids() {
    let mut ch = ChannelState::new("doc:d1".into());
    ch.upsert_peer("s1", make_peer("alice", "s1"));
    ch.upsert_peer("s2", make_peer("bob", "s2"));

    let ids: Vec<&str> = ch.session_ids().collect();
    assert_eq!(ids.len(), 2);
    assert!(ids.contains(&"s1"));
    assert!(ids.contains(&"s2"));
}

#[test]
fn a_listener_receives_broadcasts_without_being_present() {
    let mut ch = ChannelState::new("shape:orders".into());
    ch.add_listener("watcher");
    assert!(!ch.is_empty());
    ch.upsert_peer("s1", make_peer("alice", "s1"));
    ch.add_listener("s1");

    let mut ids: Vec<&str> = ch.session_ids().collect();
    ids.sort_unstable();
    assert_eq!(ids, vec!["s1", "watcher"], "each session once");
    assert_eq!(
        ch.build_broadcast().peers.len(),
        1,
        "a listener is not present"
    );

    ch.remove_peer("s1");
    ch.remove_listener("s1");
    ch.remove_listener("watcher");
    assert!(ch.is_empty());
}
