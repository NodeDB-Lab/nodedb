use super::*;

#[test]
fn forced_drain_snapshots_exact_active_connection_ids() {
    use crate::control::server::shared::session::ConnectionId;

    let peer: SocketAddr = "127.0.0.1:7001".parse().expect("valid address");
    let local: SocketAddr = "127.0.0.1:5432".parse().expect("valid address");
    let first = ConnectionId::new(1).expect("nonzero identifier");
    let second = ConnectionId::new(2).expect("nonzero identifier");
    let mut active = HashMap::from([
        (
            first,
            PgConnectionContext {
                id: first,
                peer_addr: peer,
                local_addr: local,
            },
        ),
        (
            second,
            PgConnectionContext {
                id: second,
                peer_addr: peer,
                local_addr: local,
            },
        ),
    ]);
    active.remove(&first);

    assert_eq!(forced_drain_cleanup_ids(&active), vec![second]);
}

#[test]
fn active_map_keeps_duplicate_peer_contexts_by_distinct_id() {
    use crate::control::server::shared::session::ConnectionId;

    let peer: SocketAddr = "127.0.0.1:7001".parse().expect("valid address");
    let local: SocketAddr = "127.0.0.1:5432".parse().expect("valid address");
    let first = ConnectionId::new(1).expect("nonzero identifier");
    let second = ConnectionId::new(2).expect("nonzero identifier");
    let active = HashMap::from([
        (
            first,
            PgConnectionContext {
                id: first,
                peer_addr: peer,
                local_addr: local,
            },
        ),
        (
            second,
            PgConnectionContext {
                id: second,
                peer_addr: peer,
                local_addr: local,
            },
        ),
    ]);

    assert_eq!(active.len(), 2);
    assert_eq!(active.get(&first).expect("first context").peer_addr, peer);
    assert_eq!(active.get(&second).expect("second context").peer_addr, peer);
}
