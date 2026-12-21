use super::*;
use crate::control::security::risk::client_ip_from_peer;

fn parts_with(addr: Option<SocketAddr>) -> Parts {
    let (mut parts, _) = axum::http::Request::new(()).into_parts();
    if let Some(addr) = addr {
        parts.extensions.insert(ConnectInfo(addr));
    }
    parts
}

/// The formatted address must survive `client_ip_from_peer`, which is
/// what the risk scorer and the IP blacklist key on.
#[test]
fn formats_v4_peer_so_the_guards_can_parse_it() {
    let parts = parts_with(Some("10.1.2.3:54321".parse().expect("valid address")));
    let peer = peer_addr_from_parts(&parts).expect("connect info present");

    assert_eq!(peer, "10.1.2.3:54321");
    assert_eq!(client_ip_from_peer(&peer).as_deref(), Some("10.1.2.3"));
}

#[test]
fn formats_v6_peer_so_the_guards_can_parse_it() {
    let parts = parts_with(Some("[::1]:54321".parse().expect("valid address")));
    let peer = peer_addr_from_parts(&parts).expect("connect info present");

    assert_eq!(peer, "[::1]:54321");
    assert_eq!(client_ip_from_peer(&peer).as_deref(), Some("::1"));
}

#[test]
fn missing_connect_info_fails_closed() {
    let parts = parts_with(None);

    assert!(
        matches!(peer_addr_from_parts(&parts), Err(ApiError::Internal(_))),
        "a request with no resolvable peer address must not be admitted"
    );
}
