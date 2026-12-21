use super::peer_is_loopback;

#[test]
fn a_mapped_ipv4_loopback_is_loopback() {
    assert!(peer_is_loopback("127.0.0.1".parse().unwrap()));
    assert!(peer_is_loopback("::1".parse().unwrap()));
    assert!(peer_is_loopback("::ffff:127.0.0.1".parse().unwrap()));
    assert!(!peer_is_loopback("::ffff:10.0.0.1".parse().unwrap()));
}
