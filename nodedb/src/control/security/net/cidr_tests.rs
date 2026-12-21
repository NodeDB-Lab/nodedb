use super::*;

fn ip(s: &str) -> IpAddr {
    s.parse().expect("ip")
}

fn cidr(s: &str) -> Cidr {
    Cidr::parse(s).expect("cidr")
}

#[test]
fn ranges_contain_their_addresses() {
    assert!(cidr("10.0.0.0/8").contains(&ip("10.255.255.255")));
    assert!(!cidr("10.0.0.0/8").contains(&ip("11.0.0.1")));
    assert!(cidr("192.168.1.0/24").contains(&ip("192.168.1.254")));
    assert!(!cidr("192.168.1.0/24").contains(&ip("192.168.2.1")));
    assert!(cidr("2001:db8::/32").contains(&ip("2001:db8:ffff::1")));
    assert!(!cidr("2001:db8::/32").contains(&ip("2001:db9::1")));
    assert!(cidr("fd00::/8").contains(&ip("fd12::1")));
    assert!(!cidr("fd00::/8").contains(&ip("fe80::1")));
    assert_eq!(cidr("10.0.0.0/8").prefix_len(), 8);
}

#[test]
fn a_bare_address_is_a_single_host() {
    let host = cidr("192.168.1.100");
    assert_eq!(host.prefix_len(), 32);
    assert!(host.contains(&ip("192.168.1.100")));
    assert!(!host.contains(&ip("192.168.1.101")));
    let host6 = cidr("2001:db8::1");
    assert_eq!(host6.prefix_len(), 128);
    assert!(host6.contains(&ip("2001:db8::1")));
    assert!(!host6.contains(&ip("2001:db8::2")));
}

#[test]
fn a_block_matches_only_its_own_family() {
    // `::a00:1` has the same low 32 bits as `10.0.0.1`.
    assert!(!cidr("10.0.0.0/8").contains(&ip("::a00:1")));
    assert!(!cidr("0.0.0.0/0").contains(&ip("2001:db8::1")));
    assert!(!cidr("::/0").contains(&ip("10.0.0.1")));
    assert!(cidr("0.0.0.0/0").contains(&ip("10.0.0.1")));
    assert!(cidr("::/0").contains(&ip("2001:db8::1")));
}

#[test]
fn a_mapped_address_matches_as_ipv4() {
    assert!(cidr("10.0.0.0/8").contains(&ip("::ffff:10.0.0.5")));
}

#[test]
fn a_block_inside_the_mapped_range_is_its_ipv4_block() {
    let mapped_slash_8 = cidr("::ffff:10.0.0.0/104");
    assert_eq!(mapped_slash_8, cidr("10.0.0.0/8"));
    assert_eq!(mapped_slash_8.prefix_len(), 8);
    assert!(mapped_slash_8.contains(&ip("10.1.2.3")));
    assert!(mapped_slash_8.contains(&ip("::ffff:10.1.2.3")));
    assert!(!mapped_slash_8.contains(&ip("11.0.0.1")));
    assert!(!mapped_slash_8.contains(&ip("::ffff:11.0.0.1")));

    assert_eq!(cidr("::ffff:0:0/96"), cidr("0.0.0.0/0"));
    assert_eq!(cidr("::ffff:192.168.1.100"), cidr("192.168.1.100"));
}

/// A shorter prefix reaches outside the mapped range, so it stays IPv6.
#[test]
fn a_block_wider_than_the_mapped_range_stays_ipv6() {
    assert!(!cidr("::ffff:0:0/95").contains(&ip("10.0.0.1")));
    assert!(cidr("::ffff:0:0/95").contains(&ip("::fffe:0:1")));
}

#[test]
fn malformed_input_is_refused() {
    for bad in [
        "not-an-ip",
        "10.0.0.0/33",
        "::/129",
        "10.0.0.0/",
        "10.0.0.0/x",
    ] {
        assert!(Cidr::parse(bad).is_none(), "{bad}");
    }
}
