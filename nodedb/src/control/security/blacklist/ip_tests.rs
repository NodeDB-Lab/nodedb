use super::*;

#[test]
fn check_against_list() {
    let entries = vec!["10.0.0.0/8".into(), "192.168.1.100".into()];
    assert_eq!(
        check_ip_against_cidrs("10.0.0.5", &entries),
        Some("10.0.0.0/8")
    );
    assert_eq!(
        check_ip_against_cidrs("192.168.1.100", &entries),
        Some("192.168.1.100")
    );
    assert_eq!(check_ip_against_cidrs("172.16.0.1", &entries), None);
}

#[test]
fn normalize_peer_ip_strips_port() {
    assert_eq!(
        normalize_peer_ip("10.0.0.5:54321"),
        Some("10.0.0.5".parse().unwrap())
    );
    assert_eq!(
        normalize_peer_ip("[::1]:54321"),
        Some("::1".parse().unwrap())
    );
}

#[test]
fn normalize_peer_ip_accepts_bare_addr() {
    assert_eq!(
        normalize_peer_ip("10.0.0.5"),
        Some("10.0.0.5".parse().unwrap())
    );
    assert_eq!(normalize_peer_ip("::1"), Some("::1".parse().unwrap()));
}

#[test]
fn normalize_peer_ip_returns_a_mapped_peer_in_its_ipv4_form() {
    let v4 = Some("10.0.0.5".parse().unwrap());
    assert_eq!(normalize_peer_ip("::ffff:10.0.0.5"), v4);
    assert_eq!(normalize_peer_ip("[::ffff:10.0.0.5]:54321"), v4);
}

#[test]
fn normalize_peer_ip_rejects_garbage() {
    assert_eq!(normalize_peer_ip("not-an-ip"), None);
}

#[test]
fn cidr_set_find_matches_and_skips_expired() {
    let mut set: CidrSet<bool> = CidrSet::new();
    set.upsert(
        "ip:10.0.0.0/8".into(),
        Cidr::parse("10.0.0.0/8").unwrap(),
        false, // not expired
    );
    set.upsert(
        "ip:192.168.0.0/16".into(),
        Cidr::parse("192.168.0.0/16").unwrap(),
        true, // expired
    );

    // A match is returned for the live range, and the expired range is
    // reported for eviction even though it did not match this address:
    // the scan visits every entry anyway, so sweeping expired ones as it
    // goes is free and keeps the set from accumulating dead ranges that
    // no query ever happens to match.
    let (found, expired) = set.find(&"10.0.0.5".parse().unwrap(), |v| *v);
    assert_eq!(found, Some(false));
    assert_eq!(expired, vec!["ip:192.168.0.0/16".to_string()]);

    // An address inside an expired range does not match, and that range
    // is still reported for eviction.
    let (found, expired) = set.find(&"192.168.1.1".parse().unwrap(), |v| *v);
    assert_eq!(found, None);
    assert_eq!(expired, vec!["ip:192.168.0.0/16".to_string()]);
}

#[test]
fn cidr_set_remove_and_upsert_replace() {
    let mut set: CidrSet<u32> = CidrSet::new();
    set.upsert(
        "ip:10.0.0.0/8".into(),
        Cidr::parse("10.0.0.0/8").unwrap(),
        1,
    );
    set.upsert(
        "ip:10.0.0.0/8".into(),
        Cidr::parse("10.0.0.0/8").unwrap(),
        2,
    );
    assert_eq!(set.len(), 1);
    let (found, _) = set.find(&"10.0.0.5".parse().unwrap(), |_| false);
    assert_eq!(found, Some(2));

    assert!(set.remove("ip:10.0.0.0/8"));
    assert!(set.is_empty());
    assert!(!set.remove("ip:10.0.0.0/8"));
}
