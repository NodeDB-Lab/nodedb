use super::*;

#[test]
fn blacklist_user_and_check() {
    let store = BlacklistStore::new();
    store.blacklist_user("user_42", "spam", "admin", 0).unwrap();

    assert!(store.check_user("user_42").is_some());
    assert!(store.check_user("user_99").is_none());
}

#[test]
fn blacklist_ip_and_check() {
    let store = BlacklistStore::new();
    store
        .blacklist_ip("192.168.1.100", "abuse", "admin", 0)
        .unwrap();

    assert!(store.check_ip("192.168.1.100").is_some());
    assert!(store.check_ip("10.0.0.1").is_none());
}

#[test]
fn expired_entry_not_returned() {
    let store = BlacklistStore::new();
    // Expires 1 second in the past.
    let past = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        - 1;
    store
        .blacklist_user("user_expired", "test", "admin", past)
        .unwrap();

    assert!(store.check_user("user_expired").is_none());
}

#[test]
fn unblacklist_removes_entry() {
    let store = BlacklistStore::new();
    store.blacklist_user("user_42", "spam", "admin", 0).unwrap();
    assert!(store.check_user("user_42").is_some());

    store.unblacklist_user("user_42").expect("lift the ban");
    assert!(store.check_user("user_42").is_none());
}

#[test]
fn list_filters_by_kind() {
    let store = BlacklistStore::new();
    store.blacklist_user("u1", "spam", "admin", 0).unwrap();
    store.blacklist_ip("1.2.3.4", "abuse", "admin", 0).unwrap();

    assert_eq!(store.list(Some("user")).len(), 1);
    assert_eq!(store.list(Some("ip")).len(), 1);
    assert_eq!(store.list(None).len(), 2);
}

#[test]
fn exact_ip_entry_still_matches() {
    let store = BlacklistStore::new();
    store
        .blacklist_ip("192.168.1.100", "abuse", "admin", 0)
        .unwrap();

    let entry = store.check_ip("192.168.1.100").expect("exact match");
    assert_eq!(entry.reason, "abuse");
    assert!(store.check_ip("192.168.1.101").is_none());
}

/// A dual-stack listener reports an IPv4 peer in its mapped form, and an
/// entry may name it either way. Every combination matches.
#[test]
fn an_ipv4_mapped_entry_and_peer_match_as_ipv4() {
    let store = BlacklistStore::new();
    store
        .blacklist_ip("::ffff:10.0.0.0/104", "mapped range", "admin", 0)
        .expect("a mapped /104 is a valid range");
    for peer in [
        "10.1.2.3",
        "::ffff:10.1.2.3",
        "10.1.2.3:5432",
        "[::ffff:10.1.2.3]:5432",
    ] {
        assert!(store.check_ip(peer).is_some(), "{peer}");
    }
    assert!(store.check_ip("::ffff:11.1.2.3").is_none());

    store
        .blacklist_ip("192.168.1.100", "v4 entry", "admin", 0)
        .expect("blacklist");
    assert!(store.check_ip("::ffff:192.168.1.100").is_some());

    store
        .blacklist_ip("::ffff:172.16.0.1", "mapped entry", "admin", 0)
        .expect("blacklist");
    assert!(store.check_ip("172.16.0.1").is_some());
    assert!(store.unblacklist_ip("172.16.0.1").expect("lift the ban"));
    assert!(store.check_ip("::ffff:172.16.0.1").is_none());
}

#[test]
fn cidr_entry_matches_address_in_range() {
    let store = BlacklistStore::new();
    store
        .blacklist_ip("10.0.0.0/8", "blocked network", "admin", 0)
        .unwrap();

    let entry = store.check_ip("10.0.0.5").expect("in-range address");
    assert_eq!(entry.reason, "blocked network");
    let entry = store.check_ip("10.255.255.255").expect("in-range address");
    assert_eq!(entry.reason, "blocked network");
}

#[test]
fn cidr_entry_does_not_match_address_outside_range() {
    let store = BlacklistStore::new();
    store
        .blacklist_ip("10.0.0.0/8", "blocked network", "admin", 0)
        .unwrap();

    assert!(store.check_ip("11.0.0.1").is_none());
    assert!(store.check_ip("192.168.1.1").is_none());
}

#[test]
fn expired_cidr_entry_does_not_match() {
    let store = BlacklistStore::new();
    let past = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        - 1;
    store
        .blacklist_ip("10.0.0.0/8", "blocked network", "admin", past)
        .unwrap();

    assert!(store.check_ip("10.0.0.5").is_none());
}

#[test]
fn ipv6_cidr_entry_matches_address_in_range() {
    let store = BlacklistStore::new();
    store
        .blacklist_ip("2001:db8::/32", "blocked network", "admin", 0)
        .unwrap();

    assert!(store.check_ip("2001:db8::1").is_some());
    assert!(store.check_ip("2001:db9::1").is_none());
}

#[test]
fn check_ip_matches_addr_with_port_suffix() {
    let store = BlacklistStore::new();
    store
        .blacklist_ip("10.0.0.0/8", "blocked network", "admin", 0)
        .unwrap();
    store
        .blacklist_ip("192.168.1.100", "abuse", "admin", 0)
        .unwrap();
    store
        .blacklist_ip("2001:db8::/32", "blocked network", "admin", 0)
        .unwrap();

    // Peer address strings may arrive with a port attached — it must
    // not defeat either the exact-match or CIDR-range lookup, for
    // IPv4 or IPv6.
    assert!(store.check_ip("10.0.0.5:54321").is_some());
    assert!(store.check_ip("192.168.1.100:54321").is_some());
    assert!(store.check_ip("[2001:db8::1]:443").is_some());
    assert!(store.check_ip("[2001:db9::1]:443").is_none());
}

#[test]
fn invalid_cidr_range_is_rejected() {
    let store = BlacklistStore::new();
    let err = store
        .blacklist_ip("10.0.0.0/33", "bad", "admin", 0)
        .unwrap_err();
    assert!(err.to_string().contains("invalid CIDR range"));
}

#[test]
fn invalid_ip_address_is_rejected() {
    let store = BlacklistStore::new();
    let err = store
        .blacklist_ip("not-an-ip", "bad", "admin", 0)
        .unwrap_err();
    assert!(err.to_string().contains("invalid IP address"));
}

#[test]
fn unblacklist_removes_cidr_entry() {
    let store = BlacklistStore::new();
    store
        .blacklist_ip("10.0.0.0/8", "blocked network", "admin", 0)
        .unwrap();
    assert!(store.check_ip("10.0.0.5").is_some());

    assert!(store.unblacklist_ip("10.0.0.0/8").expect("lift the ban"));
    assert!(store.check_ip("10.0.0.5").is_none());
}

/// An IPv6 address has several valid spellings. Removal must canonicalize
/// the same way the add path does, or an operator who lifts a ban using a
/// different (equally valid) spelling gets a silent no-op and the ban
/// stays in force.
#[test]
fn unblacklist_ipv6_matches_non_canonical_spelling() {
    let store = BlacklistStore::new();
    store
        .blacklist_ip("2001:0db8::1", "abuse", "admin", 0)
        .expect("blacklist a valid IPv6 address");
    assert!(store.check_ip("2001:db8::1").is_some());

    assert!(store.unblacklist_ip("2001:0db8::1").expect("lift the ban"));
    assert!(store.check_ip("2001:db8::1").is_none());
}

/// The add path refuses an invalid address, so no entry exists under one.
/// Removing it reports that nothing was removed.
#[test]
fn unblacklist_invalid_address_removes_nothing() {
    let store = BlacklistStore::new();
    assert!(!store.unblacklist_ip("not-an-ip").expect("no error"));
}

#[test]
fn list_and_count_include_cidr_entries() {
    let store = BlacklistStore::new();
    store.blacklist_user("u1", "spam", "admin", 0).unwrap();
    store
        .blacklist_ip("10.0.0.0/8", "blocked network", "admin", 0)
        .unwrap();
    store.blacklist_ip("1.2.3.4", "abuse", "admin", 0).unwrap();

    assert_eq!(store.count(), 3);
    assert_eq!(store.list(Some("ip")).len(), 2);
    assert_eq!(store.list(None).len(), 3);
}

#[test]
fn blacklist_persists_and_reloads_across_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("catalog.redb");

    {
        let catalog = SystemCatalog::open(&path).expect("open catalog");
        let store = BlacklistStore::open(catalog).expect("open blacklist store");
        store
            .blacklist_user("u_banned", "abuse", "admin", 0)
            .expect("ban user");
        store
            .blacklist_user("u_unbanned", "temp", "admin", 0)
            .expect("ban temp user");
        store
            .blacklist_ip("198.51.100.7", "ip ban", "admin", 0)
            .expect("ban exact ip");
        store
            .blacklist_ip("10.20.0.0/16", "cidr ban", "admin", 0)
            .expect("ban cidr");
        assert!(
            store
                .unblacklist_user("u_unbanned")
                .expect("unban temp user")
        );
    }

    let catalog = SystemCatalog::open(&path).expect("reopen catalog");
    let reloaded = BlacklistStore::open(catalog).expect("reopen blacklist store");
    assert!(reloaded.check_user("u_banned").is_some());
    assert!(reloaded.check_user("u_unbanned").is_none());
    assert!(reloaded.check_ip("198.51.100.7").is_some());
    assert!(reloaded.check_ip("10.20.1.9").is_some());
    assert!(reloaded.check_ip("10.21.1.9").is_none());
}
