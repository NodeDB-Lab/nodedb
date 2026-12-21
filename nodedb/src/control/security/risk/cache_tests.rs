use super::*;

#[test]
fn records_and_recalls_an_ip() {
    let mut cache = KnownIpCache::new();
    assert!(!cache.contains("u1", "10.0.0.1"));
    cache.record("u1", "10.0.0.1", 8);
    assert!(cache.contains("u1", "10.0.0.1"));
    assert!(!cache.contains("u1", "10.0.0.2"));
}

#[test]
fn per_user_ip_list_is_bounded() {
    let mut cache = KnownIpCache::new();
    for i in 0..(MAX_IPS_PER_USER + 10) {
        cache.record("u1", &format!("10.0.0.{i}"), 8);
    }
    // The oldest addresses were evicted; the newest are retained.
    assert!(!cache.contains("u1", "10.0.0.0"));
    assert!(cache.contains("u1", &format!("10.0.0.{}", MAX_IPS_PER_USER + 9)));
}

#[test]
fn user_count_is_bounded() {
    let mut cache = KnownIpCache::new();
    for i in 0..100 {
        cache.record(&format!("u{i}"), "10.0.0.1", 8);
    }
    assert_eq!(cache.tracked_users(), 8);
    assert!(!cache.contains("u0", "10.0.0.1"));
    assert!(cache.contains("u99", "10.0.0.1"));
}

#[test]
fn zero_max_users_tracks_nothing() {
    let mut cache = KnownIpCache::new();
    cache.record("u1", "10.0.0.1", 0);
    assert_eq!(cache.tracked_users(), 0);
    assert!(!cache.contains("u1", "10.0.0.1"));
}
