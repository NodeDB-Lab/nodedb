use super::*;

#[test]
fn a_generated_key_is_64_hex_characters_and_differs_each_time() {
    let a = generate_key().expect("key");
    let b = generate_key().expect("key");
    assert_eq!(a.len(), 64);
    assert!(a.bytes().all(|c| c.is_ascii_hexdigit()));
    assert_ne!(a, b);
}

#[test]
fn the_hash_matches_only_its_key() {
    let key = generate_key().expect("key");
    let hash = hash_key(&key).expect("hash");
    assert!(!hash.contains(&key));
    assert!(key_matches(&hash, &key));
    assert!(!key_matches(&hash, "wrong"));
    assert!(!key_matches("not a hash", &key));
}

#[test]
fn five_wrong_keys_lock_the_user_and_a_good_key_clears_the_count() {
    let attempts = RecoveryAttempts::default();
    let t = Instant::now();
    for _ in 0..4 {
        assert!(!attempts.record_failure("root", t));
    }
    assert!(attempts.locked_for("root", t).is_none());
    assert!(attempts.record_failure("root", t));
    assert!(attempts.locked_for("root", t).is_some());
    assert!(attempts.locked_for("other", t).is_none());
    assert!(
        attempts
            .locked_for("root", t + LOCKOUT + Duration::from_secs(1))
            .is_none()
    );
    attempts.clear("root");
    assert!(attempts.locked_for("root", t).is_none());
}
