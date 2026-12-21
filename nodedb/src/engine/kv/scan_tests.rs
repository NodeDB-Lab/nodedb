use nodedb_types::Surrogate;

use super::*;
use crate::engine::kv::entry::NO_EXPIRY;

#[test]
fn glob_basic() {
    assert!(glob_match(b"key_*", b"key_12345"));
    assert!(glob_match(b"*", b"anything"));
    assert!(glob_match(b"", b""));
    assert!(!glob_match(b"", b"notempty"));
    assert!(glob_match(b"exact", b"exact"));
    assert!(!glob_match(b"exact", b"wrong"));
}

#[test]
fn glob_question_mark() {
    assert!(glob_match(b"key_??", b"key_ab"));
    assert!(!glob_match(b"key_??", b"key_a"));
    assert!(!glob_match(b"key_??", b"key_abc"));
}

#[test]
fn glob_star_in_middle() {
    assert!(glob_match(b"a*z", b"abcz"));
    assert!(glob_match(b"a*z", b"az"));
    assert!(!glob_match(b"a*z", b"abcx"));
}

#[test]
fn matches_pattern_none_matches_all() {
    assert!(matches_pattern(b"anything", None));
}

#[test]
fn scan_basic() {
    let mut t = KvHashTable::new(16, 0.75, 4, 64);
    for i in 0..5u8 {
        t.put(
            &[i],
            &[i * 10],
            NO_EXPIRY,
            Surrogate::new(u32::from(i) + 1),
            1,
        );
    }

    let (entries, next) = t.scan(0, 100, 0, None);
    assert_eq!(entries.len(), 5);
    assert_eq!(next, 0); // Scan complete.
}

#[test]
fn scan_with_count_limit() {
    let mut t = KvHashTable::new(16, 0.75, 4, 64);
    for i in 0..10u8 {
        t.put(
            &[i],
            &[i * 10],
            NO_EXPIRY,
            Surrogate::new(u32::from(i) + 1),
            1,
        );
    }

    let (entries, next) = t.scan(0, 3, 0, None);
    assert_eq!(entries.len(), 3);
    assert_ne!(next, 0); // More entries available.

    // Continue from cursor.
    let (entries2, _) = t.scan(next, 100, 0, None);
    assert_eq!(entries.len() + entries2.len(), 10);
}

#[test]
fn scan_skips_expired() {
    let mut t = KvHashTable::new(16, 0.75, 4, 64);
    t.put(b"alive", b"v", NO_EXPIRY, Surrogate::new(1), 1);
    t.put(b"dead", b"v", 500, Surrogate::new(2), 1); // Expires at 500.

    let (entries, _) = t.scan(0, 100, 1000, None);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].0, b"alive");
}
