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

/// Walk the table in pages of `count` and run `between` after each page.
fn page_through(
    t: &mut KvHashTable,
    count: usize,
    mut between: impl FnMut(&mut KvHashTable, &[Vec<u8>]),
) -> std::collections::BTreeSet<Vec<u8>> {
    let mut seen = std::collections::BTreeSet::new();
    let mut cursor = 0;
    loop {
        let mut page = Vec::new();
        cursor = t
            .visit_page(cursor, count, 0, None, |key, _, _| {
                page.push(key.to_vec());
                Ok::<_, std::convert::Infallible>(true)
            })
            .expect("infallible");
        seen.extend(page.iter().cloned());
        if cursor == 0 {
            return seen;
        }
        between(t, &page);
    }
}

fn filled(keys: u32) -> KvHashTable {
    let mut t = KvHashTable::new(16, 0.75, 4, 64);
    for i in 0..keys {
        put(&mut t, &format!("k:{i}"), i);
    }
    t
}

fn put(t: &mut KvHashTable, key: &str, id: u32) {
    t.put(key.as_bytes(), b"v", NO_EXPIRY, Surrogate::new(id + 1), 1);
}

#[test]
fn pages_of_an_unchanged_table_hold_each_key_once() {
    for keys in [0, 1, 7, 50, 300] {
        let mut t = filled(keys);
        let mut visits = 0;
        let seen = page_through(&mut t, 10, |_, page| visits += page.len());
        assert_eq!(seen.len(), keys as usize);
        assert!(visits <= keys as usize, "a key came back twice");
    }
}

/// The client deletes the even keys of each page it reads. The deletes shift
/// later entries back, and every odd key is still returned.
#[test]
fn keys_that_stay_are_visited_when_a_page_is_deleted() {
    let mut t = filled(300);
    let even = |key: &[u8]| (key[key.len() - 1] - b'0').is_multiple_of(2);
    let seen = page_through(&mut t, 10, |t, page| {
        for key in page.iter().filter(|key| even(key)) {
            t.delete(key, 2);
        }
    });
    let odd = seen.iter().filter(|key| !even(key)).count();
    assert_eq!(odd, 150);
}

/// New keys grow the table several times during the walk. Every key of the
/// start is returned, whether a page falls inside a rehash or not.
#[test]
fn keys_that_stay_are_visited_when_the_table_grows() {
    for added in [1, 3, 10, 40] {
        let mut t = filled(300);
        let mut next = 0;
        let seen = page_through(&mut t, 10, |t, _| {
            // The writes stop, so the walk ends.
            for _ in 0..added {
                if next < 3000 {
                    put(t, &format!("new:{next}"), 1000 + next);
                    next += 1;
                }
            }
        });
        let old = seen.iter().filter(|key| key.starts_with(b"k:")).count();
        assert_eq!(old, 300, "{added} keys added per page");
    }
}
