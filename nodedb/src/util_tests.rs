use super::*;

#[test]
fn deterministic() {
    assert_eq!(fnv1a_hash(b"hello"), fnv1a_hash(b"hello"));
}

#[test]
fn distinct() {
    assert_ne!(fnv1a_hash(b"hello"), fnv1a_hash(b"world"));
}

#[test]
fn empty_input() {
    // Should return the offset basis for empty input.
    assert_eq!(fnv1a_hash(b""), 0xcbf29ce484222325);
}
