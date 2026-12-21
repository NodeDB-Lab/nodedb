use super::*;

#[test]
fn new_bucket_full() {
    let bucket = TokenBucket::new(100, 50.0);
    assert_eq!(bucket.available(), 100);
    assert_eq!(bucket.capacity(), 100);
}

#[test]
fn consume_tokens() {
    let bucket = TokenBucket::new(10, 10.0);
    assert!(bucket.try_acquire(5));
    assert_eq!(bucket.available(), 5);
    assert!(bucket.try_acquire(5));
    assert_eq!(bucket.available(), 0);
    assert!(!bucket.try_acquire(1)); // Empty.
}

#[test]
fn overconsume_rejected() {
    let bucket = TokenBucket::new(5, 10.0);
    assert!(!bucket.try_acquire(6)); // Over capacity.
    assert_eq!(bucket.available(), 5); // Unchanged.
}

#[test]
fn cost_multiplier() {
    let bucket = TokenBucket::new(100, 50.0);
    assert!(bucket.try_acquire(20)); // vector_search cost = 20
    assert_eq!(bucket.available(), 80);
}

#[test]
fn retry_after_when_empty() {
    let bucket = TokenBucket::new(1, 10.0);
    bucket.try_acquire(1);
    assert!(bucket.retry_after_ms() > 0);
}
