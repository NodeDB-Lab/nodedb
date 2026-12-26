use super::*;

#[test]
fn bucket_under_capacity_returns_false() {
    let mut bucket = RateBucket::new(5, Duration::from_secs(60));
    for _ in 0..5 {
        assert!(!bucket.record_and_check());
    }
}

#[test]
fn bucket_over_capacity_returns_true() {
    let mut bucket = RateBucket::new(5, Duration::from_secs(60));
    for _ in 0..5 {
        bucket.record_and_check();
    }
    assert!(bucket.record_and_check(), "6th event should exceed cap=5");
}

#[test]
fn a_refused_event_is_not_recorded() {
    let mut bucket = RateBucket::new(1, Duration::from_secs(60));
    assert!(!bucket.record_and_check());
    assert!(bucket.record_and_check());
    assert_eq!(bucket.count(), 1);
}
