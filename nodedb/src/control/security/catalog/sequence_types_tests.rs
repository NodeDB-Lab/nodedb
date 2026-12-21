use super::*;

#[test]
fn validate_ok() {
    let seq = StoredSequence::new(2, 1, "s1".into(), "admin".into());
    assert!(seq.validate().is_ok());
}

#[test]
fn validate_zero_increment() {
    let mut seq = StoredSequence::new(2, 1, "s1".into(), "admin".into());
    seq.increment = 0;
    assert!(seq.validate().is_err());
}

#[test]
fn validate_min_gt_max() {
    let mut seq = StoredSequence::new(2, 1, "s1".into(), "admin".into());
    seq.min_value = 100;
    seq.max_value = 10;
    assert!(seq.validate().is_err());
}

#[test]
fn validate_start_out_of_range() {
    let mut seq = StoredSequence::new(2, 1, "s1".into(), "admin".into());
    seq.start_value = 0;
    seq.min_value = 1;
    assert!(seq.validate().is_err());
}
