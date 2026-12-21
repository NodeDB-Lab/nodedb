use super::*;

#[test]
fn only_buffered_is_not_durable() {
    assert!(!ProposeOutcome::Buffered.is_durable());
    assert!(ProposeOutcome::Replicated { log_index: 7 }.is_durable());
}

#[test]
fn log_index_is_zero_for_buffered() {
    assert_eq!(ProposeOutcome::Replicated { log_index: 7 }.log_index(), 7);
    assert_eq!(ProposeOutcome::Buffered.log_index(), 0);
}
