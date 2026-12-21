use super::*;

#[test]
fn round_up_read_handles_valid_and_overflow() {
    assert_eq!(round_up_read(0), Some(0));
    assert_eq!(round_up_read(4097), Some(8192));
    assert_eq!(round_up_read(usize::MAX), None);
    assert_eq!(round_up_read(usize::MAX - ALIGNMENT + 2), None);
    assert_eq!(
        round_up_read(usize::MAX - ALIGNMENT + 1),
        Some(usize::MAX - ALIGNMENT + 1)
    );
}
