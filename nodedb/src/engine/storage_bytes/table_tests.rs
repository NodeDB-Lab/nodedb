use super::*;

#[test]
fn a_row_counts_its_key_and_its_value() {
    assert_eq!(row_bytes(10, 5), 15);
    assert_eq!(row_bytes(0, 0), 0);
    assert_eq!(row_bytes(usize::MAX, 1), i64::MAX);
}
