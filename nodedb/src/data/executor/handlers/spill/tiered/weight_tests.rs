use super::*;

#[test]
fn tuple_weights_sum_their_fields() {
    assert_eq!(7u64.spill_weight(), 8);
    assert_eq!((1u32, 2u64).spill_weight(), 12);
    assert_eq!(
        (1u8, 2u32, 3u64, String::from("ab")).spill_weight(),
        1 + 4 + 8 + HEADER + 2
    );
}
