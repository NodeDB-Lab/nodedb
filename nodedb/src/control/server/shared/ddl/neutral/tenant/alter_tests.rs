use super::*;

#[test]
fn a_quota_above_32_bits_is_refused_not_wrapped() {
    assert_eq!(quota_u32("max_qps", 4_294_967_295).unwrap(), u32::MAX);
    assert!(quota_u32("max_qps", 4_294_967_296).is_err());
    assert!(quota_u32("max_qps", u64::MAX).is_err());
}
