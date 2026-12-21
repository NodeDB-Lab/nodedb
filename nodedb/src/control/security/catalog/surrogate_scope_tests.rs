use super::*;

#[test]
fn a_scope_range_holds_its_keys_and_no_neighbour() {
    let (lo, hi) = fwd_range(7);
    let inside = fwd_key(7, b"\xff\xff");
    assert!(lo.as_slice() <= inside.as_slice() && inside.as_slice() < hi.as_slice());
    assert!(fwd_key(8, b"").as_slice() >= hi.as_slice());
    let rev = rev_range(7);
    assert!(rev.contains(&rev_key(7, u32::MAX)));
    assert!(!rev.contains(&rev_key(8, 0)));
    assert!(!rev.contains(&rev_key(6, u32::MAX)));
}
