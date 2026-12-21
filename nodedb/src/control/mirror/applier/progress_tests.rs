use super::*;

#[test]
fn each_mint_of_a_term_rises() {
    let mut mint = EpochMint::default();
    assert_eq!(mint.next(3, 0), Some((3 << 32) | 1));
    assert_eq!(mint.next(3, (3 << 32) | 1), Some((3 << 32) | 2));
    assert_eq!(mint.next(4, (3 << 32) | 2), Some((4 << 32) | 1));
}

/// A restart in one term loses the counter. The fence holds it.
#[test]
fn a_mint_lands_above_the_fence_of_its_own_term() {
    let mut mint = EpochMint::default();
    assert_eq!(mint.next(3, (3 << 32) | 9), Some((3 << 32) | 10));
}

#[test]
fn a_later_terms_fence_stops_the_mint() {
    let mut mint = EpochMint::default();
    assert_eq!(mint.next(3, 4 << 32), None);
}

#[test]
fn a_missing_seal_is_not_sealed() {
    assert!(!sealed(None, 1));
    assert!(!sealed(Some(1), 2));
    assert!(sealed(Some(2), 2));
    assert!(sealed(Some(3), 2));
}
