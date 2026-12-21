use super::*;

#[test]
fn exactly_the_limit_fits() {
    let mut b = SampleBudget::new(3);
    assert_eq!(b.fetch_limit(), 4);
    b.charge(3).unwrap();
    assert_eq!(b.fetch_limit(), 1);
    b.charge(0).unwrap();
}

#[test]
fn one_past_the_limit_fails() {
    let mut b = SampleBudget::new(3);
    b.charge(2).unwrap();
    assert!(matches!(
        b.charge(2),
        Err(PromqlError::TooManySamples { limit: 3 })
    ));
}
