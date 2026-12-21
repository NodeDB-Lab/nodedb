use super::*;

#[test]
fn a_limit_past_the_ordinal_range_is_an_error_and_never_saturates() {
    assert_eq!(
        window_nanos(std::time::Duration::from_secs(5)).expect("in range"),
        5_000_000_000
    );
    let refused = window_nanos(std::time::Duration::from_secs(u64::MAX));
    assert!(matches!(refused, Err(crate::Error::Config { .. })));
}

/// A malformed name is an error here. It never reads as a collection the
/// catalog does not hold, which skips the refusal.
#[test]
fn a_malformed_plan_name_is_an_error() {
    let database = crate::types::DatabaseId::new(7);
    assert!(catalog_name(database, "x/orders").is_err());
}
