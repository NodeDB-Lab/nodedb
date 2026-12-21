use super::*;

#[test]
fn a_point_passes_and_a_range_is_refused() {
    assert_eq!(valid_time_point(ValidTime::Any, "graph").ok(), Some(None));
    assert_eq!(
        valid_time_point(ValidTime::At(5), "graph").ok(),
        Some(Some(5))
    );
    assert!(matches!(
        valid_time_point(ValidTime::Range(1, 2), "document"),
        Err(crate::Error::FeatureNotSupported { .. })
    ));
}
