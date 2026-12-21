use super::*;

#[test]
fn only_a_late_registration_without_backfill_is_partial() {
    assert_eq!(
        IndexCoverage::of_registration(true, 10),
        IndexCoverage::Complete
    );
    assert_eq!(
        IndexCoverage::of_registration(false, 0),
        IndexCoverage::Complete
    );
    assert_eq!(
        IndexCoverage::of_registration(false, 10),
        IndexCoverage::SinceRegistration
    );
}
