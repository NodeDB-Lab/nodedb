use super::*;

#[test]
fn the_period_is_the_configured_interval() {
    assert_eq!(storage_sample_period(30_000), Duration::from_secs(30));
    assert_eq!(storage_sample_period(0), Duration::from_millis(1));
}
