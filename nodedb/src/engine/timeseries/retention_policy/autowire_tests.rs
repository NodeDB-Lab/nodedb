use super::*;

#[test]
fn format_interval() {
    assert_eq!(format_interval_ms(60_000), "1m");
    assert_eq!(format_interval_ms(3_600_000), "1h");
    assert_eq!(format_interval_ms(86_400_000), "1d");
    assert_eq!(format_interval_ms(30_000), "30s");
    assert_eq!(format_interval_ms(1_500), "1500ms");
}
