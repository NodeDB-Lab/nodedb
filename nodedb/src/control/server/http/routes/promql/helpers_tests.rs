use super::*;

#[test]
fn step_accepts_durations_and_seconds() {
    assert_eq!(parse_step("15s").unwrap(), 15_000);
    assert_eq!(parse_step("1m").unwrap(), 60_000);
    assert_eq!(parse_step("0.5").unwrap(), 500);
}

#[test]
fn bad_step_is_an_error() {
    for raw in ["", "abc", "0", "-5", "NaN"] {
        assert!(parse_step(raw).is_err(), "{raw:?}");
    }
}

#[test]
fn series_matcher_must_be_a_selector() {
    let read = parse_series_matcher(r#"up{job="api"}"#, 1, 2).unwrap();
    assert_eq!(read.name.as_deref(), Some("up"));
    assert_eq!(read.matchers.len(), 1);
    assert!(parse_series_matcher("sum(up)", 1, 2).is_err());
    assert!(parse_series_matcher(r#"up{job=~"("}"#, 1, 2).is_err());
}
