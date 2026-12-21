use super::parse_duration_secs;

#[test]
fn parse_duration_secs_valid_and_overflow() {
    assert_eq!(parse_duration_secs("1 hour").unwrap(), 3_600);
    assert_eq!(parse_duration_secs("2 hours").unwrap(), 7_200);
    assert_eq!(parse_duration_secs("15 minutes").unwrap(), 900);
    assert_eq!(parse_duration_secs("1 day").unwrap(), 86_400);
    assert_eq!(parse_duration_secs("120").unwrap(), 120);

    for bad in [
        "",
        "   ",
        "hours",
        "minutes",
        "days",
        "5124095576030432 hours",
        "18446744073709551615 hours",
        "307445734561825861 minutes",
        "18446744073709551615 minutes",
        "213503982334602 days",
        "18446744073709551615 days",
        "not_a_duration",
    ] {
        let err = parse_duration_secs(bad).expect_err(bad);
        assert_eq!(err.sqlstate, "42601", "unexpected sqlstate for {bad}");
    }
}
