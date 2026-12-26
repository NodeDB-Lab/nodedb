use super::*;

fn parse(sql: &str) -> crate::Result<Vec<GrantCondition>> {
    let tokens: Vec<&str> = sql.split_whitespace().collect();
    parse_conditions(&tokens)
}

#[test]
fn temporal_window_with_weekdays() {
    let conditions = parse("WHEN BETWEEN '09:00' AND '17:00' ON WEEKDAYS").expect("parses");
    assert_eq!(
        conditions,
        vec![GrantCondition::Temporal {
            start_hour: 9,
            end_hour: 17,
            days: WEEKDAYS.to_vec(),
        }]
    );
}

#[test]
fn temporal_window_without_day_selector_covers_every_day() {
    let conditions = parse("WHEN BETWEEN '09:00' AND '17:00'").expect("parses");
    assert_eq!(
        conditions,
        vec![GrantCondition::Temporal {
            start_hour: 9,
            end_hour: 17,
            days: Vec::new(),
        }]
    );
}

#[test]
fn temporal_on_expire_is_not_mistaken_for_a_day_selector() {
    let conditions =
        parse("WHEN BETWEEN '09:00' AND '17:00' ON EXPIRE REVOKE ALL").expect("parses");
    assert_eq!(conditions.len(), 1);
    assert!(matches!(
        conditions[0],
        GrantCondition::Temporal { days: ref d, .. } if d.is_empty()
    ));
}

#[test]
fn equal_start_and_end_hours_are_rejected() {
    assert!(parse("WHEN BETWEEN '09:00' AND '09:00'").is_err());
}

#[test]
fn out_of_range_hours_are_rejected() {
    assert!(parse("WHEN BETWEEN '09:00' AND '25:00'").is_err());
    assert!(parse("WHEN BETWEEN '24:00' AND '17:00'").is_err());
    assert!(parse("WHEN BETWEEN '09:70' AND '17:00'").is_err());
}

#[test]
fn malformed_temporal_clause_is_an_error_not_a_silent_skip() {
    assert!(parse("WHEN BETWEEN '09:00' TO '17:00'").is_err());
    assert!(parse("WHEN AT '09:00'").is_err());
    assert!(parse("WHEN BETWEEN '09:00' AND '17:00' ON MONDAYS").is_err());
}

#[test]
fn require_mfa_and_device_trust() {
    assert_eq!(
        parse("REQUIRE MFA REQUIRE DEVICE_TRUST").expect("parses"),
        vec![
            GrantCondition::RequireMfa,
            GrantCondition::RequireDeviceTrust
        ]
    );
}

#[test]
fn require_ip_accepts_a_cidr_list() {
    let conditions = parse("REQUIRE IP IN ('10.0.0.0/8', '192.168.0.0/16')").expect("parses");
    assert_eq!(
        conditions,
        vec![GrantCondition::RequireIp {
            allowed_cidrs: vec!["10.0.0.0/8".into(), "192.168.0.0/16".into()],
        }]
    );
}

#[test]
fn require_ip_rejects_an_invalid_cidr() {
    assert!(parse("REQUIRE IP IN ('10.0.0.0/64')").is_err());
    assert!(parse("REQUIRE IP IN ('not-an-address')").is_err());
    assert!(parse("REQUIRE IP IN ()").is_err());
    assert!(parse("REQUIRE IP IN ('10.0.0.0/8'").is_err());
}

#[test]
fn step_up_takes_an_optional_interval() {
    assert_eq!(
        parse("REQUIRE STEP_UP 300").expect("parses"),
        vec![GrantCondition::StepUpAuth { max_age_secs: 300 }]
    );
    assert_eq!(
        parse("REQUIRE STEP_UP EXPIRES 99").expect("parses"),
        vec![GrantCondition::StepUpAuth {
            max_age_secs: DEFAULT_STEP_UP_SECS
        }]
    );
    assert_eq!(
        parse("REQUIRE STEP_UP").expect("parses"),
        vec![GrantCondition::StepUpAuth {
            max_age_secs: DEFAULT_STEP_UP_SECS
        }]
    );
}

#[test]
fn unknown_requirement_is_rejected() {
    assert!(parse("REQUIRE TELEPATHY").is_err());
    assert!(parse("REQUIRE").is_err());
}

#[test]
fn expiry_clauses_are_skipped_without_producing_conditions() {
    let conditions =
        parse("EXPIRES 1900000000 GRACE PERIOD 7d ON EXPIRE REVOKE ALL").expect("parses");
    assert!(conditions.is_empty());
}

#[test]
fn conditions_and_expiry_clauses_interleave() {
    let conditions = parse(
        "EXPIRES 1900000000 REQUIRE MFA GRACE PERIOD 7d \
         WHEN BETWEEN '09:00' AND '17:00' ON WEEKDAYS",
    )
    .expect("parses");
    assert_eq!(conditions.len(), 2);
    assert_eq!(conditions[0], GrantCondition::RequireMfa);
}

#[test]
fn a_misspelled_clause_is_refused() {
    for sql in [
        "WHN BETWEEN '09:00' AND '17:00'",
        "REQUIER MFA",
        "REQUIRE MFA TYPO",
        "EXPIRES tomorrow",
        "GRACE 7d",
        "ON EXPIRE NOTHING",
    ] {
        assert!(parse(sql).is_err(), "{sql}");
    }
}

#[test]
fn a_closing_semicolon_ends_every_clause() {
    let step_up = |max_age_secs| vec![GrantCondition::StepUpAuth { max_age_secs }];
    for (sql, expected) in [
        ("REQUIRE STEP_UP ;", step_up(DEFAULT_STEP_UP_SECS)),
        ("REQUIRE STEP_UP;", step_up(DEFAULT_STEP_UP_SECS)),
        ("REQUIRE STEP_UP 300;", step_up(300)),
        ("REQUIRE MFA;", vec![GrantCondition::RequireMfa]),
        (
            "REQUIRE IP IN ('10.0.0.0/8');",
            vec![GrantCondition::RequireIp {
                allowed_cidrs: vec!["10.0.0.0/8".to_string()],
            }],
        ),
        ("EXPIRES 99;", Vec::new()),
        ("GRACE PERIOD 7d ;", Vec::new()),
        (";", Vec::new()),
    ] {
        assert_eq!(parse(sql).expect(sql), expected, "{sql}");
    }
    assert!(parse("REQUIRE STEP_UP soon").is_err());
    assert!(parse("REQUIRE MFA ; EXPIRES 99").is_err());
}
