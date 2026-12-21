use super::*;

#[test]
fn temporal_renders_its_day_selector() {
    let cond = GrantCondition::Temporal {
        start_hour: 9,
        end_hour: 17,
        days: WEEKDAYS.to_vec(),
    };
    assert_eq!(
        cond.to_string(),
        "WHEN BETWEEN '09:00' AND '17:00' ON WEEKDAYS"
    );
}

#[test]
fn unconditional_grant_renders_as_dash() {
    assert_eq!(render_conditions(&[]), "-");
}

#[test]
fn multiple_conditions_are_joined() {
    let rendered = render_conditions(&[
        GrantCondition::RequireMfa,
        GrantCondition::RequireIp {
            allowed_cidrs: vec!["10.0.0.0/8".into()],
        },
    ]);
    assert_eq!(rendered, "REQUIRE MFA; REQUIRE IP IN ('10.0.0.0/8')");
}
