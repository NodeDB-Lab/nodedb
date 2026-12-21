use super::*;

fn matcher(match_type: i32, value: &str) -> remote_proto::LabelMatcher {
    remote_proto::LabelMatcher {
        match_type,
        name: "job".into(),
        value: value.into(),
    }
}

#[test]
fn unknown_match_type_is_an_error() {
    let err = convert_matchers(&[matcher(9, "api")]).unwrap_err();
    assert!(matches!(
        err,
        PromqlError::UnknownMatchType { match_type: 9 }
    ));
}

#[test]
fn invalid_regex_is_an_error() {
    assert!(convert_matchers(&[matcher(MatchType::Re as i32, "(")]).is_err());
}

#[test]
fn known_match_types_convert() {
    let m = convert_matchers(&[
        matcher(MatchType::Eq as i32, "a"),
        matcher(MatchType::Neq as i32, "a"),
        matcher(MatchType::Re as i32, "a.*"),
        matcher(MatchType::Nre as i32, "a.*"),
    ])
    .unwrap();
    assert_eq!(m.len(), 4);
}
