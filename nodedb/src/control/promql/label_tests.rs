use super::*;
use std::collections::BTreeMap;

fn labels(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn matcher(name: &str, op: LabelMatchOp, value: &str) -> LabelMatcher {
    LabelMatcher::new(name.into(), op, value.into()).unwrap()
}

#[test]
fn equal() {
    let m = matcher("job", LabelMatchOp::Equal, "api");
    assert!(m.matches("api"));
    assert!(!m.matches("web"));
}

#[test]
fn not_equal() {
    let m = matcher("job", LabelMatchOp::NotEqual, "api");
    assert!(!m.matches("api"));
    assert!(m.matches("web"));
}

#[test]
fn regex_match() {
    let m = matcher("job", LabelMatchOp::RegexMatch, "api.*");
    assert!(m.matches("api-server"));
    assert!(m.matches("api"));
    assert!(!m.matches("web"));
}

#[test]
fn regex_not_match() {
    let m = matcher("job", LabelMatchOp::RegexNotMatch, "api.*");
    assert!(!m.matches("api-server"));
    assert!(m.matches("web"));
}

#[test]
fn invalid_regex_is_an_error() {
    for op in [LabelMatchOp::RegexMatch, LabelMatchOp::RegexNotMatch] {
        let err = LabelMatcher::new("job".into(), op, "(".into()).unwrap_err();
        assert!(matches!(
            err,
            crate::control::promql::PromqlError::InvalidRegex { .. }
        ));
    }
}

#[test]
fn absent_label_is_empty() {
    let m = matcher("env", LabelMatchOp::Equal, "");
    let l = labels(&[("job", "api")]);
    assert!(m.matches_labels(&l)); // absent = ""
}

#[test]
fn matches_all_fn() {
    let matchers = vec![
        matcher("job", LabelMatchOp::Equal, "api"),
        matcher("env", LabelMatchOp::NotEqual, "test"),
    ];
    let l = labels(&[("job", "api"), ("env", "prod")]);
    assert!(matches_all(&matchers, &l));

    let l2 = labels(&[("job", "api"), ("env", "test")]);
    assert!(!matches_all(&matchers, &l2));
}
