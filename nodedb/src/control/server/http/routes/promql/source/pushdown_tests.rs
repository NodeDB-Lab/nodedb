use super::*;

fn m(name: &str, op: LabelMatchOp, value: &str) -> LabelMatcher {
    LabelMatcher::new(name.into(), op, value.into()).unwrap()
}

#[test]
fn non_empty_equality_pushes_down() {
    let f = pushdown_filters(&[m("job", LabelMatchOp::Equal, "api")]);
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].field, "job");
    assert_eq!(f[0].op, FilterOp::Eq);
}

#[test]
fn empty_equality_stays_on_the_control_plane() {
    assert!(pushdown_filters(&[m("env", LabelMatchOp::Equal, "")]).is_empty());
}

#[test]
fn literal_alternation_pushes_down_as_in() {
    let f = pushdown_filters(&[m("job", LabelMatchOp::RegexMatch, "api|web")]);
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].op, FilterOp::In);
    assert_eq!(
        f[0].value,
        nodedb_types::Value::Array(vec![
            nodedb_types::Value::String("api".into()),
            nodedb_types::Value::String("web".into()),
        ])
    );
}

#[test]
fn real_regex_and_negations_stay_on_the_control_plane() {
    let f = pushdown_filters(&[
        m("job", LabelMatchOp::RegexMatch, "a.*"),
        m("job", LabelMatchOp::RegexMatch, "api|"),
        m("job", LabelMatchOp::NotEqual, "api"),
        m("job", LabelMatchOp::RegexNotMatch, "api"),
    ]);
    assert!(f.is_empty());
}

#[test]
fn name_matchers_never_push_down() {
    assert!(pushdown_filters(&[m("__name__", LabelMatchOp::Equal, "up")]).is_empty());
}
