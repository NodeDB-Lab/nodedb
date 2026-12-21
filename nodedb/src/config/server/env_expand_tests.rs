use super::*;
use crate::config::server::test_support::with_var;
use std::path::PathBuf;

fn p() -> PathBuf {
    PathBuf::from("/etc/nodedb/config.toml")
}

#[test]
fn plain_var_expands_to_value() {
    with_var("ENV_EXPAND_TEST_PLAIN", "hello", || {
        let out = expand_env(&p(), "x = \"${ENV_EXPAND_TEST_PLAIN}\"").unwrap();
        assert_eq!(out, "x = \"hello\"");
    });
}

#[test]
fn unset_var_is_a_violation() {
    unsafe { std::env::remove_var("ENV_EXPAND_TEST_UNSET") };
    let err = expand_env(&p(), "x = ${ENV_EXPAND_TEST_UNSET}").unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("ENV_EXPAND_TEST_UNSET"), "{msg}");
    assert!(msg.contains("/etc/nodedb/config.toml"), "{msg}");
}

#[test]
fn malformed_name_is_a_violation() {
    for raw in ["x = ${1BAD}", "x = ${}", "x = ${FOO-BAR}"] {
        let err = expand_env(&p(), raw).unwrap_err();
        assert!(err.to_string().contains("invalid"), "{raw}: {err}");
    }
}

#[test]
fn unterminated_placeholder_is_a_violation() {
    let err = expand_env(&p(), "x = ${FOO").unwrap_err();
    assert!(err.to_string().contains("unterminated"), "{err}");
}

#[test]
fn escaped_dollar_yields_literal() {
    unsafe { std::env::remove_var("FOO") };
    let out = expand_env(&p(), "x = \"$${FOO}\"").unwrap();
    assert_eq!(out, "x = \"${FOO}\"");
}

#[test]
fn multiple_violations_collected_together() {
    let err = expand_env(&p(), "a = ${1BAD}\nb = ${2BAD}").unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("1BAD"), "{msg}");
    assert!(msg.contains("2BAD"), "{msg}");
}

#[test]
fn placeholder_in_a_comment_is_left_alone() {
    unsafe { std::env::remove_var("ENV_EXPAND_TEST_COMMENT_VAR") };
    let raw = "# data_dir = \"${ENV_EXPAND_TEST_COMMENT_VAR}\"\n";
    let out = expand_env(&p(), raw).unwrap();
    assert_eq!(out, raw);
}

#[test]
fn unset_placeholder_in_a_comment_does_not_fail() {
    unsafe { std::env::remove_var("ENV_EXPAND_TEST_COMMENT_UNSET") };
    let raw = "# example: ${ENV_EXPAND_TEST_COMMENT_UNSET}\nreal = 1\n";
    assert!(expand_env(&p(), raw).is_ok());
}

#[test]
fn hash_inside_a_string_is_not_a_comment() {
    with_var("ENV_EXPAND_TEST_HASH", "value", || {
        let raw = "x = \"#${ENV_EXPAND_TEST_HASH}\"";
        let out = expand_env(&p(), raw).unwrap();
        assert_eq!(out, "x = \"#value\"");
    });
}

#[test]
fn placeholder_in_a_multiline_string_expands() {
    with_var("ENV_EXPAND_TEST_MULTILINE", "mval", || {
        let raw = "x = \"\"\"line ${ENV_EXPAND_TEST_MULTILINE} end\"\"\"";
        let out = expand_env(&p(), raw).unwrap();
        assert_eq!(out, "x = \"\"\"line mval end\"\"\"");
    });
}

#[test]
fn substituted_value_containing_a_placeholder_is_not_re_expanded() {
    with_var("ENV_EXPAND_TEST_OUTER", "${ENV_EXPAND_TEST_INNER}", || {
        unsafe { std::env::remove_var("ENV_EXPAND_TEST_INNER") };
        let out = expand_env(&p(), "x = \"${ENV_EXPAND_TEST_OUTER}\"").unwrap();
        assert_eq!(out, "x = \"${ENV_EXPAND_TEST_INNER}\"");
    });
}

#[test]
fn unicode_text_around_a_placeholder_is_preserved() {
    with_var("ENV_EXPAND_TEST_UNICODE", "val", || {
        let raw = "name = \"caf\u{e9} \u{1f600} ${ENV_EXPAND_TEST_UNICODE} \u{4e2d}\u{6587}\"";
        let out = expand_env(&p(), raw).unwrap();
        assert_eq!(out, "name = \"caf\u{e9} \u{1f600} val \u{4e2d}\u{6587}\"");
    });
}

#[test]
fn text_without_placeholders_is_unchanged() {
    let raw = "[server]\nhost = \"0.0.0.0\"\nport = 6432\n";
    let out = expand_env(&p(), raw).unwrap();
    assert_eq!(out, raw);
}
