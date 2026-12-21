use super::*;

#[test]
fn parses_single_arg_form() {
    assert_eq!(
        parse_current_setting("SELECT current_setting('server_version_num')"),
        Some(("server_version_num".to_string(), false))
    );
}

#[test]
fn parses_missing_ok_true() {
    assert_eq!(
        parse_current_setting("SELECT current_setting('nodedb.foo', true)"),
        Some(("nodedb.foo".to_string(), true))
    );
}

#[test]
fn parses_missing_ok_false() {
    assert_eq!(
        parse_current_setting("SELECT current_setting('nodedb.foo', false)"),
        Some(("nodedb.foo".to_string(), false))
    );
}

#[test]
fn lowercases_setting_name() {
    assert_eq!(
        parse_current_setting("SELECT current_setting('SERVER_VERSION')"),
        Some(("server_version".to_string(), false))
    );
}

#[test]
fn is_case_insensitive_on_keyword() {
    assert_eq!(
        parse_current_setting("select CURRENT_SETTING('server_version')"),
        Some(("server_version".to_string(), false))
    );
}

#[test]
fn accepts_trailing_semicolon() {
    assert_eq!(
        parse_current_setting("SELECT current_setting('server_version');"),
        Some(("server_version".to_string(), false))
    );
}

#[test]
fn unclear_second_arg_defaults_to_false() {
    assert_eq!(
        parse_current_setting("SELECT current_setting('server_version', maybe)"),
        Some(("server_version".to_string(), false))
    );
}

#[test]
fn rejects_unrelated_select() {
    assert_eq!(parse_current_setting("SELECT 1"), None);
    assert_eq!(parse_current_setting("SELECT version()"), None);
}

#[test]
fn unicode_setting_name_preserves_original_argument_boundaries() {
    assert_eq!(
        parse_current_setting("SeLeCt current_setting('Straße.setting', TRUE)"),
        Some(("straße.setting".to_string(), true))
    );
}

#[test]
fn rejects_empty_arg() {
    assert_eq!(parse_current_setting("SELECT current_setting()"), None);
    assert_eq!(parse_current_setting("SELECT current_setting('')"), None);
}
