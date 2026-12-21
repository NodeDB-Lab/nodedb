use super::*;

#[test]
fn silent_takes_no_further_text() {
    assert!(parse_on_deny(&["SILENT", "WHERE", "id", "=", "7"]).is_err());
    assert_eq!(parse_on_deny(&["silent"]).unwrap(), DenyMode::Silent);
}

#[test]
fn parse_silent() {
    let mode = parse_on_deny(&["SILENT"]).unwrap();
    assert_eq!(mode, DenyMode::Silent);
}

#[test]
fn parse_error_with_code_and_message() {
    let parts = vec![
        "ERROR",
        "'INSUFFICIENT_SCOPE'",
        "MESSAGE",
        "'You cannot access this'",
    ];
    let mode = parse_on_deny(&parts).unwrap();
    match mode {
        DenyMode::Error(err) => {
            assert_eq!(err.code, "INSUFFICIENT_SCOPE");
            assert_eq!(err.message, "You cannot access this");
            assert!(err.detail.is_none());
        }
        _ => panic!("expected Error mode"),
    }
}

#[test]
fn parse_error_with_detail() {
    let parts = vec![
        "ERROR",
        "'RLS_READ_DENIED'",
        "MESSAGE",
        "'denied'",
        "DETAIL",
        "'policy: read_own'",
    ];
    let mode = parse_on_deny(&parts).unwrap();
    match mode {
        DenyMode::Error(err) => {
            assert_eq!(err.code, "RLS_READ_DENIED");
            assert_eq!(err.detail, Some("policy: read_own".into()));
        }
        _ => panic!("expected Error mode"),
    }
}

#[test]
fn default_is_silent() {
    assert_eq!(DenyMode::default(), DenyMode::Silent);
}

#[test]
fn http_status_mapping() {
    assert_eq!(deny_to_http_status(DenyCodes::UNAUTHORIZED), 401);
    assert_eq!(deny_to_http_status(DenyCodes::INSUFFICIENT_SCOPE), 403);
    assert_eq!(deny_to_http_status(DenyCodes::RATE_LIMITED), 429);
}

#[test]
fn sqlstate_mapping() {
    assert_eq!(
        deny_to_sqlstate(DenyCodes::UNAUTHORIZED),
        sqlstate::INVALID_AUTHORIZATION
    );
    assert_eq!(
        deny_to_sqlstate(DenyCodes::INSUFFICIENT_SCOPE),
        sqlstate::INSUFFICIENT_PRIVILEGE
    );
    assert_eq!(
        deny_to_sqlstate(DenyCodes::RATE_LIMITED),
        sqlstate::TOO_MANY_CONNECTIONS
    );
}

#[test]
fn json_response_structure() {
    let err = DenyError {
        code: "INSUFFICIENT_SCOPE".into(),
        message: "Access denied".into(),
        detail: Some("Requires admin role".into()),
    };
    let json = deny_to_json(&err, "admin_only", "config");
    assert_eq!(json["error"]["code"], "INSUFFICIENT_SCOPE");
    assert_eq!(json["error"]["policy"], "admin_only");
    assert_eq!(json["error"]["collection"], "config");
    assert_eq!(json["error"]["detail"], "Requires admin role");
}
