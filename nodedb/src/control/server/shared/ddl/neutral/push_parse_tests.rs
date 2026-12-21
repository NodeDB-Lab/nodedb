use super::*;

#[test]
fn parse_create_push_provider_handles_multiline_and_escaped_quotes() {
    let sql = "CREATE OR REPLACE PUSH PROVIDER fcm WITH (service_account_json = '{\"note\":\"it''s ok\",\"private_key\":\"line1\nline2\"}');";
    let cmd = parse_create_push_provider(sql).expect("valid");
    assert_eq!(cmd.provider, "fcm");
    assert_eq!(
        cmd.service_account_json,
        "{\"note\":\"it's ok\",\"private_key\":\"line1\nline2\"}"
    );
}

#[test]
fn parses_push_ddl_with_leading_and_inline_comments() {
    let create = "/* c1 /* nested */ */ CREATE /* c2 */ OR\nREPLACE PUSH PROVIDER fcm WITH (service_account_json = '{}');";
    assert_eq!(
        parse_create_push_provider(create).expect("create").provider,
        "fcm"
    );
    let drop_sql = "-- leading comment\nDROP\tPUSH  PROVIDER fcm;";
    assert_eq!(parse_drop_push_provider(drop_sql).expect("drop"), "fcm");
    let test_sql = "-- note\nTEST  PUSH\tTO  TOKEN 'tok' TITLE 'hi' BODY 'yo'";
    assert_eq!(
        parse_test_push(test_sql).expect("test").target,
        TestPushTargetCmd::Token("tok".to_string())
    );
}

#[test]
fn parse_create_push_provider_rejects_bad_option() {
    let err = parse_create_push_provider("CREATE PUSH PROVIDER fcm WITH (foo = 'bar')")
        .expect_err("bad option");
    assert_eq!(err.sqlstate, "42601");
}

#[test]
fn parse_drop_push_provider_valid() {
    assert_eq!(
        parse_drop_push_provider("DROP PUSH PROVIDER FCM;").expect("valid"),
        "fcm"
    );
}

#[test]
fn parse_show_devices_and_deliveries() {
    let d = parse_show_push_devices("SHOW PUSH DEVICES WHERE user_id = 'alice' LIMIT 25")
        .expect("valid");
    assert_eq!(d.user_id.as_deref(), Some("alice"));
    assert_eq!(d.limit, 25);

    let dl = parse_show_push_deliveries("SHOW PUSH DELIVERIES WHERE status = 'sent' LIMIT 5000")
        .expect("valid");
    assert_eq!(dl.status.as_deref(), Some("sent"));
    assert_eq!(dl.limit, MAX_PUSH_LIST_LIMIT);
}

#[test]
fn parse_test_push_user_and_token() {
    let u =
        parse_test_push("TEST PUSH TO USER 'u1' TITLE 'Hello' BODY 'World' DATA '{\"k\":\"v\"}'")
            .expect("valid");
    assert_eq!(u.target, TestPushTargetCmd::User("u1".into()));
    assert_eq!(u.title, "Hello");
    assert_eq!(u.body, "World");
    assert_eq!(u.data_json.as_deref(), Some("{\"k\":\"v\"}"));

    let t = parse_test_push("TEST PUSH TO TOKEN 'tok-123' TITLE 'Hi' BODY 'There'").expect("valid");
    assert_eq!(t.target, TestPushTargetCmd::Token("tok-123".into()));
    assert_eq!(t.data_json, None);
}

#[test]
fn parse_requeue_dlq_default_and_limit() {
    assert_eq!(
        parse_requeue_push_dlq("REQUEUE PUSH DLQ").expect("valid"),
        DEFAULT_PUSH_LIST_LIMIT
    );
    assert_eq!(
        parse_requeue_push_dlq("REQUEUE PUSH DLQ LIMIT 42").expect("valid"),
        42
    );
}
