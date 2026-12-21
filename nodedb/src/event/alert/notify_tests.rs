use super::*;

#[test]
fn canonical_alert_sql_quotes_complete_statement_and_enforces_arity() {
    let event = AlertEvent {
        alert_name: "cpu'; DROP TABLE users; --".into(),
        group_key: "group".into(),
        severity: "high".into(),
        status: "ACTIVE".into(),
        value: 1.5,
        threshold: 1.0,
        timestamp_ms: 42,
        collection: "metrics".into(),
    };
    let columns = ["a", "b", "c", "d", "e", "f", "g"]
        .map(str::to_string)
        .to_vec();
    let sql = build_alert_insert_sql("history; DROP TABLE audit", &columns, &event)
        .expect("valid alert SQL");
    assert!(sql.contains("\"history; DROP TABLE audit\""));
    assert!(sql.contains("'cpu''; DROP TABLE users; --'"));
    assert!(sql.contains("(\"a\", \"b\", \"c\", \"d\", \"e\", \"f\", \"g\")"));
    assert!(build_alert_insert_sql("history", &columns[..6], &event).is_none());
}

/// An alert webhook URL is user-supplied. One the egress policy refuses
/// is never contacted, and no retry runs.
#[tokio::test]
async fn a_webhook_the_egress_policy_refuses_is_never_contacted() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let policy = Arc::new(EgressPolicy::strict());
    let client =
        crate::control::security::egress::outbound_client(Arc::clone(&policy)).expect("client");
    let event = AlertEvent {
        alert_name: "cpu".into(),
        group_key: "group".into(),
        severity: "high".into(),
        status: "ACTIVE".into(),
        value: 1.5,
        threshold: 1.0,
        timestamp_ms: 42,
        collection: "metrics".into(),
    };
    for (url, expected) in [
        (
            format!("http://localhost:{port}/hook"),
            EgressError::NonHttps,
        ),
        (
            format!("https://127.0.0.1:{port}/hook"),
            EgressError::IpLiteral,
        ),
        (
            format!("https://localhost:{port}/hook"),
            EgressError::PrivateAddress,
        ),
    ] {
        let outcome =
            notify_webhook_with_client(&client, &policy, &url, &event, Duration::from_secs(2))
                .await;
        assert_eq!(outcome, WebhookOutcome::Refused(expected), "{url}");
    }
    let accepted = tokio::time::timeout(Duration::from_millis(200), listener.accept()).await;
    assert!(accepted.is_err(), "a refused webhook reached the listener");
}
