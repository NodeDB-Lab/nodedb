use super::super::parse::parse_query;
use super::*;

fn session(id: &str, uid: u64, user: &str, db: u64, tenant: u64) -> SessionInfo {
    SessionInfo {
        session_id: id.to_string(),
        user_id: uid,
        db_user: user.to_string(),
        auth_method: "password".to_string(),
        connected_at: 100 + uid,
        last_active: 200,
        client_ip: "127.0.0.1:5000".to_string(),
        protocol: "pgwire".to_string(),
        tenant_id: tenant,
        credential_version: 1,
        current_database: DatabaseId::new(db),
        idle_seconds: 5,
        bytes_in: 120,
        bytes_out: 240,
        current_statement_digest: None,
        token_expires_in_seconds: None,
    }
}

#[test]
fn evaluates_boolean_precedence_aliases_nulls_and_like() {
    let mut s1 = session("s1", 1, "alice", 1, 10);
    s1.current_statement_digest = Some("SELECT 1".into());
    let mut s2 = session("s2", 2, "bob", 2, 20);
    s2.protocol = "native".into();
    let s3 = session("s3", 3, "alice", 2, 20);

    let mut lookup = EvalLookup {
        db_names: HashMap::new(),
        tenant_names: HashMap::new(),
    };
    lookup.db_names.insert(1, "default".into());
    lookup.db_names.insert(2, "analytics".into());
    lookup.tenant_names.insert(10, "acme".into());
    lookup.tenant_names.insert(20, "beta".into());

    let spec = parse_query(
        "SHOW SESSIONS WHERE (user = 'alice' AND database = 'analytics') OR (protocol = 'native' AND current_statement IS NULL)",
    )
    .expect("where");
    let expr = spec.predicate.as_ref().expect("pred");
    assert!(!eval_expr(expr, &s1, &lookup));
    assert!(eval_expr(expr, &s2, &lookup));
    assert!(eval_expr(expr, &s3, &lookup));

    let like_spec =
        parse_query("SHOW SESSIONS WHERE db_user LIKE 'al%e' AND tenant = 'acme'").expect("like");
    let like_expr = like_spec.predicate.as_ref().expect("like pred");
    assert!(eval_expr(like_expr, &s1, &lookup));
    assert!(!eval_expr(like_expr, &s3, &lookup));
}
