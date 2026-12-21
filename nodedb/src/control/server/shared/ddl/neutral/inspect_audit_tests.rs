use super::*;
use crate::control::security::audit::AuditEvent;

fn clauses(sql_tail: &str) -> Result<AuditClauses, DdlError> {
    let tail: Vec<&str> = sql_tail.split_whitespace().collect();
    parse_audit_clauses(&tail, WHERE_SYNTAX)
}

#[test]
fn empty_tail_uses_default_limit() {
    assert_eq!(
        clauses("").expect("empty tail"),
        AuditClauses {
            event_type: None,
            limit: DEFAULT_LIMIT
        }
    );
}

#[test]
fn event_type_filter_and_limit_parse() {
    assert_eq!(
        clauses("WHERE event_type = 'Permission_Denied' LIMIT 7").expect("filter"),
        AuditClauses {
            event_type: Some("permission_denied".to_string()),
            limit: 7
        }
    );
    assert_eq!(
        clauses("where EVENT_TYPE='auth_success';").expect("compact filter"),
        AuditClauses {
            event_type: Some("auth_success".to_string()),
            limit: DEFAULT_LIMIT
        }
    );
}

#[test]
fn unsupported_where_is_refused_with_clause_named() {
    for tail in [
        "WHERE detail = 'x'",
        "WHERE seq > 5",
        "WHERE event_type = 'a' AND seq > 5",
        "WHERE event_type = 'a' OR event_type = 'b'",
        "WHERE event_type <> 'a'",
        "WHERE event_type = ''",
        "WHERE",
    ] {
        let err = clauses(tail).expect_err(tail);
        assert_eq!(err.sqlstate, "42601", "{tail}");
        assert!(
            err.message.contains("unsupported SHOW AUDIT WHERE clause"),
            "{tail}: {}",
            err.message
        );
        let clause = tail.trim_start_matches("WHERE").trim();
        assert!(
            err.message.contains(&format!("`{clause}`")),
            "{tail}: {}",
            err.message
        );
    }
}

#[test]
fn stray_tokens_and_bad_limit_are_refused() {
    for tail in ["ORDER BY seq", "LIMIT", "LIMIT -1", "LIMIT 5 OFFSET 2"] {
        let err = clauses(tail).expect_err(tail);
        assert_eq!(err.sqlstate, "42601", "{tail}");
    }
}

#[test]
fn filter_matches_snake_name_only() {
    let parsed = clauses("WHERE event_type = 'privilege_change'").expect("filter");
    let entry = |event| AuditEntry {
        seq: 1,
        timestamp_us: 1,
        event,
        tenant_id: None,
        database_id: None,
        auth_user_id: String::new(),
        auth_user_name: String::new(),
        session_id: String::new(),
        source: String::new(),
        detail: String::new(),
        prev_hash: String::new(),
    };
    assert!(parsed.matches(&entry(AuditEvent::PrivilegeChange)));
    assert!(!parsed.matches(&entry(AuditEvent::AuthSuccess)));
    let unfiltered = clauses("").expect("empty tail");
    assert!(unfiltered.matches(&entry(AuditEvent::AuthSuccess)));
}
