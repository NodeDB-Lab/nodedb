use super::*;
use crate::control::security::deny::DenyMode;

#[test]
fn an_on_deny_inside_a_comment_is_not_the_clause() {
    for sql in [
        "SELECT * FROM accounts -- on deny silent\nWHERE id = 7",
        "SELECT * FROM accounts /* on deny silent */ WHERE id = 7",
        "SELECT * FROM accounts WHERE id = 7 -- on deny error 'X' message 'm'",
    ] {
        let (clean, mode) = extract_on_deny(sql);
        assert!(std::ptr::eq(clean, sql), "{sql}");
        assert!(mode.is_none(), "{sql}");
    }
}

#[test]
fn extract_on_deny_plain_select_is_zero_copy() {
    let sql = "SELECT id, name FROM users WHERE active = true";
    let (clean, mode) = extract_on_deny(sql);
    assert!(std::ptr::eq(clean, sql));
    assert!(mode.is_none());
}

#[test]
fn extract_on_deny_silent_strips_clause_zero_copy() {
    let sql = "SELECT * FROM users ON DENY SILENT";
    let (clean, mode) = extract_on_deny(sql);
    assert_eq!(clean, "SELECT * FROM users");
    assert!(std::ptr::eq(clean.as_ptr(), sql.as_ptr()));
    assert_eq!(mode, Some(DenyMode::Silent));
}

#[test]
fn extract_on_deny_error_parses_code_and_message() {
    let sql = "  with cte as (select 1) select * from cte on deny error 'INSUFFICIENT_SCOPE' message 'denied'";
    let (clean, mode) = extract_on_deny(sql);
    assert_eq!(clean, "  with cte as (select 1) select * from cte");
    assert!(std::ptr::eq(clean.as_ptr(), sql.as_ptr()));
    match mode {
        Some(DenyMode::Error(err)) => {
            assert_eq!(err.code, "INSUFFICIENT_SCOPE");
            assert_eq!(err.message, "denied");
            assert!(err.detail.is_none());
        }
        other => panic!("expected DenyMode::Error, got {other:?}"),
    }
}

#[test]
fn extract_on_deny_skips_non_select_statements() {
    let create_policy = "CREATE RLS POLICY read_own ON users FOR READ USING (user_id = $auth.id) ON DENY ERROR 'RLS_READ_DENIED' MESSAGE 'denied'";
    let (clean_policy, mode_policy) = extract_on_deny(create_policy);
    assert!(std::ptr::eq(clean_policy, create_policy));
    assert!(mode_policy.is_none());

    let insert = "INSERT INTO logs (msg) VALUES ('ON DENY SILENT')";
    let (clean_insert, mode_insert) = extract_on_deny(insert);
    assert!(std::ptr::eq(clean_insert, insert));
    assert!(mode_insert.is_none());
}

#[test]
fn extract_on_deny_invalid_clause_falls_back_zero_copy() {
    let sql = "SELECT * FROM users ON DENY UNKNOWN_MODE";
    let (clean, mode) = extract_on_deny(sql);
    assert!(std::ptr::eq(clean, sql));
    assert!(mode.is_none());
}
