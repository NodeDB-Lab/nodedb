use super::*;

#[test]
fn mentions_finds_a_word_in_any_case_and_nothing_else() {
    assert!(mentions("select * from d at Version 'c'", "VERSION"));
    assert!(mentions("RESTORE d", "RESTORE"));
    assert!(!mentions("SELECT id FROM turns WHERE a = 1", "VERSION"));
    assert!(!mentions("", "VERSION"));
}

#[test]
fn leading_words_ignore_case_spacing_and_comments() {
    let tokens = RouteTokens::new("  /* c */ select  topk ( 'i', 3)");
    assert!(tokens.leads_with(&["SELECT", "TOPK", "("]));
}

#[test]
fn a_keyword_inside_a_literal_never_matches() {
    let tokens = RouteTokens::new("SELECT * FROM t WHERE note = 'AT VERSION'");
    assert!(!tokens.has_word_from(0, "AT"));
    assert!(!tokens.has_word_from(0, "VERSION"));
}

#[test]
fn a_name_is_skipped_as_a_unit() {
    let tokens = RouteTokens::new("ALTER COLLECTION db.\"set\" SET PERMISSION_TREE = '{}'");
    let after = tokens.skip_name(2);
    assert_eq!(after, 5);
    assert!(tokens.phrase_at(after, &["SET", "PERMISSION_TREE"]));
}

#[test]
fn a_word_inside_parentheses_is_not_top_level() {
    let tokens = RouteTokens::new("ALTER COLLECTION c ADD CONSTRAINT k CHECK (status <> 'x')");
    assert!(tokens.has_word_from(0, "CHECK"));
    assert!(!tokens.has_word_from(0, "STATUS"));
}

#[test]
fn a_phrase_before_a_stop_word() {
    let wasm = RouteTokens::new("CREATE FUNCTION f(x INT) RETURNS INT LANGUAGE WASM AS 'AGFzbQ=='");
    assert!(wasm.has_phrase_before(&["LANGUAGE", "WASM"], "AS"));
    let sql_body =
        RouteTokens::new("CREATE FUNCTION f(x INT) RETURNS INT AS SELECT language wasm FROM t");
    assert!(!sql_body.has_phrase_before(&["LANGUAGE", "WASM"], "AS"));
}

#[test]
fn matches_audit_truncation_forms_across_comments_and_spacing() {
    for sql in [
        "TRUNCATE AUDIT",
        "TRUNCATE AUDIT LOG",
        "TRUNCATE AUDIT_LOG",
        "DELETE AUDIT",
        "DELETE AUDIT LOG",
        "CLEAR AUDIT",
        "/* nested */  truncate   audit",
        "-- line comment\n\tdelete\t  audit_log",
        "DELETE FROM _system.audit_log",
        "DELETE FROM \"_system\".\"audit_log\" WHERE seq > 0",
        "TRUNCATE TABLE _system.audit_log",
        "TRUNCATE _system.\"audit_log\"",
    ] {
        assert!(
            is_audit_log_truncation(sql),
            "expected audit truncation refusal for '{sql}'"
        );
    }
}

#[test]
fn allows_user_collection_audit_log_and_audit_reads() {
    for sql in [
        "SELECT * FROM _system.audit_log",
        "SHOW AUDIT LOG LIMIT 10",
        "DELETE FROM audit_log WHERE id = '1'",
        "INSERT INTO audit_log (id) VALUES ('1')",
        "SELECT 'TRUNCATE AUDIT'",
    ] {
        assert!(
            !is_audit_log_truncation(sql),
            "must not block non-truncation '{sql}'"
        );
    }
}
