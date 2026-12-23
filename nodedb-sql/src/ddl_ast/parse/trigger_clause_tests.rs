// SPDX-License-Identifier: Apache-2.0

//! The header clauses of `CREATE TRIGGER` and its execution mode.

use super::*;

/// `CREATE` with `prefix` before `TRIGGER` and `clauses` after the collection.
fn statement(prefix: &str, clauses: &str) -> String {
    format!("CREATE {prefix} TRIGGER t AFTER INSERT ON c {clauses} BEGIN RETURN; END")
}

fn parsed(sql: &str) -> AutomationStmt {
    parse_create_trigger(sql, &tokenize(sql)).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn mode_of(sql: &str) -> String {
    match parsed(sql) {
        AutomationStmt::CreateTrigger { execution_mode, .. } => execution_mode,
        other => panic!("expected CreateTrigger for {sql}, got {other:?}"),
    }
}

fn refusal(sql: &str) -> String {
    match parse_create_trigger(sql, &tokenize(sql)) {
        Err(SqlError::Parse { detail }) => detail,
        other => panic!("expected a parse error for {sql}, got {other:?}"),
    }
}

#[test]
fn the_execution_option_names_the_mode() {
    for mode in EXECUTION_MODES {
        let sql = statement("", &format!("WITH (EXECUTION = {mode})"));
        assert_eq!(mode_of(&sql), mode);
    }
    assert_eq!(mode_of(&statement("", "WITH (execution = 'sync')")), "SYNC");
    assert_eq!(mode_of(&statement("", "")), "ASYNC");
}

#[test]
fn a_prefix_and_an_option_that_agree_are_accepted() {
    for mode in ["SYNC", "DEFERRED"] {
        let sql = statement(mode, &format!("WITH (EXECUTION = {mode})"));
        assert_eq!(mode_of(&sql), mode);
    }
}

#[test]
fn a_prefix_and_an_option_that_disagree_are_refused() {
    for (prefix, option) in [
        ("SYNC", "DEFERRED"),
        ("SYNC", "ASYNC"),
        ("DEFERRED", "SYNC"),
        ("DEFERRED", "ASYNC"),
    ] {
        let detail = refusal(&statement(prefix, &format!("WITH (EXECUTION = {option})")));
        assert!(
            detail.contains(&format!("the {prefix} prefix")) && detail.contains("different modes"),
            "{detail}"
        );
    }
}

#[test]
fn an_unknown_or_repeated_option_is_refused() {
    for (clauses, expected) in [
        ("WITH (BOGUS = 1)", "unknown WITH option 'BOGUS'"),
        (
            "WITH (EXECUTION = SYNC, BOGUS = 1)",
            "unknown WITH option 'BOGUS'",
        ),
        ("WITH (EXECUTION = LATER)", "found 'LATER'"),
        ("WITH (EXECUTION = 'later')", "found 'later'"),
        ("WITH ()", "WITH must not be empty"),
        (
            "WITH (EXECUTION = SYNC, EXECUTION = SYNC)",
            "EXECUTION given twice",
        ),
        (
            "WITH (EXECUTION = SYNC) WITH (EXECUTION = SYNC)",
            "WITH given twice",
        ),
        ("WHEN (NEW.v > 0) WHEN (NEW.v > 1)", "WHEN given twice"),
        ("PRIORITY 1 PRIORITY 2", "PRIORITY given twice"),
        ("SECURITY DEFINER SECURITY DEFINER", "SECURITY given twice"),
    ] {
        let detail = refusal(&statement("", clauses));
        assert!(detail.contains(expected), "{clauses}: {detail}");
    }
}

#[test]
fn header_clauses_read_in_any_order() {
    let sql = statement(
        "",
        "WITH (EXECUTION = DEFERRED) SECURITY DEFINER PRIORITY 7 WHEN (NEW.v > 0)",
    );
    let AutomationStmt::CreateTrigger {
        execution_mode,
        priority,
        security,
        when_condition,
        ..
    } = parsed(&sql)
    else {
        panic!("expected CreateTrigger");
    };
    assert_eq!(execution_mode, "DEFERRED");
    assert_eq!(priority, 7);
    assert_eq!(security.as_deref(), Some("DEFINER"));
    assert_eq!(when_condition.as_deref(), Some("NEW.v > 0"));
}

#[test]
fn security_without_a_mode_leaves_the_next_clause() {
    let sql = statement("", "SECURITY WITH (EXECUTION = SYNC)");
    let AutomationStmt::CreateTrigger {
        execution_mode,
        security,
        ..
    } = parsed(&sql)
    else {
        panic!("expected CreateTrigger");
    };
    assert_eq!(security.as_deref(), Some(""));
    assert_eq!(execution_mode, "SYNC");
}
