use super::*;

fn lowered(check_sql: &str) -> CheckSubquery {
    lower_subquery_check(check_sql)
        .expect("supported")
        .expect("holds a subquery")
}

fn refusal(check_sql: &str) -> String {
    match lower_subquery_check(check_sql) {
        Err(detail) => detail,
        Ok(found) => panic!("accepted {check_sql}: {found:?}"),
    }
}

#[test]
fn a_membership_check_splits_into_operand_and_query() {
    let check = lowered("NEW.Code IN (SELECT code FROM refs WHERE live = true)");
    assert_eq!(check.membership.operand_sql, "code");
    assert!(!check.membership.negated);
    assert_eq!(check.values_sql, "SELECT code FROM refs WHERE live = true");
    assert_eq!(check.value_columns, vec!["code".to_string()]);
}

#[test]
fn not_in_parentheses_and_a_literal_operand_are_supported() {
    assert!(
        lowered("(NEW.code NOT IN (SELECT r.code FROM refs r))")
            .membership
            .negated
    );
    let literal = lowered("'on' IN (SELECT state FROM switches)");
    assert_eq!(literal.membership.operand_sql, "'on'");
}

#[test]
fn an_expression_the_subquery_selects_names_every_column_it_reads() {
    let check = lowered("NEW.code IN (SELECT upper(\"Name\") || r.suffix FROM refs AS r)");
    assert_eq!(
        check.value_columns,
        vec!["Name".to_string(), "suffix".to_string()]
    );
}

#[test]
fn a_check_without_a_subquery_is_none() {
    for check_sql in [
        "qty > 0",
        "NEW.note <> 'IN (SELECT 1 FROM t)'",
        "code IN ('a', 'b')",
    ] {
        assert_eq!(lower_subquery_check(check_sql), Ok(None), "{check_sql}");
    }
}

/// Each form needs a second evaluator, or a run per row, so DDL refuses it.
#[test]
fn a_form_no_write_can_judge_is_refused_with_its_reason() {
    for (check_sql, reason) in [
        ("EXISTS (SELECT 1 FROM refs)", "EXISTS"),
        ("NEW.qty < (SELECT cap FROM caps)", "top-level IN"),
        (
            "NEW.code IN (SELECT code FROM refs) OR NEW.qty = 0",
            "AND or OR",
        ),
        (
            "NEW.a IN (SELECT a FROM r) AND NEW.b IN (SELECT b FROM r)",
            "at most one subquery",
        ),
        (
            "NEW.code IN (SELECT code FROM refs WHERE kind = NEW.kind)",
            "reads the new row",
        ),
        (
            "NEW.code IN (SELECT code FROM refs WHERE kind = other.kind)",
            "not a column of the relation",
        ),
        ("upper(NEW.code) IN (SELECT code FROM refs)", "operand"),
        ("NEW.\"Code\" IN (SELECT code FROM refs)", "operand"),
        ("code IN (SELECT code FROM refs)", "NEW.field"),
        ("NEW.n IN (SELECT max(n) FROM refs)", "folds its rows"),
        ("NEW.n IN (SELECT a, b FROM refs)", "exactly one expression"),
        ("NEW.n IN (SELECT * FROM refs)", "exactly one expression"),
        ("NEW.n IN (SELECT n FROM refs GROUP BY n)", "GROUP BY"),
        ("NEW.n IN (SELECT DISTINCT n FROM refs)", "DISTINCT"),
        ("NEW.n IN (SELECT n FROM refs LIMIT 1)", "clause other than"),
        (
            "NEW.n IN (SELECT n FROM refs ORDER BY n)",
            "clause other than",
        ),
        (
            "NEW.n IN (SELECT a.n FROM a JOIN b ON a.id = b.id)",
            "must not join",
        ),
        ("NEW.n IN (SELECT n FROM a, b)", "exactly one relation"),
        (
            "NEW.n IN (SELECT n FROM a UNION SELECT n FROM b)",
            "one SELECT",
        ),
    ] {
        let detail = refusal(check_sql);
        assert!(detail.contains(reason), "{check_sql}: {detail}");
    }
}
