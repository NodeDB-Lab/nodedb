// SPDX-License-Identifier: Apache-2.0

use super::super::try_parse;

fn refused(sql: &str) -> String {
    try_parse(sql)
        .expect("input is graph DSL")
        .expect_err("statement must be refused")
        .to_string()
}

/// Two labels with no comma between them are refused on every statement
/// that takes a label list. The error names the input and the fix.
#[test]
fn label_list_without_a_comma_is_refused() {
    for (sql, statement, clause) in [
        (
            "GRAPH TRAVERSE IN 'c' FROM 'x' DEPTH 2 LABEL 'a' 'b'",
            "GRAPH TRAVERSE",
            "LABEL",
        ),
        (
            "GRAPH NEIGHBORS IN 'c' OF 'x' LABEL 'a' 'b' DIRECTION out",
            "GRAPH NEIGHBORS",
            "LABEL",
        ),
        (
            "GRAPH PATH IN 'c' FROM 'x' TO 'y' MAX_DEPTH 3 LABEL 'a' 'b'",
            "GRAPH PATH",
            "LABEL",
        ),
        (
            "GRAPH NEIGHBORS IN 'c' OF 'x' LABEL ('a' 'b')",
            "GRAPH NEIGHBORS",
            "LABEL",
        ),
        ("GRAPH LABEL 'alice' AS 'a' 'b'", "GRAPH LABEL", "AS"),
        ("GRAPH UNLABEL 'alice' AS 'a' 'b'", "GRAPH UNLABEL", "AS"),
    ] {
        let error = refused(sql);
        assert!(
            error.contains(&format!(
                "{statement} {clause} list items must be separated by commas: 'a' 'b'"
            )),
            "{sql}: {error}"
        );
        assert!(error.contains("write 'a', 'b'"), "{sql}: {error}");
    }
}

/// A missing comma later in the list is refused too, and names the pair.
#[test]
fn a_missing_comma_after_the_first_item_is_refused() {
    let error = refused("GRAPH NEIGHBORS IN 'c' OF 'x' LABEL 'a', 'b' 'c'");
    assert!(
        error.contains("LABEL list items must be separated by commas: 'b' 'c'"),
        "{error}"
    );
}

/// A comma with no label after it is refused.
#[test]
fn label_list_ending_with_a_comma_is_refused() {
    for sql in [
        "GRAPH NEIGHBORS IN 'c' OF 'x' LABEL 'a', DIRECTION out",
        "GRAPH TRAVERSE IN 'c' FROM 'x' LABEL 'a',",
        "GRAPH LABEL 'alice' AS 'a', , 'b'",
    ] {
        let error = refused(sql);
        assert!(error.contains("list ends with a comma"), "{sql}: {error}");
    }
}

/// A comma outside a list carries no meaning, as before.
#[test]
fn a_comma_between_clauses_is_skipped() {
    for sql in [
        "GRAPH NEIGHBORS IN 'c', OF 'x', LABEL 'a', 'b' DIRECTION out",
        "GRAPH TRAVERSE IN 'c' FROM 'x', DEPTH 2, LABEL ('a', 'b')",
    ] {
        assert!(
            try_parse(sql).expect("graph DSL").is_ok(),
            "{sql} must parse"
        );
    }
}

#[test]
fn bare_null_is_refused_while_quoted_null_is_allowed() {
    for sql in [
        "GRAPH INSERT EDGE IN 'g' FROM NULL TO 'b' TYPE 'knows'",
        "GRAPH INSERT EDGE IN 'g' FROM 'a' TO NULL TYPE 'knows'",
        "GRAPH INSERT EDGE IN 'g' FROM 'a' TO 'b' TYPE NULL",
        "GRAPH INSERT EDGE IN NULL FROM 'a' TO 'b' TYPE 'knows'",
        "GRAPH INSERT EDGE IN 'g' FROM 'a' TO 'b' TYPE 'knows' ID null",
        "GRAPH DELETE EDGE IN 'g' FROM NULL TO 'b' TYPE 'knows'",
    ] {
        let error = refused(sql);
        assert!(error.contains("must not be NULL"), "{sql}: {error}");
    }
    for sql in [
        "GRAPH INSERT EDGE IN 'g' FROM 'NULL' TO 'b' TYPE 'NULL' ID 'NULL'",
        "GRAPH INSERT EDGE IN 'g' FROM \"NULL\" TO 'b' TYPE 'knows'",
    ] {
        assert!(
            try_parse(sql).expect("graph DSL").is_ok(),
            "{sql} must parse"
        );
    }
}
