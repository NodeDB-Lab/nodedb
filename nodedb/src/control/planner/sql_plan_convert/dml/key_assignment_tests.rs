use super::*;

fn assign(rhs: SqlExpr) -> Vec<(String, SqlExpr)> {
    vec![("id".to_string(), rhs)]
}

fn constraint_of(result: crate::Result<()>) -> String {
    match result {
        Err(crate::Error::RejectedConstraint { constraint, .. }) => constraint,
        other => panic!("expected RejectedConstraint, got {other:?}"),
    }
}

#[test]
fn an_assignment_naming_the_key_keeps_it() {
    for rhs in [
        SqlExpr::Column {
            table: Some("excluded".into()),
            name: "id".into(),
        },
        SqlExpr::Column {
            table: None,
            name: "id".into(),
        },
        SqlExpr::Literal(SqlValue::String("k1".into())),
    ] {
        check_assignments_keep_key("docs", "id", &assign(rhs), "k1")
            .expect("the assignment names the row's key");
    }
    let other_column = vec![(
        "v".to_string(),
        SqlExpr::Literal(SqlValue::String("x".into())),
    )];
    check_assignments_keep_key("docs", "id", &other_column, "k1")
        .expect("a non-key assignment is unchecked");
}

/// A KV predicate update that assigns the key is refused, and one that
/// assigns the key column to itself is not. Rejects an `UPDATE 1` that
/// rewrites the key cell and leaves the storage key.
/// Red when `check_predicate_keeps_key` returns `Ok` for every assignment.
#[test]
fn a_predicate_assignment_moving_the_key_is_refused() {
    let moved = assign(SqlExpr::Literal(SqlValue::String("k2".into())));
    assert_eq!(
        constraint_of(check_predicate_keeps_key("kv", "id", &moved)),
        "primary_key_immutable"
    );
    let itself = assign(SqlExpr::Column {
        table: None,
        name: "ID".into(),
    });
    check_predicate_keeps_key("kv", "id", &itself).expect("the column names the row's key");
    check_predicate_keeps_key("kv", "k", &moved).expect("`id` is not the key column");
}

#[test]
fn an_assignment_moving_the_key_is_refused() {
    let moved = assign(SqlExpr::Literal(SqlValue::String("k2".into())));
    assert_eq!(
        constraint_of(check_assignments_keep_key("docs", "id", &moved, "k1")),
        "primary_key_immutable"
    );
    let computed = assign(SqlExpr::Column {
        table: Some("excluded".into()),
        name: "v".into(),
    });
    assert_eq!(
        constraint_of(check_assignments_keep_key("docs", "id", &computed, "k1")),
        "primary_key_immutable"
    );
    let nulled = assign(SqlExpr::Literal(SqlValue::Null));
    assert_eq!(
        constraint_of(check_assignments_keep_key("docs", "id", &nulled, "k1")),
        "not_null"
    );
}
