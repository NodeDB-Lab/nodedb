use super::*;

fn make_block(stmts: Vec<Statement>) -> ProceduralBlock {
    ProceduralBlock {
        statements: stmts,
        exception_handlers: Vec::new(),
    }
}

#[test]
fn valid_if_else() {
    let block = make_block(vec![Statement::If {
        condition: SqlExpr::new("x > 0"),
        then_block: vec![Statement::Return {
            expr: SqlExpr::new("1"),
        }],
        elsif_branches: vec![],
        else_block: Some(vec![Statement::Return {
            expr: SqlExpr::new("0"),
        }]),
    }]);
    assert!(validate_function_block(&block).is_ok());
}

#[test]
fn reject_dml() {
    let block = make_block(vec![Statement::Sql {
        sql: "INSERT INTO users VALUES (1)".into(),
    }]);
    assert!(validate_function_block(&block).is_err());
}

#[test]
fn reject_commit() {
    let block = make_block(vec![Statement::Commit]);
    assert!(validate_function_block(&block).is_err());
}

#[test]
fn reject_unbounded_loop() {
    let block = make_block(vec![Statement::While {
        condition: SqlExpr::new("true"),
        body: vec![Statement::Break],
    }]);
    assert!(validate_function_block(&block).is_err());
}

#[test]
fn accept_bounded_for() {
    let block = make_block(vec![Statement::For {
        var: "i".into(),
        start: SqlExpr::new("1"),
        end: SqlExpr::new("5"),
        reverse: false,
        body: vec![Statement::Return {
            expr: SqlExpr::new("i"),
        }],
    }]);
    assert!(validate_function_block(&block).is_ok());
}

#[test]
fn reject_for_exceeding_threshold() {
    let block = make_block(vec![Statement::For {
        var: "i".into(),
        start: SqlExpr::new("1"),
        end: SqlExpr::new("100"),
        reverse: false,
        body: vec![Statement::Return {
            expr: SqlExpr::new("i"),
        }],
    }]);
    assert!(validate_function_block(&block).is_err());
}

#[test]
fn reject_for_full_i64_range_without_overflow() {
    for (start, end, reverse) in [
        (i64::MIN, i64::MAX, false),
        (i64::MAX, i64::MIN, true),
        (100, 1, true),
    ] {
        let block = make_block(vec![Statement::For {
            var: "i".into(),
            start: SqlExpr::new(start.to_string()),
            end: SqlExpr::new(end.to_string()),
            reverse,
            body: vec![Statement::Return {
                expr: SqlExpr::new("i"),
            }],
        }]);
        assert!(validate_function_block(&block).is_err());
    }
}

#[test]
fn reject_dynamic_for_bounds() {
    let block = make_block(vec![Statement::For {
        var: "i".into(),
        start: SqlExpr::new("1"),
        end: SqlExpr::new("n"), // not a literal
        reverse: false,
        body: vec![],
    }]);
    assert!(validate_function_block(&block).is_err());
}

#[test]
fn reject_dml_nested_in_if() {
    let block = make_block(vec![Statement::If {
        condition: SqlExpr::new("true"),
        then_block: vec![Statement::Sql {
            sql: "DELETE FROM t".into(),
        }],
        elsif_branches: vec![],
        else_block: None,
    }]);
    assert!(validate_function_block(&block).is_err());
}
