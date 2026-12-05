// SPDX-License-Identifier: Apache-2.0

use nodedb_crs::CrsContext;
use nodedb_types::Value;

use super::eval::EvalError;
use super::types::{BinaryOp, SqlExpr, WHOLE_ROW_COLUMN};

fn crs() -> CrsContext<'static> {
    CrsContext::builtin_only()
}

fn doc() -> Value {
    Value::Object(
        [
            ("name".to_string(), Value::String("Alice".into())),
            ("age".to_string(), Value::Integer(30)),
            ("price".to_string(), Value::Float(10.5)),
            ("qty".to_string(), Value::Integer(4)),
            ("active".to_string(), Value::Bool(true)),
            ("email".to_string(), Value::Null),
        ]
        .into_iter()
        .collect(),
    )
}

#[test]
fn column_ref() {
    let expr = SqlExpr::Column("name".into());
    assert_eq!(
        expr.eval(&doc(), &crs()).unwrap(),
        Value::String("Alice".into())
    );
}

#[test]
fn missing_column() {
    let expr = SqlExpr::Column("missing".into());
    assert_eq!(expr.eval(&doc(), &crs()).unwrap(), Value::Null);
}

#[test]
fn whole_row_column_is_the_document() {
    let expr = SqlExpr::Column(WHOLE_ROW_COLUMN.into());
    assert_eq!(expr.eval(&doc(), &crs()).unwrap(), doc());
    let old = SqlExpr::OldColumn(WHOLE_ROW_COLUMN.into());
    let before = Value::Object(Default::default());
    assert_eq!(old.eval_with_old(&doc(), &before, &crs()).unwrap(), before);
}

#[test]
fn to_jsonb_of_the_whole_row_keeps_every_field_type() {
    let expr = SqlExpr::Function {
        name: "to_jsonb".into(),
        args: vec![SqlExpr::Column(WHOLE_ROW_COLUMN.into())],
    };
    assert_eq!(expr.eval(&doc(), &crs()).unwrap(), doc());
}

#[test]
fn literal() {
    let expr = SqlExpr::Literal(Value::Integer(42));
    assert_eq!(expr.eval(&doc(), &crs()).unwrap(), Value::Integer(42));
}

#[test]
fn add() {
    let expr = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Column("price".into())),
        op: BinaryOp::Add,
        right: Box::new(SqlExpr::Literal(Value::Float(1.5))),
    };
    // float8 10.5 + 1.5 is float8 12.
    assert_eq!(expr.eval(&doc(), &crs()).unwrap(), Value::Float(12.0));
}

#[test]
fn multiply() {
    let expr = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Column("price".into())),
        op: BinaryOp::Mul,
        right: Box::new(SqlExpr::Column("qty".into())),
    };
    // float8 10.5 * 4 is float8 42.
    assert_eq!(expr.eval(&doc(), &crs()).unwrap(), Value::Float(42.0));
}

#[test]
fn case_when() {
    let expr = SqlExpr::Case {
        operand: None,
        when_thens: vec![(
            SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column("age".into())),
                op: BinaryOp::GtEq,
                right: Box::new(SqlExpr::Literal(Value::Integer(18))),
            },
            SqlExpr::Literal(Value::String("adult".into())),
        )],
        else_expr: Some(Box::new(SqlExpr::Literal(Value::String("minor".into())))),
    };
    assert_eq!(
        expr.eval(&doc(), &crs()).unwrap(),
        Value::String("adult".into())
    );
}

#[test]
fn coalesce() {
    let expr = SqlExpr::Coalesce(vec![
        SqlExpr::Column("email".into()),
        SqlExpr::Literal(Value::String("default@example.com".into())),
    ]);
    assert_eq!(
        expr.eval(&doc(), &crs()).unwrap(),
        Value::String("default@example.com".into())
    );
}

#[test]
fn is_null() {
    let expr = SqlExpr::IsNull {
        expr: Box::new(SqlExpr::Column("email".into())),
        negated: false,
    };
    assert_eq!(expr.eval(&doc(), &crs()).unwrap(), Value::Bool(true));
}

// ── Division/modulo by zero ──────────────────────────────────────────────

#[test]
fn integer_division_by_zero_errors() {
    let expr = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Literal(Value::Integer(1))),
        op: BinaryOp::Div,
        right: Box::new(SqlExpr::Literal(Value::Integer(0))),
    };
    assert_eq!(expr.eval(&doc(), &crs()), Err(EvalError::DivisionByZero));
}

#[test]
fn float_division_by_zero_errors() {
    let expr = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Literal(Value::Float(1.5))),
        op: BinaryOp::Div,
        right: Box::new(SqlExpr::Literal(Value::Float(0.0))),
    };
    assert_eq!(expr.eval(&doc(), &crs()), Err(EvalError::DivisionByZero));
}

#[test]
fn decimal_division_by_decimal_zero_errors() {
    let expr = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Literal(Value::Decimal(
            rust_decimal::Decimal::new(15, 1),
        ))),
        op: BinaryOp::Div,
        right: Box::new(SqlExpr::Literal(Value::Decimal(
            rust_decimal::Decimal::ZERO,
        ))),
    };
    assert_eq!(expr.eval(&doc(), &crs()), Err(EvalError::DivisionByZero));
}

#[test]
fn modulo_by_zero_errors() {
    let expr = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Literal(Value::Integer(5))),
        op: BinaryOp::Mod,
        right: Box::new(SqlExpr::Literal(Value::Integer(0))),
    };
    assert_eq!(expr.eval(&doc(), &crs()), Err(EvalError::DivisionByZero));
}

#[test]
fn scalar_mod_function_by_zero_errors() {
    let expr = SqlExpr::Function {
        name: "mod".into(),
        args: vec![
            SqlExpr::Literal(Value::Integer(5)),
            SqlExpr::Literal(Value::Integer(0)),
        ],
    };
    assert_eq!(expr.eval(&doc(), &crs()), Err(EvalError::DivisionByZero));
}

/// An untaken CASE branch must never be evaluated — `1/0` in the THEN
/// arm of a WHEN that doesn't match must not raise `DivisionByZero`.
#[test]
fn case_laziness_untaken_branch_not_evaluated() {
    let expr = SqlExpr::Case {
        operand: None,
        when_thens: vec![(
            SqlExpr::Literal(Value::Bool(false)),
            SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Literal(Value::Integer(1))),
                op: BinaryOp::Div,
                right: Box::new(SqlExpr::Literal(Value::Integer(0))),
            },
        )],
        else_expr: Some(Box::new(SqlExpr::Literal(Value::Integer(0)))),
    };
    assert_eq!(expr.eval(&doc(), &crs()).unwrap(), Value::Integer(0));
}

/// COALESCE stops at the first non-null argument — a later `1/0`
/// argument must never be evaluated once an earlier one is non-null.
#[test]
fn coalesce_laziness_short_circuits_before_division() {
    let expr = SqlExpr::Coalesce(vec![
        SqlExpr::Literal(Value::Integer(1)),
        SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Literal(Value::Integer(1))),
            op: BinaryOp::Div,
            right: Box::new(SqlExpr::Literal(Value::Integer(0))),
        },
    ]);
    assert_eq!(expr.eval(&doc(), &crs()).unwrap(), Value::Integer(1));
}

/// Control: `NULL + 1` still folds to `Ok(Null)` — non-division NULL
/// propagation is untouched by this fix.
#[test]
fn null_arithmetic_still_folds_to_null() {
    let expr = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Literal(Value::Null)),
        op: BinaryOp::Add,
        right: Box::new(SqlExpr::Literal(Value::Integer(1))),
    };
    assert_eq!(expr.eval(&doc(), &crs()).unwrap(), Value::Null);
}

/// Control: a valid (non-zero-divisor) division still succeeds.
#[test]
fn valid_division_still_succeeds() {
    let expr = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Literal(Value::Integer(10))),
        op: BinaryOp::Div,
        right: Box::new(SqlExpr::Literal(Value::Integer(2))),
    };
    assert_eq!(expr.eval(&doc(), &crs()).unwrap(), Value::Integer(5));
}

/// Evaluate SQL `text` against the row `{a: 10, n: NULL, s: 'alice'}`.
/// Column `m` is absent.
fn sql(text: &str) -> Value {
    let (expr, _) = crate::expr_parse::parse_generated_expr(text).unwrap();
    let row = Value::Object(
        [
            ("a".to_string(), Value::Integer(10)),
            ("n".to_string(), Value::Null),
            ("s".to_string(), Value::String("alice".into())),
        ]
        .into_iter()
        .collect(),
    );
    expr.eval(&row, &crs()).unwrap()
}

/// A NULL column and an absent column compare as NULL, on either side.
#[test]
fn comparison_with_null_column_is_null() {
    for text in [
        "a > n",
        "n > a",
        "n = n",
        "a > m",
        "m < a",
        "m <> 1",
        "n = NULL",
        "a >= NULL",
    ] {
        assert_eq!(sql(text), Value::Null, "{text}");
    }
    assert_eq!(sql("a > 6"), Value::Bool(true));
}

/// `NOT` of NULL is NULL, and `NOT` of a NULL comparison stays NULL.
#[test]
fn not_null_is_null() {
    assert_eq!(sql("NOT NULL"), Value::Null);
    assert_eq!(sql("NOT (n > 6)"), Value::Null);
    assert_eq!(sql("NOT (a > 6)"), Value::Bool(false));
    assert_eq!(sql("NOT (n > 6 AND a > 6)"), Value::Null);
    assert_eq!(sql("NOT (n > 6 AND a > 60)"), Value::Bool(true));
}

/// `IN` with a NULL element and no match is NULL. `NOT IN` with a NULL
/// element is NULL without a match and false with one.
#[test]
fn in_list_with_null_element() {
    assert_eq!(sql("a IN (10, NULL)"), Value::Bool(true));
    assert_eq!(sql("a IN (5, NULL)"), Value::Null);
    assert_eq!(sql("a IN (5, 6)"), Value::Bool(false));
    assert_eq!(sql("n IN (5, 6)"), Value::Null);
    assert_eq!(sql("a NOT IN (10, NULL)"), Value::Bool(false));
    assert_eq!(sql("a NOT IN (5, NULL)"), Value::Null);
    assert_eq!(sql("a NOT IN (5, 6)"), Value::Bool(true));
    assert_eq!(sql("n NOT IN (5, 6)"), Value::Null);
}

/// `BETWEEN` with a NULL operand or bound is NULL unless a known bound
/// already fails.
#[test]
fn between_with_null() {
    assert_eq!(sql("n BETWEEN 1 AND 20"), Value::Null);
    assert_eq!(sql("n NOT BETWEEN 1 AND 20"), Value::Null);
    assert_eq!(sql("a BETWEEN 1 AND NULL"), Value::Null);
    assert_eq!(sql("a BETWEEN 11 AND NULL"), Value::Bool(false));
    assert_eq!(sql("a BETWEEN 1 AND 20"), Value::Bool(true));
}

/// `LIKE`, `ILIKE` and their negations with a NULL operand are NULL.
#[test]
fn like_with_null() {
    assert_eq!(sql("n LIKE 'a%'"), Value::Null);
    assert_eq!(sql("n NOT LIKE 'a%'"), Value::Null);
    assert_eq!(sql("s ILIKE NULL"), Value::Null);
    assert_eq!(sql("s NOT ILIKE NULL"), Value::Null);
    assert_eq!(sql("s LIKE 'a%'"), Value::Bool(true));
}

/// A WHEN whose condition is NULL is not taken.
#[test]
fn case_with_null_condition_takes_else() {
    assert_eq!(sql("CASE WHEN n > 6 THEN 1 ELSE 0 END"), Value::Integer(0));
    assert_eq!(sql("CASE WHEN n > 6 THEN 1 END"), Value::Null);
    assert_eq!(sql("CASE WHEN a > 6 THEN 1 ELSE 0 END"), Value::Integer(1));
    assert_eq!(sql("COALESCE(n, 0) + 1 > 6"), Value::Bool(false));
    assert_eq!(sql("COALESCE(m, a) + 1 > 6"), Value::Bool(true));
}

/// A simple CASE with a NULL operand or a NULL WHEN value matches no
/// branch, as `NULL = NULL` is NULL.
#[test]
fn simple_case_never_matches_null() {
    let case = |operand: Value, when: Value| SqlExpr::Case {
        operand: Some(Box::new(SqlExpr::Literal(operand))),
        when_thens: vec![(SqlExpr::Literal(when), SqlExpr::Literal(Value::Integer(1)))],
        else_expr: Some(Box::new(SqlExpr::Literal(Value::Integer(0)))),
    };
    let eval = |e: SqlExpr| e.eval(&doc(), &crs()).unwrap();
    assert_eq!(eval(case(Value::Null, Value::Null)), Value::Integer(0));
    assert_eq!(
        eval(case(Value::Integer(1), Value::Null)),
        Value::Integer(0)
    );
    assert_eq!(
        eval(case(Value::Null, Value::Integer(1))),
        Value::Integer(0)
    );
    assert_eq!(
        eval(case(Value::Integer(1), Value::Integer(1))),
        Value::Integer(1)
    );
}

/// `IS NULL` and `IS NOT NULL` of a NULL comparison are two-valued.
#[test]
fn is_null_of_a_null_predicate() {
    assert_eq!(sql("(n > 6) IS NULL"), Value::Bool(true));
    assert_eq!(sql("(a > 6) IS NULL"), Value::Bool(false));
    assert_eq!(sql("(m > 6) IS NOT NULL"), Value::Bool(false));
}

/// `IS DISTINCT FROM` over row columns: a NULL column and an absent
/// column are both NULL, and NULL is not distinct from NULL.
#[test]
fn is_distinct_from_over_columns() {
    let row = Value::Object(
        [
            ("a".to_string(), Value::Integer(10)),
            ("b".to_string(), Value::Integer(10)),
            ("c".to_string(), Value::Integer(5)),
            ("n".to_string(), Value::Null),
        ]
        .into_iter()
        .collect(),
    );
    let test = |l: &str, op: BinaryOp, r: &str| {
        SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column(l.into())),
            op,
            right: Box::new(SqlExpr::Column(r.into())),
        }
        .eval(&row, &crs())
        .unwrap()
    };
    for (l, r, distinct) in [
        ("a", "b", false),
        ("a", "c", true),
        ("a", "n", true),
        ("n", "a", true),
        ("n", "n", false),
        ("n", "m", false),
        ("a", "m", true),
    ] {
        assert_eq!(
            test(l, BinaryOp::IsDistinctFrom, r),
            Value::Bool(distinct),
            "{l} IS DISTINCT FROM {r}"
        );
        assert_eq!(
            test(l, BinaryOp::IsNotDistinctFrom, r),
            Value::Bool(!distinct),
            "{l} IS NOT DISTINCT FROM {r}"
        );
    }
}

#[test]
fn quantified_compare_any_all_three_valued_logic() {
    let qc = |left: Value, op: BinaryOp, all: bool, right: Value| SqlExpr::QuantifiedCompare {
        left: Box::new(SqlExpr::Literal(left)),
        op,
        all,
        right: Box::new(SqlExpr::Literal(right)),
    };
    let eval = |e: SqlExpr| e.eval(&doc(), &crs()).unwrap();
    let arr = |items: Vec<Value>| Value::Array(items);

    let with_null = arr(vec![Value::Integer(1), Value::Null]);
    assert_eq!(
        eval(qc(
            Value::Integer(1),
            BinaryOp::Eq,
            false,
            with_null.clone()
        )),
        Value::Bool(true)
    );
    assert_eq!(
        eval(qc(
            Value::Integer(2),
            BinaryOp::Eq,
            false,
            with_null.clone()
        )),
        Value::Null
    );
    assert_eq!(
        eval(SqlExpr::logical_not(qc(
            Value::Integer(1),
            BinaryOp::Eq,
            false,
            with_null.clone()
        ))),
        Value::Bool(false)
    );
    assert_eq!(
        eval(SqlExpr::logical_not(qc(
            Value::Integer(2),
            BinaryOp::Eq,
            false,
            with_null.clone()
        ))),
        Value::Null
    );

    assert_eq!(
        eval(qc(Value::Null, BinaryOp::Eq, false, arr(vec![]))),
        Value::Bool(false)
    );
    assert_eq!(
        eval(qc(Value::Null, BinaryOp::Eq, true, arr(vec![]))),
        Value::Bool(true)
    );
    assert_eq!(
        eval(qc(Value::Integer(1), BinaryOp::Eq, false, Value::Null)),
        Value::Null
    );
    assert_eq!(
        eval(qc(Value::Integer(1), BinaryOp::Eq, true, Value::Null)),
        Value::Null
    );

    let nums = arr(vec![Value::Integer(2), Value::Integer(4)]);
    assert_eq!(
        eval(qc(Value::Integer(3), BinaryOp::Gt, false, nums.clone())),
        Value::Bool(true)
    );
    assert_eq!(
        eval(qc(Value::Integer(3), BinaryOp::Gt, true, nums)),
        Value::Bool(false)
    );
    assert_eq!(
        eval(qc(
            Value::Integer(1),
            BinaryOp::NotEq,
            true,
            with_null.clone()
        )),
        Value::Bool(false)
    );
    assert_eq!(
        eval(qc(Value::Integer(2), BinaryOp::NotEq, true, with_null)),
        Value::Null
    );
    assert_eq!(
        eval(qc(
            Value::Integer(3),
            BinaryOp::NotEq,
            true,
            arr(vec![Value::Integer(1), Value::Integer(2)])
        )),
        Value::Bool(true)
    );
    assert_eq!(
        eval(qc(
            Value::Integer(3),
            BinaryOp::Eq,
            false,
            arr(vec![
                arr(vec![Value::Integer(1), Value::Integer(2)]),
                arr(vec![Value::Integer(3), Value::Integer(4)])
            ])
        )),
        Value::Bool(true)
    );

    let node = qc(
        Value::Integer(1),
        BinaryOp::GtEq,
        true,
        arr(vec![Value::Integer(1)]),
    );
    let encoded = zerompk::to_msgpack_vec(&node).unwrap();
    let decoded: SqlExpr = zerompk::from_msgpack(&encoded).unwrap();
    assert_eq!(decoded, node);
}
