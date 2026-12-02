// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_types::Value;

use super::eval::{EvalError, RowLookup};
use super::types::{BinaryOp, SqlExpr, WHOLE_ROW_COLUMN};

fn crs() -> CrsContext<'static> {
    CrsContext::builtin_only()
}

fn sample_entries() -> Vec<(&'static str, Value)> {
    vec![
        ("name", Value::String("Alice".into())),
        ("age", Value::Integer(30)),
        ("price", Value::Float(10.5)),
        ("qty", Value::Integer(4)),
        ("active", Value::Bool(true)),
        ("email", Value::Null),
    ]
}

fn assert_equiv_all(expr: &SqlExpr) {
    let crs = crs();
    let entries = sample_entries();

    let owned_map: HashMap<String, Value> = entries
        .iter()
        .map(|(k, v)| ((*k).to_string(), v.clone()))
        .collect();
    let doc = Value::Object(owned_map.clone());
    let expected = expr.eval(&doc, &crs);

    let borrowed_map: HashMap<&str, &Value> =
        owned_map.iter().map(|(k, v)| (k.as_str(), v)).collect();

    let names: Vec<String> = entries.iter().map(|(k, _)| (*k).to_string()).collect();
    let values: Vec<Value> = entries.iter().map(|(_, v)| v.clone()).collect();
    let parallel = (names.as_slice(), values.as_slice());

    let pair_vec: Vec<(&str, &Value)> = names
        .iter()
        .map(String::as_str)
        .zip(values.iter())
        .collect();
    let pair_slice: &[(&str, &Value)] = pair_vec.as_slice();

    assert_eq!(expr.eval_borrowed(&doc, &crs), expected, "Value");
    assert_eq!(
        expr.eval_borrowed(&owned_map, &crs),
        expected,
        "HashMap<String, Value>"
    );
    let owned_map_ref: &HashMap<String, Value> = &owned_map;
    assert_eq!(
        expr.eval_borrowed(&owned_map_ref, &crs),
        expected,
        "&HashMap<String, Value>"
    );
    assert_eq!(
        expr.eval_borrowed(&borrowed_map, &crs),
        expected,
        "HashMap<&str, &Value>"
    );
    assert_eq!(
        expr.eval_borrowed(&parallel, &crs),
        expected,
        "(&[String], &[Value])"
    );
    assert_eq!(
        expr.eval_borrowed(pair_slice, &crs),
        expected,
        "&[(&str, &Value)]"
    );

    let closure = |field: &str| {
        if field == WHOLE_ROW_COLUMN {
            Some(Cow::Owned(doc.clone()))
        } else {
            owned_map.get(field).map(Cow::Borrowed)
        }
    };
    assert_eq!(expr.eval_with(&closure, &crs), expected, "eval_with");
}

#[test]
fn equiv_column_lookup_and_arithmetic() {
    assert_equiv_all(&SqlExpr::Column("name".into()));
    assert_equiv_all(&SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column("price".into())),
            op: BinaryOp::Mul,
            right: Box::new(SqlExpr::Column("qty".into())),
        }),
        op: BinaryOp::Add,
        right: Box::new(SqlExpr::Literal(Value::Float(1.5))),
    });
}

#[test]
fn equiv_missing_column_is_null() {
    assert_equiv_all(&SqlExpr::Column("missing".into()));
    assert_equiv_all(&SqlExpr::Coalesce(vec![
        SqlExpr::Column("missing".into()),
        SqlExpr::Column("email".into()),
        SqlExpr::Literal(Value::Integer(42)),
    ]));
}

#[test]
fn equiv_whole_row_column_and_to_jsonb() {
    assert_equiv_all(&SqlExpr::Column(WHOLE_ROW_COLUMN.into()));
    assert_equiv_all(&SqlExpr::Function {
        name: "to_jsonb".into(),
        args: vec![SqlExpr::Column(WHOLE_ROW_COLUMN.into())],
    });
}

#[test]
fn equiv_case_and_coalesce_short_circuiting() {
    let div_by_zero = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Column("age".into())),
        op: BinaryOp::Div,
        right: Box::new(SqlExpr::Literal(Value::Integer(0))),
    };

    let case_expr = SqlExpr::Case {
        operand: None,
        when_thens: vec![(
            SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column("age".into())),
                op: BinaryOp::GtEq,
                right: Box::new(SqlExpr::Literal(Value::Integer(18))),
            },
            SqlExpr::Column("name".into()),
        )],
        else_expr: Some(Box::new(div_by_zero.clone())),
    };
    assert_equiv_all(&case_expr);

    let coalesce_expr = SqlExpr::Coalesce(vec![
        SqlExpr::Column("email".into()),
        SqlExpr::Column("name".into()),
        div_by_zero,
    ]);
    assert_equiv_all(&coalesce_expr);
}

#[test]
fn equiv_division_by_zero() {
    let expr = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Column("age".into())),
        op: BinaryOp::Div,
        right: Box::new(SqlExpr::Literal(Value::Integer(0))),
    };
    assert_equiv_all(&expr);
    let crs = crs();
    let age = Value::Integer(10);
    let non_empty: [(&str, &Value); 1] = [("age", &age)];
    assert_eq!(
        expr.eval_borrowed(non_empty.as_slice(), &crs),
        Err(EvalError::DivisionByZero)
    );
    let empty: [(&str, &Value); 0] = [];
    assert_eq!(expr.eval_borrowed(empty.as_slice(), &crs), Ok(Value::Null));
}

#[test]
fn equiv_old_and_excluded_columns_are_null() {
    assert_equiv_all(&SqlExpr::OldColumn("name".into()));
    assert_equiv_all(&SqlExpr::ExcludedColumn("name".into()));
    assert_equiv_all(&SqlExpr::OldColumn(WHOLE_ROW_COLUMN.into()));
    assert_equiv_all(&SqlExpr::ExcludedColumn(WHOLE_ROW_COLUMN.into()));
}

#[test]
fn duplicate_column_names_last_wins() {
    let crs = crs();
    let names = vec!["a".to_string(), "b".to_string(), "a".to_string()];
    let values = vec![Value::Integer(1), Value::Integer(2), Value::Integer(99)];
    let parallel = (names.as_slice(), values.as_slice());

    let pairs: Vec<(&str, &Value)> = names
        .iter()
        .map(String::as_str)
        .zip(values.iter())
        .collect();

    let expected_map: HashMap<String, Value> =
        names.iter().cloned().zip(values.iter().cloned()).collect();
    let doc = Value::Object(expected_map);

    let col_a = SqlExpr::Column("a".into());
    let expected_a = col_a.eval(&doc, &crs).unwrap();
    assert_eq!(expected_a, Value::Integer(99));
    assert_eq!(col_a.eval_borrowed(&parallel, &crs).unwrap(), expected_a);
    assert_eq!(
        col_a.eval_borrowed(pairs.as_slice(), &crs).unwrap(),
        expected_a
    );

    let to_jsonb_star = SqlExpr::Function {
        name: "to_jsonb".into(),
        args: vec![SqlExpr::Column(WHOLE_ROW_COLUMN.into())],
    };
    let expected_doc = to_jsonb_star.eval(&doc, &crs).unwrap();
    assert_eq!(
        to_jsonb_star.eval_borrowed(&parallel, &crs).unwrap(),
        expected_doc
    );
    assert_eq!(
        to_jsonb_star.eval_borrowed(pairs.as_slice(), &crs).unwrap(),
        expected_doc
    );
}

#[test]
fn parallel_slice_mismatched_lengths_and_default_whole_row() {
    let crs = crs();
    let names = vec!["a".to_string(), "a".to_string(), "extra".to_string()];
    let values = vec![Value::Integer(7)];
    let parallel = (names.as_slice(), values.as_slice());

    assert_eq!(
        SqlExpr::Column("a".into())
            .eval_borrowed(&parallel, &crs)
            .unwrap(),
        Value::Integer(7)
    );
    assert_eq!(
        SqlExpr::Column("extra".into())
            .eval_borrowed(&parallel, &crs)
            .unwrap(),
        Value::Null
    );

    struct MinimalLookup(i64);
    impl RowLookup for MinimalLookup {
        fn get(&self, field: &str) -> Option<Cow<'_, Value>> {
            (field == "x").then_some(Cow::Owned(Value::Integer(self.0)))
        }
    }
    let minimal = MinimalLookup(11);
    assert_eq!(
        SqlExpr::Column("x".into())
            .eval_borrowed(&minimal, &crs)
            .unwrap(),
        Value::Integer(11)
    );
    assert_eq!(
        SqlExpr::Column(WHOLE_ROW_COLUMN.into())
            .eval_borrowed(&minimal, &crs)
            .unwrap(),
        Value::Null
    );
}

#[test]
fn eval_with_short_circuits_lookup_and_supports_dyn_fn() {
    let crs = crs();
    let looked_up: RefCell<Vec<String>> = RefCell::new(Vec::new());
    let a = Value::Integer(10);
    let lookup = |field: &str| {
        looked_up.borrow_mut().push(field.to_string());
        match field {
            "a" => Some(Cow::Borrowed(&a)),
            "b" => Some(Cow::Owned(Value::Integer(20))),
            _ => None,
        }
    };

    let expr = SqlExpr::Coalesce(vec![
        SqlExpr::Column("a".into()),
        SqlExpr::Column("b".into()),
    ]);
    assert_eq!(expr.eval_with(&lookup, &crs).unwrap(), Value::Integer(10));
    assert_eq!(*looked_up.borrow(), vec!["a".to_string()]);

    fn eval_dyn<'a>(
        expr: &SqlExpr,
        lookup: &dyn Fn(&str) -> Option<Cow<'a, Value>>,
        crs: &CrsContext<'_>,
    ) -> Result<Value, EvalError> {
        expr.eval_with(lookup, crs)
    }
    let case_expr = SqlExpr::Case {
        operand: None,
        when_thens: vec![(
            SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column("a".into())),
                op: BinaryOp::Eq,
                right: Box::new(SqlExpr::Literal(Value::Integer(10))),
            },
            SqlExpr::Column("b".into()),
        )],
        else_expr: Some(Box::new(SqlExpr::Column("c".into()))),
    };
    looked_up.borrow_mut().clear();
    assert_eq!(
        eval_dyn(&case_expr, &lookup, &crs).unwrap(),
        Value::Integer(20)
    );
    assert_eq!(*looked_up.borrow(), vec!["a".to_string(), "b".to_string()]);
}
