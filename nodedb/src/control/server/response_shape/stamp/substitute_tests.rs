use std::cell::RefCell;
use std::collections::HashMap;

use super::*;
use crate::bridge::expr_eval::BinaryOp;

/// Records every call in order and answers from a counter.
struct FakeAccess {
    calls: RefCell<Vec<String>>,
    next: RefCell<i64>,
    last: RefCell<Option<i64>>,
}

impl FakeAccess {
    fn new() -> Self {
        Self {
            calls: RefCell::new(Vec::new()),
            next: RefCell::new(0),
            last: RefCell::new(None),
        }
    }
}

impl SequenceAccess for FakeAccess {
    fn nextval(&self, name: &str) -> crate::Result<i64> {
        self.calls.borrow_mut().push(format!("nextval:{name}"));
        let mut next = self.next.borrow_mut();
        *next += 1;
        *self.last.borrow_mut() = Some(*next);
        Ok(*next)
    }
    fn currval(&self, name: &str) -> crate::Result<i64> {
        self.calls.borrow_mut().push(format!("currval:{name}"));
        self.last
            .borrow()
            .ok_or_else(|| crate::Error::ObjectNotInPrerequisiteState {
                object: name.to_string(),
                detail: "not yet called".into(),
            })
    }
    fn setval(&self, name: &str, value: i64) -> crate::Result<i64> {
        self.calls
            .borrow_mut()
            .push(format!("setval:{name}={value}"));
        *self.next.borrow_mut() = value;
        Ok(value)
    }
}

fn call(name: &str, args: Vec<SqlExpr>) -> SqlExpr {
    SqlExpr::Function {
        name: name.to_string(),
        args,
    }
}

fn text(s: &str) -> SqlExpr {
    SqlExpr::Literal(Value::String(s.to_string()))
}

fn row() -> Value {
    Value::Object(HashMap::new())
}

#[test]
fn nextval_becomes_an_integer_literal() {
    let access = FakeAccess::new();
    let out = resolve_accessors(
        &call("NEXTVAL", vec![text("s")]),
        &row(),
        &access,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("resolve");
    assert_eq!(out, SqlExpr::Literal(Value::Integer(1)));
    assert_eq!(access.calls.borrow().as_slice(), ["nextval:s"]);
}

#[test]
fn siblings_resolve_left_to_right_and_nested_inner_first() {
    let access = FakeAccess::new();
    // nextval('s') + setval('s', nextval('s') + 10)
    let expr = SqlExpr::BinaryOp {
        left: Box::new(call("nextval", vec![text("s")])),
        op: BinaryOp::Add,
        right: Box::new(call(
            "setval",
            vec![
                text("s"),
                SqlExpr::BinaryOp {
                    left: Box::new(call("nextval", vec![text("s")])),
                    op: BinaryOp::Add,
                    right: Box::new(SqlExpr::Literal(Value::Integer(10))),
                },
            ],
        )),
    };
    let out = resolve_accessors(
        &expr,
        &row(),
        &access,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("resolve");
    assert_eq!(
        access.calls.borrow().as_slice(),
        ["nextval:s", "nextval:s", "setval:s=12"]
    );
    assert_eq!(
        out.eval(&row(), &nodedb_crs::CrsContext::builtin_only())
            .expect("eval"),
        Value::Integer(13)
    );
}

#[test]
fn sequence_name_can_come_from_the_row() {
    let access = FakeAccess::new();
    let mut fields = HashMap::new();
    fields.insert("seq".to_string(), Value::String("orders".to_string()));
    let row = Value::Object(fields);
    resolve_accessors(
        &call("nextval", vec![SqlExpr::Column("seq".to_string())]),
        &row,
        &access,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("resolve");
    assert_eq!(access.calls.borrow().as_slice(), ["nextval:orders"]);
}

#[test]
fn non_text_sequence_name_is_a_plan_error_naming_the_function() {
    let access = FakeAccess::new();
    let err = resolve_accessors(
        &call("currval", vec![SqlExpr::Literal(Value::Integer(3))]),
        &row(),
        &access,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect_err("must fail");
    assert!(matches!(err, crate::Error::PlanError { ref detail } if detail.contains("currval()")));
    assert!(access.calls.borrow().is_empty());
}

#[test]
fn wrong_arity_is_a_plan_error() {
    let access = FakeAccess::new();
    assert!(matches!(
        resolve_accessors(
            &call("nextval", vec![]),
            &row(),
            &access,
            &nodedb_crs::CrsContext::builtin_only()
        ),
        Err(crate::Error::PlanError { .. })
    ));
    assert!(matches!(
        resolve_accessors(
            &call("setval", vec![text("s")]),
            &row(),
            &access,
            &nodedb_crs::CrsContext::builtin_only()
        ),
        Err(crate::Error::PlanError { .. })
    ));
}

#[test]
fn setval_value_coerces_from_text_and_integral_float() {
    let access = FakeAccess::new();
    resolve_accessors(
        &call("setval", vec![text("s"), text(" 7 ")]),
        &row(),
        &access,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("text");
    resolve_accessors(
        &call(
            "setval",
            vec![text("s"), SqlExpr::Literal(Value::Float(9.0))],
        ),
        &row(),
        &access,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("float");
    assert!(matches!(
        resolve_accessors(
            &call(
                "setval",
                vec![text("s"), SqlExpr::Literal(Value::Float(9.5))]
            ),
            &row(),
            &access,
            &nodedb_crs::CrsContext::builtin_only()
        ),
        Err(crate::Error::PlanError { .. })
    ));
    assert_eq!(
        access.calls.borrow().as_slice(),
        ["setval:s=7", "setval:s=9"]
    );
}

#[test]
fn other_functions_and_leaves_pass_through_with_resolved_arguments() {
    let access = FakeAccess::new();
    let expr = SqlExpr::NullIf(
        Box::new(SqlExpr::Column("x".to_string())),
        Box::new(call("abs", vec![call("nextval", vec![text("s")])])),
    );
    let out = resolve_accessors(
        &expr,
        &row(),
        &access,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("resolve");
    assert_eq!(
        out,
        SqlExpr::NullIf(
            Box::new(SqlExpr::Column("x".to_string())),
            Box::new(call("abs", vec![SqlExpr::Literal(Value::Integer(1))])),
        )
    );
}

#[test]
fn a_branch_that_is_not_taken_runs_no_accessor() {
    let access = FakeAccess::new();
    let next = || call("nextval", vec![text("s")]);
    let literal = |v: Value| SqlExpr::Literal(v);
    let exprs = [
        SqlExpr::Coalesce(vec![literal(Value::Integer(1)), next()]),
        SqlExpr::Case {
            operand: None,
            when_thens: vec![(literal(Value::Bool(false)), next())],
            else_expr: None,
        },
        SqlExpr::BinaryOp {
            left: Box::new(literal(Value::Bool(false))),
            op: BinaryOp::And,
            right: Box::new(next()),
        },
    ];
    for expr in exprs {
        resolve_accessors(
            &expr,
            &row(),
            &access,
            &nodedb_crs::CrsContext::builtin_only(),
        )
        .expect("resolve");
    }
    assert!(access.calls.borrow().is_empty());
}
