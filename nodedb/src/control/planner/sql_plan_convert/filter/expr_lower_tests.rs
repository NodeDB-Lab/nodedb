use super::*;
use nodedb_query::scan_filter::FilterOp;
use nodedb_sql::types::{SqlExpr, SqlValue};

fn like_expr(case_insensitive: bool, negated: bool) -> SqlExpr {
    SqlExpr::Like {
        expr: Box::new(SqlExpr::Column {
            table: None,
            name: "name".into(),
        }),
        pattern: Box::new(SqlExpr::Literal(SqlValue::String("foo%".into()))),
        escape: None,
        negated,
        case_insensitive,
    }
}

#[test]
fn like_emits_like_op() {
    let filters = sql_expr_to_scan_filters(&like_expr(false, false));
    assert_eq!(filters.len(), 1);
    assert_eq!(filters[0].op, FilterOp::Like);
}

#[test]
fn not_like_emits_not_like_op() {
    let filters = sql_expr_to_scan_filters(&like_expr(false, true));
    assert_eq!(filters.len(), 1);
    assert_eq!(filters[0].op, FilterOp::NotLike);
}

#[test]
fn ilike_emits_ilike_op() {
    let filters = sql_expr_to_scan_filters(&like_expr(true, false));
    assert_eq!(filters.len(), 1);
    assert_eq!(filters[0].op, FilterOp::Ilike);
}

#[test]
fn not_ilike_emits_not_ilike_op() {
    let filters = sql_expr_to_scan_filters(&like_expr(true, true));
    assert_eq!(filters.len(), 1);
    assert_eq!(filters[0].op, FilterOp::NotIlike);
}

#[test]
fn quantified_eq_any_literal_array_lowers_to_in_while_all_stays_expr() {
    let any_eq = SqlExpr::QuantifiedCompare {
        left: Box::new(SqlExpr::Column {
            table: None,
            name: "id".into(),
        }),
        op: nodedb_sql::types::BinaryOp::Eq,
        all: false,
        right: Box::new(SqlExpr::ArrayLiteral(vec![
            SqlExpr::Literal(SqlValue::Int(1)),
            SqlExpr::Literal(SqlValue::Int(3)),
        ])),
    };
    let lowered = sql_expr_to_scan_filters(&any_eq);
    assert_eq!(lowered.len(), 1);
    assert_eq!(lowered[0].op, FilterOp::In);
    assert_eq!(lowered[0].field, "id");

    let all_ne = SqlExpr::QuantifiedCompare {
        left: Box::new(SqlExpr::Column {
            table: None,
            name: "id".into(),
        }),
        op: nodedb_sql::types::BinaryOp::Ne,
        all: true,
        right: Box::new(SqlExpr::ArrayLiteral(vec![SqlExpr::Literal(
            SqlValue::Int(1),
        )])),
    };
    let all_lowered = sql_expr_to_scan_filters(&all_ne);
    assert_eq!(all_lowered.len(), 1);
    assert_eq!(all_lowered[0].op, FilterOp::Expr);
}

#[test]
fn logical_not_lowers_to_filter_op_not() {
    let not_in = SqlExpr::UnaryOp {
        op: nodedb_sql::types::UnaryOp::Not,
        expr: Box::new(SqlExpr::InList {
            expr: Box::new(SqlExpr::Column {
                table: None,
                name: "w".into(),
            }),
            list: vec![
                SqlExpr::Literal(SqlValue::Int(1)),
                SqlExpr::Literal(SqlValue::Null),
            ],
            negated: false,
        }),
    };
    let lowered = sql_expr_to_scan_filters(&not_in);
    assert_eq!(lowered.len(), 1);
    assert_eq!(lowered[0].op, FilterOp::Not);
    assert_eq!(lowered[0].clauses.len(), 1);
    assert_eq!(lowered[0].clauses[0][0].op, FilterOp::In);
}

#[test]
fn like_with_escape_falls_back_to_expr_filter() {
    for case_insensitive in [false, true] {
        let expr = SqlExpr::Like {
            expr: Box::new(SqlExpr::Column {
                table: None,
                name: "name".into(),
            }),
            pattern: Box::new(SqlExpr::Literal(SqlValue::String("50!%".into()))),
            escape: Some(SqlValue::String("!".into())),
            negated: false,
            case_insensitive,
        };
        let filters = sql_expr_to_scan_filters(&expr);
        assert_eq!(filters.len(), 1);
        assert_eq!(filters[0].op, FilterOp::Expr);
        let Some(crate::bridge::expr_eval::SqlExpr::Function { args, .. }) =
            filters[0].expr.as_ref()
        else {
            panic!("expected Function expr filter");
        };
        assert_eq!(args.len(), 3);
    }
}
