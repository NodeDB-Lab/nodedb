use super::*;
use nodedb_sql::types::{BinaryOp, SqlValue};

fn column(table: &str, name: &str) -> SqlExpr {
    SqlExpr::Column {
        table: Some(table.into()),
        name: name.into(),
    }
}

fn agg(function: &str, arg: SqlExpr) -> AggregateExpr {
    AggregateExpr {
        function: function.into(),
        args: vec![arg],
        alias: format!("{function}(x)"),
        distinct: false,
        grouping_col_index: None,
        filter_text: None,
        arg_text: None,
    }
}

#[test]
fn qualified_group_key_reads_the_qualified_field_under_its_bare_name() {
    let specs = group_by_to_specs(&[column("c", "region")], InputFieldNames::Qualified);
    assert_eq!(specs[0].field.as_deref(), Some("c.region"));
    assert_eq!(specs[0].output_name, "region");
    assert!(specs[0].expr.is_none());
}

#[test]
fn bare_group_key_reads_the_bare_field() {
    let specs = group_by_to_specs(&[column("c", "region")], InputFieldNames::Bare);
    assert_eq!(specs[0].field.as_deref(), Some("region"));
    assert_eq!(specs[0].output_name, "region");
}

#[test]
fn qualified_aggregate_argument_reads_the_qualified_field() {
    let spec = agg_expr_to_spec_over(
        &agg("sum", column("o", "amount")),
        InputFieldNames::Qualified,
    )
    .expect("sum is a generic aggregate");
    assert_eq!(spec.field, "o.amount");
}

#[test]
fn qualified_computed_argument_reads_qualified_columns() {
    let arg = SqlExpr::BinaryOp {
        left: Box::new(column("o", "amount")),
        op: BinaryOp::Mul,
        right: Box::new(SqlExpr::Literal(SqlValue::Int(2))),
    };
    let spec = agg_expr_to_spec_over(&agg("sum", arg), InputFieldNames::Qualified)
        .expect("sum is a generic aggregate");
    let Some(crate::bridge::expr_eval::SqlExpr::BinaryOp { left, .. }) = spec.expr else {
        panic!("expected a computed argument");
    };
    assert!(matches!(
        *left,
        crate::bridge::expr_eval::SqlExpr::Column(ref name) if name == "o.amount"
    ));
}

#[test]
fn alias_differing_only_in_case_keeps_user_alias() {
    let mut expr = agg("sum", column("o", "amount"));
    expr.alias = "SUM(X)".into();
    let spec = agg_expr_to_spec_over(&expr, InputFieldNames::Bare).expect("sum spec");
    assert_eq!(spec.alias, "sum(o.amount)");
    assert_eq!(spec.user_alias.as_deref(), Some("SUM(X)"));

    let mut exact = agg("sum", column("o", "amount"));
    exact.alias = "SUM(AMOUNT)".into();
    let spec = agg_expr_to_spec_over(&exact, InputFieldNames::Bare).expect("sum spec");
    assert_eq!(spec.alias, "sum(o.amount)");
    assert_eq!(spec.user_alias.as_deref(), Some("SUM(AMOUNT)"));
}
