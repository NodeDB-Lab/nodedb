use super::*;
use nodedb_sql::types_expr::{BinaryOp, SqlExpr, SqlValue};

fn column(name: &str) -> SqlExpr {
    SqlExpr::Column {
        table: None,
        name: name.into(),
    }
}

/// A computed item ships the base columns it reads, never the expression,
/// so the shaper evaluates it after redaction with sequence access.
#[test]
fn stored_spec_ships_the_columns_an_expression_reads() {
    let projection = vec![
        Projection::Column("id".into()),
        Projection::CpComputed {
            expr: SqlExpr::BinaryOp {
                left: Box::new(column("score")),
                op: BinaryOp::Add,
                right: Box::new(column("id")),
            },
            alias: "total".into(),
        },
    ];
    let spec = stored_columns_spec(&projection);
    assert_eq!(spec.source_names(), Some(vec!["id".into(), "score".into()]));
    let starred = stored_columns_spec(&[Projection::Column("id".into()), Projection::Star]);
    assert_eq!(starred.columns, ReturningColumns::Star);
}

/// A lone star asks the Data Plane for every stored column.
#[test]
fn spec_for_a_star_is_star() {
    let spec =
        nodedb_sql::planner::returning::returning_spec(&[Projection::Star]).expect("projection");
    assert_eq!(spec.columns, ReturningColumns::Star);
}

#[test]
fn computed_items_keep_expression_order_and_names() {
    let projection = vec![
        Projection::Column("id".into()),
        Projection::CpComputed {
            expr: SqlExpr::BinaryOp {
                left: Box::new(column("score")),
                op: BinaryOp::Add,
                right: Box::new(SqlExpr::Literal(SqlValue::Int(2))),
            },
            alias: "total".into(),
        },
    ];
    let spec = nodedb_sql::planner::returning::returning_spec(&projection).expect("projection");
    assert_eq!(spec.output_names(), Some(vec!["id".into(), "total".into()]));
    let ReturningColumns::Named(items) = spec.columns else {
        panic!("named projection")
    };
    let ReturningItem::Computed { expression, name } = &items[1] else {
        panic!("computed item")
    };
    assert_eq!(name, "total");
    let expr: nodedb_query::expr::SqlExpr = zerompk::from_msgpack(expression).expect("expression");
    let row = nodedb_types::Value::Object(std::collections::HashMap::from([(
        "score".into(),
        nodedb_types::Value::Integer(3),
    )]));
    assert_eq!(
        expr.eval(&row, &nodedb_crs::CrsContext::builtin_only())
            .expect("evaluate"),
        nodedb_types::Value::Integer(5)
    );
}

#[test]
fn output_names_star_returns_none() {
    let spec = ReturningSpec {
        columns: ReturningColumns::Star,
        precommit: None,
    };
    assert!(spec.output_names().is_none());
}

#[test]
fn output_names_named_uses_aliases() {
    let spec = ReturningSpec {
        columns: ReturningColumns::Named(vec![
            ReturningItem::Column {
                name: "id".into(),
                alias: None,
            },
            ReturningItem::Column {
                name: "x".into(),
                alias: Some("val".into()),
            },
        ]),
        precommit: None,
    };
    assert_eq!(
        spec.output_names(),
        Some(vec!["id".to_string(), "val".to_string()])
    );
}
