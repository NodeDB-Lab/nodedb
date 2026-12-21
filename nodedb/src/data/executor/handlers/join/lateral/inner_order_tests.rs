use super::*;
use nodedb_types::Value;

fn outer_row(target: i64) -> OuterRow {
    let fields = [("target".to_string(), Value::Integer(target))]
        .into_iter()
        .collect();
    OuterRow {
        body: zerompk::to_msgpack_vec(&Value::Object(fields)).expect("encode outer row"),
        envelope_id: None,
    }
}

fn key(expr: SqlExpr) -> SortKeySpec {
    SortKeySpec {
        expr,
        ascending: true,
        nulls_first: false,
    }
}

/// The marked name the planner gives outer column `relation.column`.
fn outer(qualified: &str) -> SqlExpr {
    SqlExpr::Column(nodedb_query::working_field::lateral_outer_name(qualified))
}

#[test]
fn an_outer_column_binds_to_the_outer_value() {
    let keys = [key(SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Column("amount".into())),
        op: nodedb_query::expr::BinaryOp::Sub,
        right: Box::new(outer("u.target")),
    })];
    assert!(sort_keys_read_outer(&keys));
    let bound = bind_outer_sort_keys(&keys, &outer_row(7), "u").expect("bind");
    assert_eq!(
        bound[0].expr,
        SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column("amount".into())),
            op: nodedb_query::expr::BinaryOp::Sub,
            right: Box::new(SqlExpr::Literal(Value::Integer(7))),
        }
    );
}

#[test]
fn an_inner_key_stays_and_a_missing_outer_field_is_null() {
    let inner = [key(SqlExpr::Column("amount".into()))];
    assert!(!sort_keys_read_outer(&inner));
    let missing = [key(outer("u.absent"))];
    let bound = bind_outer_sort_keys(&missing, &outer_row(7), "u").expect("bind");
    assert_eq!(bound[0].expr, SqlExpr::Literal(Value::Null));
}

/// An inner column qualified like the outer relation stays inner.
#[test]
fn an_inner_column_named_like_the_outer_relation_stays_inner() {
    let keys = [key(SqlExpr::Column("u.target".into()))];
    assert!(!sort_keys_read_outer(&keys));
    let bound = bind_outer_sort_keys(&keys, &outer_row(7), "u").expect("bind");
    assert_eq!(bound[0].expr, SqlExpr::Column("u.target".into()));
}

/// A merged outer row keys its fields `relation.column`.
#[test]
fn a_merged_outer_row_reads_the_qualified_field() {
    let fields = [("g.target".to_string(), Value::Integer(3))]
        .into_iter()
        .collect();
    let row = OuterRow {
        body: zerompk::to_msgpack_vec(&Value::Object(fields)).expect("encode outer row"),
        envelope_id: None,
    };
    let bound = bind_outer_sort_keys(&[key(outer("g.target"))], &row, "").expect("bind");
    assert_eq!(bound[0].expr, SqlExpr::Literal(Value::Integer(3)));
}
