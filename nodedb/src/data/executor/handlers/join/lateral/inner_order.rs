// SPDX-License-Identifier: BUSL-1.1

//! The inner ORDER BY of a LATERAL join, bound to one outer row.
//!
//! A sort key names inner columns unqualified and outer columns by their
//! marked qualifier. The inner scan reads only inner rows, so each outer
//! column becomes the outer row's value before the scan sorts and cuts its
//! rows.

use nodedb_physical::physical_plan::SortKeySpec;
use nodedb_query::expr::SqlExpr;

use super::shared::{OuterRow, extract_outer_field, outer_field};

/// `keys` with each outer column replaced by `outer`'s value.
///
/// A column under the marked outer qualifier names an outer field, and
/// [`outer_field`] reads its key. Every other column is an inner column and
/// stays. A field the outer row lacks reads NULL.
pub(super) fn bind_outer_sort_keys(
    keys: &[SortKeySpec],
    outer: &OuterRow,
    outer_alias: &str,
) -> crate::Result<Vec<SortKeySpec>> {
    keys.iter()
        .map(|key| {
            Ok(SortKeySpec {
                expr: bind_outer_columns(&key.expr, outer, outer_alias)?,
                ascending: key.ascending,
                nulls_first: key.nulls_first,
            })
        })
        .collect()
}

/// Whether any key reads an outer column.
pub(super) fn sort_keys_read_outer(keys: &[SortKeySpec]) -> bool {
    keys.iter().any(|key| reads_outer(&key.expr))
}

fn reads_outer(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Column(name) => nodedb_query::working_field::lateral_outer_column(name).is_some(),
        SqlExpr::Literal(_) | SqlExpr::OldColumn(_) | SqlExpr::ExcludedColumn(_) => false,
        SqlExpr::BinaryOp { left, right, .. } | SqlExpr::QuantifiedCompare { left, right, .. } => {
            reads_outer(left) || reads_outer(right)
        }
        SqlExpr::Negate(inner) | SqlExpr::Cast { expr: inner, .. } => reads_outer(inner),
        SqlExpr::IsNull { expr: inner, .. } => reads_outer(inner),
        SqlExpr::Function { args, .. } | SqlExpr::Coalesce(args) => args.iter().any(reads_outer),
        SqlExpr::Case {
            operand,
            when_thens,
            else_expr,
        } => {
            operand.as_deref().is_some_and(reads_outer)
                || when_thens
                    .iter()
                    .any(|(when, then)| reads_outer(when) || reads_outer(then))
                || else_expr.as_deref().is_some_and(reads_outer)
        }
        SqlExpr::NullIf(a, b) => reads_outer(a) || reads_outer(b),
    }
}

/// `expr` with each outer column replaced by `outer`'s value.
pub(super) fn bind_outer_columns(
    expr: &SqlExpr,
    outer: &OuterRow,
    outer_alias: &str,
) -> crate::Result<SqlExpr> {
    let bind = |e: &SqlExpr| bind_outer_columns(e, outer, outer_alias);
    let bind_box = |e: &SqlExpr| bind(e).map(Box::new);
    Ok(match expr {
        SqlExpr::Column(name) => match outer_field(name, outer_alias) {
            Some(field) => SqlExpr::Literal(
                extract_outer_field(outer, field)?.unwrap_or(nodedb_types::Value::Null),
            ),
            None => expr.clone(),
        },
        SqlExpr::Literal(_) | SqlExpr::OldColumn(_) | SqlExpr::ExcludedColumn(_) => expr.clone(),
        SqlExpr::BinaryOp { left, op, right } => SqlExpr::BinaryOp {
            left: bind_box(left)?,
            op: *op,
            right: bind_box(right)?,
        },
        SqlExpr::QuantifiedCompare {
            left,
            op,
            all,
            right,
        } => SqlExpr::QuantifiedCompare {
            left: bind_box(left)?,
            op: *op,
            all: *all,
            right: bind_box(right)?,
        },
        SqlExpr::Negate(inner) => SqlExpr::Negate(bind_box(inner)?),
        SqlExpr::Function { name, args } => SqlExpr::Function {
            name: name.clone(),
            args: args.iter().map(bind).collect::<crate::Result<_>>()?,
        },
        SqlExpr::Cast {
            expr: inner,
            to_type,
        } => SqlExpr::Cast {
            expr: bind_box(inner)?,
            to_type: *to_type,
        },
        SqlExpr::Case {
            operand,
            when_thens,
            else_expr,
        } => SqlExpr::Case {
            operand: operand.as_deref().map(bind_box).transpose()?,
            when_thens: when_thens
                .iter()
                .map(|(when, then)| Ok((bind(when)?, bind(then)?)))
                .collect::<crate::Result<_>>()?,
            else_expr: else_expr.as_deref().map(bind_box).transpose()?,
        },
        SqlExpr::Coalesce(args) => {
            SqlExpr::Coalesce(args.iter().map(bind).collect::<crate::Result<_>>()?)
        }
        SqlExpr::NullIf(a, b) => SqlExpr::NullIf(bind_box(a)?, bind_box(b)?),
        SqlExpr::IsNull {
            expr: inner,
            negated,
        } => SqlExpr::IsNull {
            expr: bind_box(inner)?,
            negated: *negated,
        },
    })
}

#[cfg(test)]
mod tests {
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
}
