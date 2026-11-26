// SPDX-License-Identifier: BUSL-1.1

//! The inner ORDER BY of a LATERAL join, bound to one outer row.
//!
//! A sort key names inner columns unqualified and outer columns by their
//! qualifier. The inner scan reads only inner rows, so each outer column
//! becomes the outer row's value before the scan sorts and cuts its rows.

use nodedb_physical::physical_plan::SortKeySpec;
use nodedb_query::expr::SqlExpr;

use super::shared::{OuterRow, extract_outer_field};

/// `keys` with each outer column replaced by `outer`'s value.
///
/// A qualified column names an outer field. A column qualified by
/// `outer_alias` reads the outer row's bare field. Any other qualified column
/// reads the outer row's field of that full name, as a merged outer row
/// keys it. A field the outer row lacks reads NULL.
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

/// Whether any key reads an outer column, which a qualified name marks.
pub(super) fn sort_keys_read_outer(keys: &[SortKeySpec]) -> bool {
    keys.iter().any(|key| reads_outer(&key.expr))
}

fn reads_outer(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Column(name) => name.contains('.'),
        SqlExpr::Literal(_) | SqlExpr::OldColumn(_) | SqlExpr::ExcludedColumn(_) => false,
        SqlExpr::BinaryOp { left, right, .. } => reads_outer(left) || reads_outer(right),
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

fn bind_outer_columns(
    expr: &SqlExpr,
    outer: &OuterRow,
    outer_alias: &str,
) -> crate::Result<SqlExpr> {
    let bind = |e: &SqlExpr| bind_outer_columns(e, outer, outer_alias);
    let bind_box = |e: &SqlExpr| bind(e).map(Box::new);
    Ok(match expr {
        SqlExpr::Column(name) if name.contains('.') => {
            let field = name
                .strip_prefix(outer_alias)
                .and_then(|rest| rest.strip_prefix('.'))
                .unwrap_or(name);
            SqlExpr::Literal(
                extract_outer_field(outer, field)?.unwrap_or(nodedb_types::Value::Null),
            )
        }
        SqlExpr::Column(_)
        | SqlExpr::Literal(_)
        | SqlExpr::OldColumn(_)
        | SqlExpr::ExcludedColumn(_) => expr.clone(),
        SqlExpr::BinaryOp { left, op, right } => SqlExpr::BinaryOp {
            left: bind_box(left)?,
            op: *op,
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

    #[test]
    fn an_outer_column_binds_to_the_outer_value() {
        let keys = [key(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column("amount".into())),
            op: nodedb_query::expr::BinaryOp::Sub,
            right: Box::new(SqlExpr::Column("u.target".into())),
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
        let missing = [key(SqlExpr::Column("u.absent".into()))];
        let bound = bind_outer_sort_keys(&missing, &outer_row(7), "u").expect("bind");
        assert_eq!(bound[0].expr, SqlExpr::Literal(Value::Null));
    }
}
