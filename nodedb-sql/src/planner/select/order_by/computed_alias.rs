// SPDX-License-Identifier: Apache-2.0

//! ORDER BY on a SELECT alias over a single-relation read.
//!
//! A scan sorts its stored rows. A document or timeseries scan sorts before
//! it evaluates the SELECT list, and a Control-Plane entry evaluates after
//! the rows return. A sort key that names a computed alias then reads a
//! column the row does not carry, so every row sorts as NULL and the rows
//! stay unsorted. The key sorts by the entry's expression instead, as
//! `ORDER BY <alias>` means in SQL.

use crate::error::{Result, SqlError};
use crate::types::plan::contains_sequence_accessor;
use crate::types::{Projection, SortKey, SqlExpr, WindowSpec};

/// `keys` with each bare key that names a computed alias of `projection`
/// replaced by that entry's expression.
///
/// A window alias stays: its window function fills the column before the
/// sort runs. An entry that calls a sequence function evaluates only on the
/// Control Plane after the sort, so a key on it is refused.
pub(super) fn sort_by_computed_expressions(
    keys: Vec<SortKey>,
    projection: &[Projection],
    window_functions: &[WindowSpec],
) -> Result<Vec<SortKey>> {
    keys.into_iter()
        .map(|key| {
            let SqlExpr::Column { table: None, name } = &key.expr else {
                return Ok(key);
            };
            if window_functions.iter().any(|spec| &spec.alias == name) {
                return Ok(key);
            }
            let entry = projection.iter().find_map(|p| match p {
                Projection::Computed { expr, alias } if alias == name => Some((expr, false)),
                Projection::CpComputed { expr, alias } if alias == name => Some((expr, true)),
                Projection::Computed { .. }
                | Projection::CpComputed { .. }
                | Projection::Column(_)
                | Projection::Star
                | Projection::QualifiedStar(_) => None,
            });
            match entry {
                None => Ok(key),
                Some((expr, true)) if contains_sequence_accessor(expr) => {
                    Err(SqlError::Unsupported {
                        detail: format!(
                            "ORDER BY names '{name}', which calls a sequence function. The \
                             sequence value exists only after the rows are sorted. Order by a \
                             column instead"
                        ),
                    })
                }
                Some((expr, _)) => Ok(SortKey {
                    expr: expr.clone(),
                    ..key
                }),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::SqlValue;

    fn column(name: &str) -> SqlExpr {
        SqlExpr::Column {
            table: None,
            name: name.into(),
        }
    }

    fn key(name: &str) -> SortKey {
        SortKey {
            expr: column(name),
            ascending: false,
            nulls_first: false,
        }
    }

    #[test]
    fn a_computed_alias_sorts_by_its_expression() {
        let negated = SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Literal(SqlValue::Int(0))),
            op: crate::types::BinaryOp::Sub,
            right: Box::new(column("n")),
        };
        let projection = vec![
            Projection::Computed {
                expr: negated,
                alias: "neg".into(),
            },
            Projection::Star,
        ];
        let keys = sort_by_computed_expressions(vec![key("neg"), key("n")], &projection, &[])
            .expect("keys");
        assert!(matches!(keys[0].expr, SqlExpr::BinaryOp { .. }));
        assert!(!keys[0].ascending);
        assert!(matches!(&keys[1].expr, SqlExpr::Column { name, .. } if name == "n"));
    }

    #[test]
    fn a_sequence_alias_is_refused() {
        let projection = vec![Projection::CpComputed {
            expr: SqlExpr::Function {
                name: "nextval".into(),
                args: vec![SqlExpr::Literal(SqlValue::String("s".into()))],
                distinct: false,
            },
            alias: "n".into(),
        }];
        assert!(matches!(
            sort_by_computed_expressions(vec![key("n")], &projection, &[]),
            Err(SqlError::Unsupported { .. })
        ));
    }
}
