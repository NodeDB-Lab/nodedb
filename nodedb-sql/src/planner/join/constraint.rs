// SPDX-License-Identifier: Apache-2.0

//! ON-clause / USING-clause extraction: equi-join keys + non-equi residual.

use sqlparser::ast;

use crate::error::{Result, SqlError};
use crate::parser::normalize::normalize_ident;
use crate::planner::predicate_coerce::coerce_predicate_literals;
use crate::resolver::ColumnScope;
use crate::resolver::columns::{BareColumn, ColumnNaming, TableScope};
use crate::resolver::expr::convert_expr;
use crate::types::*;

/// (join_type, equi_keys, non-equi condition)
pub(super) type JoinSpec = (JoinType, Vec<(String, String)>, Option<SqlExpr>);

/// Extract join type, equi-join keys, and non-equi condition.
///
/// `right_ids` holds the normalized table/alias identifiers of the right-side
/// relation being joined; its first element is used as the `USING` lookup target.
pub(super) fn extract_join_spec(
    op: &ast::JoinOperator,
    scope: &TableScope,
    right_ids: &[String],
) -> Result<JoinSpec> {
    let (join_type, constraint) = match op {
        ast::JoinOperator::Inner(constraint) | ast::JoinOperator::Join(constraint) => {
            (JoinType::Inner, constraint)
        }
        ast::JoinOperator::Left(constraint) | ast::JoinOperator::LeftOuter(constraint) => {
            (JoinType::Left, constraint)
        }
        ast::JoinOperator::Right(constraint) | ast::JoinOperator::RightOuter(constraint) => {
            (JoinType::Right, constraint)
        }
        ast::JoinOperator::FullOuter(constraint) => (JoinType::Full, constraint),
        // `CROSS JOIN` takes no ON or USING clause: every left row pairs
        // with every right row.
        ast::JoinOperator::CrossJoin(ast::JoinConstraint::None) => {
            return Ok((JoinType::Cross, Vec::new(), None));
        }
        ast::JoinOperator::CrossJoin(constraint) => (JoinType::Cross, constraint),
        ast::JoinOperator::Semi(constraint) | ast::JoinOperator::LeftSemi(constraint) => {
            (JoinType::Semi, constraint)
        }
        ast::JoinOperator::Anti(constraint) | ast::JoinOperator::LeftAnti(constraint) => {
            (JoinType::Anti, constraint)
        }
        _ => {
            return Err(SqlError::Unsupported {
                detail: format!("join type: {op:?}"),
            });
        }
    };
    let (keys, cond) = extract_join_constraint(constraint, scope, right_ids)?;
    Ok((join_type, keys, cond))
}

/// (equi_keys, non-equi condition)
type JoinConstraintResult = (Vec<(String, String)>, Option<SqlExpr>);

fn extract_join_constraint(
    constraint: &ast::JoinConstraint,
    scope: &TableScope,
    right_ids: &[String],
) -> Result<JoinConstraintResult> {
    match constraint {
        ast::JoinConstraint::On(expr) => {
            let mut keys = Vec::new();
            let mut non_equi = Vec::new();
            extract_equi_keys(expr, &mut keys, &mut non_equi, scope, right_ids)?;
            let cond = if non_equi.is_empty() {
                None
            } else {
                let mut combined = convert_expr(&non_equi[0], &ColumnScope::Relations(scope))?;
                for pred in &non_equi[1..] {
                    combined = SqlExpr::BinaryOp {
                        left: Box::new(combined),
                        op: crate::types::BinaryOp::And,
                        right: Box::new(convert_expr(pred, &ColumnScope::Relations(scope))?),
                    };
                }
                // A non-equi ON predicate is evaluated per candidate pair by
                // the same comparison the WHERE path uses, so its literals
                // follow the same declared-instant rule.
                coerce_predicate_literals(&mut combined, scope)?;
                Some(combined)
            };
            Ok((keys, cond))
        }
        // `USING (k)` names `k` on both sides, so it is not an ambiguous
        // bare reference. Each side reads its own `k` before the rows merge.
        ast::JoinConstraint::Using(columns) => {
            let right_ref = right_ids.first().map(String::as_str);
            let keys = columns
                .iter()
                .map(|c| {
                    let name = crate::parser::normalize::normalize_object_name_checked(c)?;
                    scope.check_using_column(right_ref, &name)?;
                    Ok((name.clone(), name))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok((keys, None))
        }
        ast::JoinConstraint::Natural => Err(SqlError::Unsupported {
            detail: "NATURAL JOIN is not supported; use explicit ON or USING clause".into(),
        }),
        ast::JoinConstraint::None => Err(SqlError::Unsupported {
            detail: "implicit cross join (no ON/USING clause) is not supported".into(),
        }),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeySide {
    Left,
    Right,
    Unqualified,
}

fn classify_key_side(key: &str, right_ids: &[String]) -> KeySide {
    match key.rsplit_once('.') {
        Some((qualifier, _)) => {
            if right_ids.iter().any(|id| id == qualifier) {
                KeySide::Right
            } else {
                KeySide::Left
            }
        }
        None => KeySide::Unqualified,
    }
}

/// Classify a resolved equality `lk = rk` as either an oriented cross-side
/// equi-join pair `Ok(Some((left, right)))` or a same-side predicate `Ok(None)`.
fn orient_cross_side_pair(
    lk: String,
    rk: String,
    right_ids: &[String],
) -> Option<(String, String)> {
    match (
        classify_key_side(&lk, right_ids),
        classify_key_side(&rk, right_ids),
    ) {
        // Same-side equality (`b.u = b.v` or `a.x = a.y`) compares two columns
        // from one join input and must stay a predicate, not a hash key.
        (KeySide::Right, KeySide::Right) | (KeySide::Left, KeySide::Left) => None,
        (KeySide::Left, KeySide::Right)
        | (KeySide::Unqualified, KeySide::Right)
        | (KeySide::Left, KeySide::Unqualified) => Some((lk, rk)),
        (KeySide::Right, KeySide::Left)
        | (KeySide::Right, KeySide::Unqualified)
        | (KeySide::Unqualified, KeySide::Left) => Some((rk, lk)),
        (KeySide::Unqualified, KeySide::Unqualified) => {
            if lk == rk {
                None
            } else {
                Some((lk, rk))
            }
        }
    }
}

fn extract_equi_keys(
    expr: &ast::Expr,
    keys: &mut Vec<(String, String)>,
    non_equi: &mut Vec<ast::Expr>,
    scope: &TableScope,
    right_ids: &[String],
) -> Result<()> {
    match expr {
        ast::Expr::Nested(inner) => extract_equi_keys(inner, keys, non_equi, scope, right_ids),
        ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::And,
            right,
        } => {
            extract_equi_keys(left, keys, non_equi, scope, right_ids)?;
            extract_equi_keys(right, keys, non_equi, scope, right_ids)
        }
        ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::Eq,
            right,
        } => {
            if let (Some(l), Some(r)) = (extract_col_ref(left), extract_col_ref(right)) {
                let lk = resolve_join_key(scope, l)?;
                let rk = resolve_join_key(scope, r)?;
                if let Some(pair) = orient_cross_side_pair(lk, rk, right_ids) {
                    keys.push(pair);
                } else {
                    non_equi.push(expr.clone());
                }
            } else {
                non_equi.push(expr.clone());
            }
            Ok(())
        }
        _ => {
            non_equi.push(expr.clone());
            Ok(())
        }
    }
}

/// Check a join key, qualified or bare, against `scope` and return it in the
/// form the join reads.
///
/// A qualified key is kept as written. Over a join's merged rows, a bare key
/// is qualified with the relation that owns it, as written-qualified keys
/// are, so it orients to its side and an ambiguous one is refused.
fn resolve_join_key(scope: &TableScope, key: String) -> Result<String> {
    if let Some((table, column)) = key.rsplit_once('.') {
        scope.check_name(Some(table), column)?;
        return Ok(key);
    }
    let owner = scope.resolve_bare(&key)?;
    Ok(match (scope.column_naming(), owner) {
        (ColumnNaming::JoinRow, BareColumn::Relation(table)) => {
            format!("{}.{key}", table.ref_name())
        }
        (ColumnNaming::JoinWriteRow, BareColumn::Relation(_)) => {
            match scope.bare_column_qualifier(&key)? {
                Some(qualifier) => format!("{qualifier}.{key}"),
                None => key,
            }
        }
        (
            ColumnNaming::JoinRow | ColumnNaming::JoinWriteRow,
            BareColumn::Output | BareColumn::Outer,
        )
        | (ColumnNaming::AsWritten | ColumnNaming::OutputRow, _) => key,
    })
}

fn extract_col_ref(expr: &ast::Expr) -> Option<String> {
    match expr {
        ast::Expr::Identifier(ident) => Some(normalize_ident(ident)),
        // Two-part: table.column — preserve the qualified form as the join key.
        ast::Expr::CompoundIdentifier(parts) if parts.len() == 2 => Some(format!(
            "{}.{}",
            normalize_ident(&parts[0]),
            normalize_ident(&parts[1])
        )),
        // Reject by returning None; non_equi evaluation then refuses it.
        ast::Expr::CompoundIdentifier(_) => None,
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_side_equality_is_not_treated_as_equi_key() {
        let right = vec!["b".to_string()];
        assert_eq!(
            orient_cross_side_pair("b.u".into(), "b.v".into(), &right),
            None
        );
        assert_eq!(
            orient_cross_side_pair("a.x".into(), "a.y".into(), &right),
            None
        );
        assert_eq!(
            orient_cross_side_pair("b.aid".into(), "a.id".into(), &right),
            Some(("a.id".into(), "b.aid".into()))
        );
        assert_eq!(
            orient_cross_side_pair("a.id".into(), "b.aid".into(), &right),
            Some(("a.id".into(), "b.aid".into()))
        );
    }
}
