// SPDX-License-Identifier: Apache-2.0

//! UNION / UNION ALL planning.

use sqlparser::ast::{self, SetExpr, SetOperator, SetQuantifier};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::types::*;

/// One `UNION`, `INTERSECT` or `EXCEPT` of two set expressions.
pub struct SetOperation<'a> {
    pub op: &'a SetOperator,
    pub left: &'a SetExpr,
    pub right: &'a SetExpr,
    pub quantifier: &'a SetQuantifier,
}

/// Plan a UNION / UNION ALL / INTERSECT / EXCEPT operation.
///
/// `statement_output` says whether the set operation's rows are the
/// statement's result. Each branch then produces result rows too, so its
/// SELECT list may call a sequence accessor. The set-operation resolver
/// evaluates each branch's Control-Plane entries over that branch's rows.
pub fn plan_set_operation(
    set: SetOperation<'_>,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
    statement_output: bool,
) -> Result<SqlPlan> {
    let SetOperation {
        op,
        left,
        right,
        quantifier,
    } = set;
    crate::planner::compare_type::refuse_unlike_branches(
        &op.to_string(),
        left,
        right,
        catalog,
        functions,
        temporal,
    )?;
    let left_plan = plan_set_expr(left, catalog, functions, temporal, statement_output)?;
    let right_plan = plan_set_expr(right, catalog, functions, temporal, statement_output)?;

    match op {
        SetOperator::Union => {
            let distinct = union_distinct(quantifier)?;
            Ok(SqlPlan::Union {
                inputs: vec![left_plan, right_plan],
                distinct,
            })
        }
        SetOperator::Intersect => {
            let all = set_op_all("INTERSECT", quantifier)?;
            Ok(SqlPlan::Intersect {
                left: Box::new(left_plan),
                right: Box::new(right_plan),
                all,
            })
        }
        SetOperator::Except => {
            let all = set_op_all("EXCEPT", quantifier)?;
            Ok(SqlPlan::Except {
                left: Box::new(left_plan),
                right: Box::new(right_plan),
                all,
            })
        }
        _ => Err(SqlError::Unsupported {
            detail: format!("set operation: {op}"),
        }),
    }
}

fn union_distinct(quantifier: &SetQuantifier) -> Result<bool> {
    match quantifier {
        SetQuantifier::Distinct | SetQuantifier::None => Ok(true),
        SetQuantifier::All => Ok(false),
        other => Err(SqlError::Unsupported {
            detail: format!("UNION quantifier: {other}"),
        }),
    }
}

fn set_op_all(op: &str, quantifier: &SetQuantifier) -> Result<bool> {
    match quantifier {
        SetQuantifier::All => Ok(true),
        SetQuantifier::Distinct | SetQuantifier::None => Ok(false),
        other => Err(SqlError::Unsupported {
            detail: format!("{op} quantifier: {other}"),
        }),
    }
}

fn plan_set_expr(
    expr: &SetExpr,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
    statement_output: bool,
) -> Result<SqlPlan> {
    match expr {
        SetExpr::Select(select) => {
            // Wrap in a dummy Query to reuse the query planner.
            let query = ast::Query {
                with: None,
                body: Box::new(SetExpr::Select(select.clone())),
                order_by: None,
                limit_clause: None,
                fetch: None,
                locks: Vec::new(),
                for_clause: None,
                settings: None,
                format_clause: None,
                pipe_operators: Vec::new(),
            };
            if statement_output {
                super::select::plan_statement_query(&query, catalog, functions, temporal)
            } else {
                super::select::plan_nested_arm(&query, catalog, functions, temporal)
            }
        }
        SetExpr::SetOperation {
            op,
            left,
            right,
            set_quantifier,
        } => plan_set_operation(
            SetOperation {
                op,
                left,
                right,
                quantifier: set_quantifier,
            },
            catalog,
            functions,
            temporal,
            statement_output,
        ),
        // An arm in parentheses is a query of its own, with its own ORDER BY,
        // LIMIT and OFFSET.
        SetExpr::Query(query) => {
            if statement_output {
                super::select::plan_statement_query(query, catalog, functions, temporal)
            } else {
                super::select::plan_nested_arm(query, catalog, functions, temporal)
            }
        }
        _ => Err(SqlError::Unsupported {
            detail: format!("set expression: {expr}"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_quantifiers_reject_unsupported_variants() {
        assert!(union_distinct(&SetQuantifier::Distinct).unwrap());
        assert!(union_distinct(&SetQuantifier::None).unwrap());
        assert!(!union_distinct(&SetQuantifier::All).unwrap());
        assert!(set_op_all("INTERSECT", &SetQuantifier::All).unwrap());
        assert!(!set_op_all("INTERSECT", &SetQuantifier::Distinct).unwrap());
        assert!(!set_op_all("EXCEPT", &SetQuantifier::None).unwrap());

        for q in [
            SetQuantifier::ByName,
            SetQuantifier::AllByName,
            SetQuantifier::DistinctByName,
        ] {
            assert!(matches!(
                union_distinct(&q),
                Err(SqlError::Unsupported { .. })
            ));
            assert!(matches!(
                set_op_all("INTERSECT", &q),
                Err(SqlError::Unsupported { .. })
            ));
            assert!(matches!(
                set_op_all("EXCEPT", &q),
                Err(SqlError::Unsupported { .. })
            ));
        }
    }
}
