// SPDX-License-Identifier: Apache-2.0

//! UNION / UNION ALL planning.

use sqlparser::ast::{self, SetExpr, SetOperator, SetQuantifier};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::nested_projection::{evaluate_in_nested_rows, holds_cp_entry};
use crate::planner::select::{body_projection_mut, body_under_column_list, emits_merged_star};
use crate::resolver::derived::infer_subquery_output;
use crate::resolver::row_keys::row_keys;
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
    let arm = |expr| plan_set_expr(expr, op, catalog, functions, temporal, statement_output);
    let left_plan = arm(left)?;
    let right_plan = arm(right)?;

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

/// The plan of the arm `query`, whose rows hold each column by its row key.
///
/// Arms pair their columns by position, and the first one names the rows. So
/// every arm of a nested set operation writes the keys that [`row_keys`]
/// gives, and the query around it reads those keys. An arm of the statement
/// itself does the same for a star over a join. Its other entries stay for
/// the Control Plane, which evaluates them over the rows of the arm.
///
/// An arm with undeclared fields returns its rows as they are, with the value
/// of each renamed column.
fn plan_arm(
    query: &ast::Query,
    op: &SetOperator,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
    statement_output: bool,
) -> Result<SqlPlan> {
    let plan = if statement_output {
        let plan = super::select::plan_statement_query(query, catalog, functions, temporal)?;
        if !emits_merged_star(&plan) || with_later_renames(&plan, false).is_some() {
            return Ok(plan);
        }
        plan
    } else {
        super::select::plan_nested_arm(query, catalog, functions, temporal)?
    };
    let name = format!("{op} branch");
    let (_, output) = infer_subquery_output(catalog, &name, query, None, functions, temporal)?;
    if output.open {
        return Ok(with_later_renames(&plan, true).unwrap_or(plan));
    }
    if output.columns.is_empty() {
        return Ok(plan);
    }
    let keys = row_keys(output.columns.iter().map(|column| column.name.as_str()));
    // An entry reads a column by its name, so the star must write the names.
    let named = keys
        .iter()
        .zip(&output.columns)
        .all(|(key, column)| *key == column.name);
    if named && let Some(plan) = with_later_renames(&plan, false) {
        return Ok(plan);
    }
    body_under_column_list(evaluate_in_nested_rows(plan), &name, &output, &keys)
}

/// `plan` with each renamed column evaluated as its other later entries are,
/// when its SELECT list leaves entries to the set operation. `None` for a list
/// with no such entry. With `lone_renames`, a renamed column beside the star of
/// one relation is such an entry too.
///
/// The set operation masks the rows of the arm and then evaluates these
/// entries, so an entry over a redacted column reads the masked value. Beside
/// a star a renamed column writes no value of its own.
fn with_later_renames(plan: &SqlPlan, lone_renames: bool) -> Option<SqlPlan> {
    let merged = emits_merged_star(plan);
    let mut plan = plan.clone();
    if let SqlPlan::Cte(CtePlan { outer: inner, .. }) = &mut plan {
        **inner = with_later_renames(inner, lone_renames)?;
        return Some(plan);
    }
    if let SqlPlan::Subquery {
        input, projection, ..
    } = &mut plan
        && projection.is_empty()
    {
        **input = with_later_renames(input, lone_renames)?;
        return Some(plan);
    }
    let list = body_projection_mut(&mut plan)?;
    let renames = |item: &Projection| {
        matches!(
            item,
            Projection::Computed {
                expr: SqlExpr::Column { .. },
                ..
            }
        )
    };
    let starred = list.iter().any(|item| matches!(item, Projection::Star));
    if !holds_cp_entry(list) && !(lone_renames && !merged && starred && list.iter().any(renames)) {
        return None;
    }
    for item in list {
        if let Projection::Computed { expr, alias } = item {
            *item = Projection::CpComputed {
                expr: expr.clone(),
                alias: alias.clone(),
            };
        }
    }
    Some(plan)
}

fn plan_set_expr(
    expr: &SetExpr,
    op: &SetOperator,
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
            plan_arm(&query, op, catalog, functions, temporal, statement_output)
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
            plan_arm(query, op, catalog, functions, temporal, statement_output)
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
