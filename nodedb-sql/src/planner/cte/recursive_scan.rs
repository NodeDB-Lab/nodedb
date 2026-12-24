// SPDX-License-Identifier: Apache-2.0

//! Entry point and collection-backed recursive-scan planning for
//! `WITH RECURSIVE` CTEs.

use sqlparser::ast::{self, Query, SetExpr};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::reserved::check_ast_identifier;
use crate::types::*;

use super::recursive_anchor::{ArmContext, ArmOutput, OutputColumn, plan_anchor};
use super::recursive_arm::{plan_arm, reads_whole_rows};
use super::recursive_value::plan_recursive_value;
use super::validate::validate_self_ref_count;

/// Default maximum recursion depth for WITH RECURSIVE queries.
pub const DEFAULT_MAX_RECURSION_DEPTH: usize = 1000;

/// Plan a WITH RECURSIVE query.
///
/// Dispatches to either `plan_recursive_scan` (collection-backed) or
/// `plan_recursive_value` (pure expression / value-generating) based on
/// whether the anchor arm references a real collection.
pub fn plan_recursive_cte(
    query: &Query,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<SqlPlan> {
    let with = query.with.as_ref().ok_or_else(|| SqlError::Parse {
        detail: "expected WITH clause".into(),
    })?;

    let cte = with.cte_tables.first().ok_or_else(|| SqlError::Parse {
        detail: "empty WITH clause".into(),
    })?;

    let cte_name = check_ast_identifier(&cte.alias.name)?;
    let declared_columns: Vec<String> = cte
        .alias
        .columns
        .iter()
        .map(|column| check_ast_identifier(&column.name))
        .collect::<Result<_>>()?;

    let cte_query = &cte.query;
    refuse_definition_clauses(cte_query)?;

    // Validate set operator: only UNION / UNION ALL permitted.
    let (left, right, set_quantifier) = match &*cte_query.body {
        SetExpr::SetOperation {
            op: ast::SetOperator::Union,
            left,
            right,
            set_quantifier,
        } => (left, right, set_quantifier),
        SetExpr::SetOperation { op, .. } => {
            return Err(SqlError::InvalidRecursiveSetOp {
                op: format!("{op}"),
            });
        }
        _ => {
            return Err(SqlError::InvalidRecursiveSetOp {
                op: "non-set-operation".into(),
            });
        }
    };

    // Validate every relation name and alias before any branch-planning
    // fallback. Recursive planning intentionally interprets some planning
    // failures as working-table references, so identifier failures must be
    // rejected first rather than swallowed by that fallback.
    validate_relation_identifiers(left)?;
    validate_relation_identifiers(right)?;

    // Validate self-reference count in the recursive arm.
    validate_self_ref_count(right, &cte_name)?;

    let distinct = !matches!(set_quantifier, ast::SetQuantifier::All);

    let ctx = ArmContext {
        cte_name: &cte_name,
        declared_columns: &declared_columns,
        catalog,
        functions,
        temporal,
    };
    // Classify value-generating anchors syntactically. Never reinterpret a
    // planning error as a different CTE shape: doing so would swallow invalid
    // relation names and other fail-closed planner errors.
    let anchor_select = match left.as_ref() {
        SetExpr::Select(select) if !select.from.is_empty() => select,
        _ => return plan_recursive_value(ctx, left, right, distinct),
    };
    let SetExpr::Select(arm_select) = right.as_ref() else {
        return Err(SqlError::FeatureNotSupported {
            detail: "the recursive arm of WITH RECURSIVE must be one SELECT".into(),
        });
    };
    plan_recursive_scan(ctx, anchor_select, arm_select, distinct)
}

fn validate_relation_identifiers(expr: &SetExpr) -> Result<()> {
    match expr {
        SetExpr::Select(select) => {
            for from in &select.from {
                validate_table_factor(&from.relation)?;
                for join in &from.joins {
                    validate_table_factor(&join.relation)?;
                }
            }
            Ok(())
        }
        SetExpr::SetOperation { left, right, .. } => {
            validate_relation_identifiers(left)?;
            validate_relation_identifiers(right)
        }
        SetExpr::Query(query) => validate_query_identifiers(query),
        _ => Ok(()),
    }
}

fn validate_query_identifiers(query: &Query) -> Result<()> {
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            check_ast_identifier(&cte.alias.name)?;
            for column in &cte.alias.columns {
                check_ast_identifier(&column.name)?;
            }
            validate_query_identifiers(&cte.query)?;
        }
    }
    validate_relation_identifiers(&query.body)
}

fn validate_table_factor(factor: &ast::TableFactor) -> Result<()> {
    match factor {
        ast::TableFactor::Table { .. } => {
            crate::parser::normalize::table_name_from_factor(factor)?;
            Ok(())
        }
        ast::TableFactor::Derived {
            subquery, alias, ..
        } => {
            if let Some(alias) = alias {
                crate::reserved::check_ast_identifier(&alias.name)?;
            }
            validate_query_identifiers(subquery)
        }
        _ => Ok(()),
    }
}

// ── Collection-backed recursive scan ─────────────────────────────────────────

fn plan_recursive_scan(
    ctx: ArmContext<'_>,
    anchor_select: &ast::Select,
    arm_select: &ast::Select,
    distinct: bool,
) -> Result<SqlPlan> {
    // A recursion reads the versions of one system time. It has no valid-time
    // column to filter on in the joined row.
    if !matches!(ctx.temporal.valid_time, crate::ValidTime::Any) {
        return Err(SqlError::FeatureNotSupported {
            detail: "FOR VALID_TIME with WITH RECURSIVE is not supported. \
                     Filter on _ts_valid_from and _ts_valid_until instead"
                .into(),
        });
    }
    // Each step joins one version of a row, so a read of every version has
    // no state to recurse over.
    if ctx.temporal.system_time == nodedb_types::SystemTimeScope::AllVersions {
        return Err(SqlError::FeatureNotSupported {
            detail: "AS OF SYSTEM TIME NULL with WITH RECURSIVE is not supported. \
                     Name one system time"
                .into(),
        });
    }
    let whole_rows = reads_whole_rows(arm_select, ctx.cte_name);
    let anchor = plan_anchor(ctx, anchor_select, whole_rows)?;
    let arm = plan_arm(ctx, arm_select, &anchor)?;
    let projection = match anchor.output {
        ArmOutput::WholeRows => vec![Projection::Star],
        ArmOutput::Columns(columns) => columns.into_iter().map(anchor_item).collect(),
    };
    Ok(SqlPlan::RecursiveScan(RecursiveScanPlan {
        collection: anchor.table.name,
        base_filters: anchor.filters,
        recursive_filters: arm.collection_filters,
        join_link: Some(arm.link),
        max_iterations: DEFAULT_MAX_RECURSION_DEPTH,
        distinct,
        // No LIMIT returns every row of the recursion; an explicit LIMIT
        // overwrites this. The recursion depth is bounded by
        // `max_iterations`, which fails loudly when passed.
        limit: usize::MAX,
        projection,
        step: arm.step,
        temporal: ctx.temporal,
    }))
}

/// The projection entry of an anchor column. A column that keeps its stored
/// name is a plain column, so its declared type and its redaction rule
/// follow it.
fn anchor_item(column: OutputColumn) -> Projection {
    match &column.expr {
        SqlExpr::Column { table: None, name } if *name == column.name => {
            Projection::Column(column.name)
        }
        _ => Projection::Computed {
            expr: column.expr,
            alias: column.name,
        },
    }
}

/// The recursion reads the definition's body alone, so a clause after the
/// body has no effect. Refuse it.
fn refuse_definition_clauses(definition: &Query) -> Result<()> {
    let clause = if definition.order_by.is_some() {
        "ORDER BY"
    } else if definition.limit_clause.is_some() {
        "LIMIT / OFFSET"
    } else if definition.fetch.is_some() {
        "FETCH"
    } else if !definition.locks.is_empty() {
        "FOR UPDATE / FOR SHARE"
    } else {
        return Ok(());
    };
    Err(SqlError::FeatureNotSupported {
        detail: format!(
            "{clause} inside a WITH RECURSIVE definition is not supported. \
             Move it to the query that reads the definition"
        ),
    })
}

/// `select` as a query with no other clause.
pub(super) fn branch_query(select: &ast::Select) -> Query {
    Query {
        with: None,
        body: Box::new(SetExpr::Select(Box::new(select.clone()))),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use crate::error::SqlError;
    use crate::types::EngineType;
    use crate::valid_time::test_catalog::{one, plan};

    #[test]
    fn a_clause_after_a_recursive_body_is_refused() {
        let catalog = one(EngineType::DocumentStrict, false);
        for clause in [
            "ORDER BY n",
            "LIMIT 2",
            "OFFSET 1",
            "FETCH FIRST 2 ROWS ONLY",
        ] {
            let sql = format!(
                "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 6 \
                 {clause}) SELECT n FROM c"
            );
            let planned = plan(&sql, &catalog);
            assert!(
                matches!(planned, Err(SqlError::FeatureNotSupported { .. })),
                "{sql}: {planned:?}"
            );
        }
    }
}
