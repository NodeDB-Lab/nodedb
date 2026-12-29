// SPDX-License-Identifier: Apache-2.0

//! MERGE `WHEN ... THEN` clause conversion.
//!
//! Every constant an action writes to the target passes the declared-type
//! coercion here, once, the same pass an ordinary `INSERT VALUES` or
//! `UPDATE SET` constant gets. The document-schemaless engine stores the
//! planner's value verbatim, so a constant left uncoerced would reach storage
//! as whatever the author typed: a bare integer under a `TIMESTAMP` column,
//! text under an `INT` column.
//!
//! A literal, a constant `ARRAY[...]`, and a negated literal fold to a value
//! first. A source column reference or a function call is evaluated on the
//! Data Plane against the source row and carries no value at plan time.

use nodedb_crs::CrsContext;
use sqlparser::ast::{
    self, MergeAction, MergeClauseKind as AstMergeClauseKind, MergeInsertKind, MergeUpdateKind,
};

use super::super::assignment_fold::fold_write_constant;
use super::super::ast_helpers::strip_and_convert_filters_with_catalog;
use super::super::declared_type_coerce::coerce_assignments_to_declared_types;
use super::super::dml_helpers::{
    check_declared_float_ranges_in_assignments, check_declared_int_ranges_in_assignments,
    coerce_and_check_rows, convert_assignment_value_expr_with_catalog, is_default_keyword,
    resolve_assignment_default,
};
use crate::catalog::SqlCatalog;
use crate::error::{Result, SqlError};
use crate::parser::normalize::normalize_object_name_checked;
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::types::*;

/// Convert every `WHEN` clause of a MERGE statement.
///
/// `scope` addresses both target and source, `target_scope` the target
/// alone, and `target` carries the declared columns the action constants are
/// coerced against. `catalog` evaluates `DEFAULT` expressions and supplies CRS.
pub(super) fn convert_merge_clauses(
    clauses: &[ast::MergeClause],
    target_ref: &str,
    scope: &TableScope,
    target_scope: &TableScope,
    target: &CollectionInfo,
    catalog: &dyn SqlCatalog,
) -> Result<Vec<MergePlanClause>> {
    clauses
        .iter()
        .map(|c| convert_one_clause(c, target_ref, scope, target_scope, target, catalog))
        .collect()
}

fn convert_one_clause(
    clause: &ast::MergeClause,
    target_ref: &str,
    scope: &TableScope,
    target_scope: &TableScope,
    target: &CollectionInfo,
    catalog: &dyn SqlCatalog,
) -> Result<MergePlanClause> {
    let kind = match clause.clause_kind {
        AstMergeClauseKind::Matched => MergeClauseKind::Matched,
        AstMergeClauseKind::NotMatched | AstMergeClauseKind::NotMatchedByTarget => {
            MergeClauseKind::NotMatched
        }
        AstMergeClauseKind::NotMatchedBySource => MergeClauseKind::NotMatchedBySource,
    };

    let extra_predicate = match &clause.predicate {
        Some(expr) => {
            strip_and_convert_filters_with_catalog(vec![expr.clone()], target_ref, scope, catalog)?
        }
        None => Vec::new(),
    };

    let action = convert_merge_action(&clause.action, scope, target_scope, target, catalog)?;

    Ok(MergePlanClause {
        kind,
        extra_predicate,
        action,
    })
}

/// Convert one `THEN` action, coercing every constant it writes to the
/// declared type of the target column it lands in.
pub(super) fn convert_merge_action(
    action: &MergeAction,
    scope: &TableScope,
    target_scope: &TableScope,
    target: &CollectionInfo,
    catalog: &dyn SqlCatalog,
) -> Result<MergePlanAction> {
    let crs = catalog.crs_context();
    match action {
        MergeAction::Update(update_expr) => {
            if update_expr.update_predicate.is_some() || update_expr.delete_predicate.is_some() {
                return Err(SqlError::Unsupported {
                    detail: "WHERE and DELETE WHERE on MERGE UPDATE are not supported".into(),
                });
            }
            let MergeUpdateKind::Set(set) = &update_expr.kind else {
                return Err(SqlError::Unsupported {
                    detail: "UPDATE SET * in MERGE is not supported".into(),
                });
            };
            let mut seen = std::collections::HashSet::with_capacity(set.len());
            let mut assignments = set
                .iter()
                .map(|a| {
                    let col = match &a.target {
                        ast::AssignmentTarget::ColumnName(name) => {
                            normalize_object_name_checked(name)
                        }
                        ast::AssignmentTarget::Tuple(_) => Err(SqlError::Unsupported {
                            detail: "tuple assignment target in MERGE UPDATE is not supported"
                                .into(),
                        }),
                    }?;
                    target_scope.check_write_name(&col)?;
                    if !seen.insert(col.clone()) {
                        return Err(SqlError::Parse {
                            detail: format!("multiple assignments to same column \"{col}\""),
                        });
                    }
                    crate::valid_time::refuse_valid_column(&target.name, "MERGE", &col)?;
                    let val = if is_default_keyword(&a.value) {
                        resolve_assignment_default(&col, &target.columns, catalog)?.0
                    } else {
                        convert_assignment_value_expr_with_catalog(
                            &a.value,
                            &ColumnScope::Relations(scope),
                            catalog,
                        )?
                        .0
                    };
                    Ok((col, val))
                })
                .collect::<Result<Vec<_>>>()?;
            // `SET col = <constant>` rewrites the stored row through the same
            // path as `UPDATE ... SET`, so it carries the same declared-type
            // contract, primary-key exemption included.
            coerce_assignments_to_declared_types(
                &target.columns,
                &mut assignments,
                target.primary_key.as_deref(),
                &crs,
                catalog.is_describing(),
            )?;
            check_declared_int_ranges_in_assignments(&target.columns, &assignments)?;
            check_declared_float_ranges_in_assignments(&target.columns, &assignments)?;
            Ok(MergePlanAction::Update { assignments })
        }
        MergeAction::Delete { .. } => Ok(MergePlanAction::Delete),
        MergeAction::DoNothing { .. } => Ok(MergePlanAction::DoNothing),
        MergeAction::Insert(insert_expr) => {
            let mut seen = std::collections::HashSet::with_capacity(insert_expr.columns.len());
            let columns: Vec<String> = insert_expr
                .columns
                .iter()
                .map(|c| {
                    let col = normalize_object_name_checked(c)?;
                    target_scope.check_write_name(&col)?;
                    if !seen.insert(col.clone()) {
                        return Err(SqlError::DuplicateColumn {
                            detail: format!("column \"{col}\" specified more than once"),
                        });
                    }
                    crate::valid_time::refuse_valid_column(&target.name, "MERGE", &col)?;
                    Ok(col)
                })
                .collect::<Result<Vec<_>>>()?;

            let raw_row = match &insert_expr.kind {
                MergeInsertKind::Values(vals) => {
                    if vals.rows.len() != 1 {
                        return Err(SqlError::Unsupported {
                            detail: format!(
                                "MERGE INSERT VALUES must have exactly one row; got {}",
                                vals.rows.len()
                            ),
                        });
                    }
                    &vals.rows[0]
                }
                MergeInsertKind::Row => {
                    return Err(SqlError::Unsupported {
                        detail: "MERGE INSERT ROW is not supported; use explicit VALUES".into(),
                    });
                }
                MergeInsertKind::Wildcard => {
                    return Err(SqlError::Unsupported {
                        detail: "MERGE INSERT * is not supported; use explicit VALUES".into(),
                    });
                }
            };
            if !columns.is_empty() && columns.len() != raw_row.len() {
                return Err(SqlError::Parse {
                    detail: format!(
                        "MERGE INSERT column list ({}) and VALUES ({}) lengths do not match",
                        columns.len(),
                        raw_row.len()
                    ),
                });
            }
            let columns = bind_positional_columns(columns, raw_row.len(), target)?;
            let mut values: Vec<SqlExpr> = raw_row
                .iter()
                .enumerate()
                .map(|(i, e)| {
                    if is_default_keyword(e) {
                        let col = columns.get(i).map(String::as_str).unwrap_or("");
                        Ok(resolve_assignment_default(col, &target.columns, catalog)?.0)
                    } else {
                        Ok(convert_assignment_value_expr_with_catalog(
                            e,
                            &ColumnScope::Relations(scope),
                            catalog,
                        )?
                        .0)
                    }
                })
                .collect::<Result<Vec<_>>>()?;

            coerce_insert_constants(&columns, &mut values, target, &crs, catalog.is_describing())?;
            Ok(MergePlanAction::Insert { columns, values })
        }
    }
}

/// Bind a column-less `INSERT VALUES (...)` arm to the target's declared
/// column order, the way a positional `INSERT INTO t VALUES (...)` binds.
///
/// A target with no declared columns has no order to bind to and keeps the
/// empty list. More values than declared columns is refused: there is no
/// column name for the overflow to land under.
fn bind_positional_columns(
    columns: Vec<String>,
    value_count: usize,
    target: &CollectionInfo,
) -> Result<Vec<String>> {
    if !columns.is_empty() || target.columns.is_empty() {
        return Ok(columns);
    }
    if value_count > target.columns.len() {
        return Err(SqlError::InsertColumnArityMismatch {
            collection: target.name.clone(),
            given: value_count,
            declared: target.columns.len(),
        });
    }
    Ok(target
        .columns
        .iter()
        .take(value_count)
        .map(|c| c.name.clone())
        .collect())
}

/// Coerce every constant of an INSERT arm to the declared type of the target
/// column it is bound to, and range-check it, through the one row-typing
/// pass every `VALUES` clause takes.
///
/// A constant folds through [`fold_write_constant`] first. Every other
/// expression is left in place. It is evaluated against the source row on the
/// Data Plane and carries no value here.
fn coerce_insert_constants(
    columns: &[String],
    values: &mut [SqlExpr],
    target: &CollectionInfo,
    crs: &CrsContext<'_>,
    describing: bool,
) -> Result<()> {
    let mut literal_row: Vec<(String, SqlValue)> = Vec::new();
    let mut literal_slots: Vec<usize> = Vec::new();
    for (slot, (column, expr)) in columns.iter().zip(values.iter()).enumerate() {
        if let Some(value) = fold_write_constant(expr, crs)? {
            literal_row.push((column.clone(), value));
            literal_slots.push(slot);
        }
    }
    if literal_row.is_empty() {
        return Ok(());
    }
    let mut rows = [literal_row];
    coerce_and_check_rows(target, &mut rows, describing)?;
    let [literal_row] = rows;
    for (slot, (_, value)) in literal_slots.into_iter().zip(literal_row) {
        values[slot] = SqlExpr::Literal(value);
    }
    Ok(())
}

#[cfg(test)]
#[path = "actions_tests.rs"]
mod tests;
