// SPDX-License-Identifier: Apache-2.0

//! UPDATE, DELETE, and TRUNCATE planning.

use nodedb_types::DatabaseId;
use sqlparser::ast;

use super::super::dml_helpers::{
    VectorPrimaryUpdateParams, build_vector_primary_delete_plan,
    build_vector_primary_truncate_plan, build_vector_primary_update_plan,
    check_declared_float_ranges_in_assignments, check_declared_int_ranges_in_assignments,
    convert_assignment_value_expr_with_catalog, extract_point_keys_with_session,
    extract_table_name_from_table_with_joins, is_default_keyword, is_vector_primary,
    refuse_implicit_key_column, resolve_assignment_default,
};
use super::subquery_select::{expr_contains_subquery, plan_dml_selection_query};
use crate::engine_rules::{self, DeleteParams, TruncateParams, UpdateParams};
use crate::error::{Result, SqlError};
use crate::parser::normalize::{SCHEMA_QUALIFIED_MSG, normalize_object_name_checked};
use crate::planner::ast_helpers::strip_and_convert_filters_with_catalog;
use crate::planner::declared_type_coerce::coerce_assignments_to_declared_types;
use crate::resolver::ColumnScope;
use crate::resolver::columns::{ResolvedTable, TableScope};
use crate::types::*;

/// Plan an UPDATE statement.
pub fn plan_update(stmt: &ast::Statement, catalog: &dyn SqlCatalog) -> Result<Vec<SqlPlan>> {
    let plans = plan_update_rows(stmt, catalog)?;
    let ast::Statement::Update(update) = stmt else {
        return Ok(plans);
    };
    let alias = crate::parser::normalize::table_name_from_factor(&update.table.relation)?
        .and_then(|(_, alias)| alias);
    crate::planner::returning::attach_returning(
        plans,
        update.returning.as_deref(),
        alias.as_deref(),
        catalog,
    )
}

fn plan_update_rows(stmt: &ast::Statement, catalog: &dyn SqlCatalog) -> Result<Vec<SqlPlan>> {
    let ast::Statement::Update(update) = stmt else {
        return Err(SqlError::Parse {
            detail: "expected UPDATE statement".into(),
        });
    };

    if !update.table.joins.is_empty() {
        return Err(SqlError::FeatureNotSupported {
            detail: "UPDATE ... JOIN is not supported; use UPDATE ... FROM, MERGE, or \
                     WHERE <col> IN (SELECT ...)"
                .into(),
        });
    }
    if update.output.is_some() {
        return Err(SqlError::FeatureNotSupported {
            detail: "UPDATE ... OUTPUT is not supported; use UPDATE ... RETURNING".into(),
        });
    }
    if update.or.is_some() {
        return Err(SqlError::FeatureNotSupported {
            detail: "UPDATE OR ... conflict modifiers are not supported".into(),
        });
    }
    if !update.order_by.is_empty() {
        return Err(SqlError::Unsupported {
            detail: "UPDATE ... ORDER BY is not supported".into(),
        });
    }
    if update.limit.is_some() {
        return Err(SqlError::Unsupported {
            detail: "UPDATE ... LIMIT is not supported".into(),
        });
    }

    // Delegate to the UPDATE...FROM path when a FROM clause is present.
    if let Some(from_kind) = update.from.as_ref() {
        return super::update_from::plan_update_from(update, from_kind, catalog);
    }

    let table_name = extract_table_name_from_table_with_joins(&update.table)?;
    if catalog.is_statement_relation(&table_name) {
        return Err(SqlError::Unsupported {
            detail: format!("cannot update CTE or derived relation '{table_name}'"),
        });
    }
    let target_alias = crate::parser::normalize::table_name_from_factor(&update.table.relation)?
        .and_then(|(_, alias)| alias);
    let info = catalog
        .get_collection(DatabaseId::DEFAULT, &table_name)?
        .ok_or_else(|| SqlError::UnknownTable {
            name: table_name.clone(),
        })?;

    let target_scope = TableScope::single(ResolvedTable {
        name: table_name.clone(),
        alias: target_alias.clone(),
        info: info.clone(),
    })?;
    // A WHERE clause may qualify its own column by the table's name or, once
    // aliased, by that alias (the alias then hides the name, the same rule
    // `single_table_qualifiers` applies for SELECT) -- `orders.status = 1` or
    // `o.status = 1` for `UPDATE orders o ...`. Stripped here, or the
    // qualified name reaches the filter as a literal "o.status" field key no
    // stored document ever has, and the UPDATE silently matches no row.
    let where_ref = target_alias.as_deref().unwrap_or(table_name.as_str());

    let (mut assigns, volatile_defaults) = convert_assignments(
        &update.assignments,
        &target_scope,
        &target_scope,
        &info.columns,
        catalog,
    )?;
    // A KV `SET key = ...` writes the implicit key as a body cell, the same
    // ambiguity the KV INSERT path refuses.
    if info.engine == EngineType::KeyValue {
        refuse_implicit_key_column(
            &table_name,
            info.primary_key.as_deref(),
            assigns.iter().map(|(name, _)| name.as_str()),
        )?;
    }
    let describing = catalog.is_describing();
    // The valid-time pair leaves the assignments before the declared-type
    // pass reads them, the same order the INSERT path keeps.
    let valid_time = crate::valid_time::extract_valid_assign(
        &table_name,
        &mut assigns,
        &catalog.crs_context(),
        describing,
    )?;
    // Fold each constant assignment and re-type it to its declared column
    // type before the range check reads it. The INSERT path's
    // `coerce_and_check_rows` keeps the same order. The schemaless-document
    // and key-value engines persist the value they are handed. An `UPDATE`
    // that leaves a numeric column holding text loses the value on read, as
    // an `INSERT` would. See `declared_type_coerce`.
    coerce_assignments_to_declared_types(
        &info.columns,
        &mut assigns,
        info.primary_key.as_deref(),
        &catalog.crs_context(),
        describing,
    )?;
    check_declared_int_ranges_in_assignments(&info.columns, &assigns)?;
    check_declared_float_ranges_in_assignments(&info.columns, &assigns)?;

    let (filters, target_keys, selection_query) = match &update.selection {
        Some(expr) if expr_contains_subquery(expr) => (
            Vec::new(),
            Vec::new(),
            Some(plan_dml_selection_query(
                &update.table.relation,
                where_ref,
                expr,
                &info,
                catalog,
            )?),
        ),
        Some(expr) => {
            let filters = strip_and_convert_filters_with_catalog(
                vec![expr.clone()],
                where_ref,
                &target_scope,
                catalog,
            )?;
            let (target_keys, keys_used_session) = extract_point_keys_with_session(
                Some(expr),
                &info,
                &catalog.crs_context(),
                &catalog.session_context(),
            );
            if keys_used_session {
                catalog.mark_session_dependent();
            }
            (filters, target_keys, None)
        }
        None => (Vec::new(), Vec::new(), None),
    };
    // Vector-primary collection: the row lives in the HNSW index and its
    // payload sidecar, never in the document store the engine rules target.
    if is_vector_primary(&info)
        && let Some(ref vpc) = info.vector_primary
    {
        crate::valid_time::refuse_assign(
            &table_name,
            crate::valid_time::VECTOR_PRIMARY_WRITE,
            &valid_time,
        )?;
        return build_vector_primary_update_plan(VectorPrimaryUpdateParams {
            collection: &table_name,
            info: &info,
            vpc,
            assignments: assigns,
            filters,
            target_keys,
            returning: None,
            volatile_defaults,
            describing,
            selection_query,
        });
    }

    let rules = engine_rules::resolve_engine_rules(info.engine);
    rules.plan_update(UpdateParams {
        collection: table_name,
        assignments: assigns,
        valid_time,
        filters,
        target_keys,
        returning: None,
        volatile_defaults,
        selection_query,
    })
}

/// Convert `update.assignments` into `(Vec<(col, SqlExpr)>, volatile_defaults)`.
pub(super) fn convert_assignments(
    assignments: &[ast::Assignment],
    target_scope: &TableScope,
    value_scope: &TableScope,
    declared_columns: &[ColumnInfo],
    catalog: &dyn SqlCatalog,
) -> Result<(Vec<(String, SqlExpr)>, bool)> {
    let mut out = Vec::with_capacity(assignments.len());
    let mut volatile = false;
    for a in assignments {
        let col = match &a.target {
            ast::AssignmentTarget::ColumnName(name) => {
                if name.0.len() > 1 {
                    return Err(SqlError::Unsupported {
                        detail: format!(
                            "qualified column name in SET target: {SCHEMA_QUALIFIED_MSG}"
                        ),
                    });
                }
                normalize_object_name_checked(name)?
            }
            ast::AssignmentTarget::Tuple(names) => {
                if is_default_keyword(&a.value) {
                    return Err(SqlError::Unsupported {
                        detail: "tuple assignment target with DEFAULT is not supported".into(),
                    });
                }
                names
                    .iter()
                    .map(normalize_object_name_checked)
                    .collect::<Result<Vec<_>>>()?
                    .join(",")
            }
        };
        for name in col.split(',') {
            target_scope.check_write_name(name)?;
        }
        let (val, col_volatile) = if is_default_keyword(&a.value) {
            resolve_assignment_default(&col, declared_columns, catalog)?
        } else {
            convert_assignment_value_expr_with_catalog(
                &a.value,
                &ColumnScope::Relations(value_scope),
                catalog,
            )?
        };
        volatile |= col_volatile;
        out.push((col, val));
    }
    Ok((out, volatile))
}

/// Plan a DELETE statement.
pub fn plan_delete(stmt: &ast::Statement, catalog: &dyn SqlCatalog) -> Result<Vec<SqlPlan>> {
    let plans = plan_delete_rows(stmt, catalog)?;
    let ast::Statement::Delete(delete) = stmt else {
        return Ok(plans);
    };
    let tables = match &delete.from {
        ast::FromTable::WithFromKeyword(tables) | ast::FromTable::WithoutKeyword(tables) => tables,
    };
    let alias = tables
        .first()
        .map(|table| crate::parser::normalize::table_name_from_factor(&table.relation))
        .transpose()?
        .flatten()
        .and_then(|(_, alias)| alias);
    crate::planner::returning::attach_returning(
        plans,
        delete.returning.as_deref(),
        alias.as_deref(),
        catalog,
    )
}

fn plan_delete_rows(stmt: &ast::Statement, catalog: &dyn SqlCatalog) -> Result<Vec<SqlPlan>> {
    let ast::Statement::Delete(delete) = stmt else {
        return Err(SqlError::Parse {
            detail: "expected DELETE statement".into(),
        });
    };

    if delete.using.is_some() {
        return Err(SqlError::FeatureNotSupported {
            detail: "DELETE ... USING is not supported; use DELETE FROM <table> WHERE <col> IN \
                     (SELECT ...) or MERGE ... WHEN MATCHED THEN DELETE"
                .into(),
        });
    }

    let from_tables = match &delete.from {
        ast::FromTable::WithFromKeyword(tables) | ast::FromTable::WithoutKeyword(tables) => tables,
    };
    if from_tables.len() > 1 {
        return Err(SqlError::FeatureNotSupported {
            detail: "multi-table DELETE is not supported; use DELETE FROM <table> WHERE <col> IN \
                     (SELECT ...) or MERGE ... WHEN MATCHED THEN DELETE"
                .into(),
        });
    }
    let from = from_tables.first().ok_or_else(|| SqlError::Parse {
        detail: "DELETE requires a FROM table".into(),
    })?;
    if !from.joins.is_empty() {
        return Err(SqlError::FeatureNotSupported {
            detail: "DELETE ... JOIN is not supported; use DELETE FROM <table> WHERE <col> IN \
                     (SELECT ...) or MERGE ... WHEN MATCHED THEN DELETE"
                .into(),
        });
    }
    if !delete.tables.is_empty() {
        return Err(SqlError::FeatureNotSupported {
            detail: "multi-table DELETE is not supported; use DELETE FROM <table> WHERE <col> IN \
                     (SELECT ...) or MERGE ... WHEN MATCHED THEN DELETE"
                .into(),
        });
    }
    if delete.output.is_some() {
        return Err(SqlError::FeatureNotSupported {
            detail: "DELETE ... OUTPUT is not supported; use DELETE ... RETURNING".into(),
        });
    }
    let limit = match &delete.limit {
        None => None,
        Some(expr) => {
            if matches!(
                expr,
                ast::Expr::Subquery(_)
                    | ast::Expr::Value(ast::ValueWithSpan {
                        value: ast::Value::Null,
                        ..
                    })
            ) {
                return Err(SqlError::InvalidLimitValue {
                    clause: "LIMIT",
                    value: expr.to_string(),
                });
            }
            match crate::coerce::checked_row_bound("LIMIT", expr)?.limit() {
                Some(n) => Some(n),
                None => {
                    return Err(SqlError::InvalidLimitValue {
                        clause: "LIMIT",
                        value: expr.to_string(),
                    });
                }
            }
        }
    };
    if !delete.order_by.is_empty() {
        return Err(SqlError::Unsupported {
            detail: "DELETE ... ORDER BY is not supported".into(),
        });
    }

    let table_name = extract_table_name_from_table_with_joins(from)?;
    if catalog.is_statement_relation(&table_name) {
        return Err(SqlError::Unsupported {
            detail: format!("cannot delete from CTE or derived relation '{table_name}'"),
        });
    }
    let target_alias = crate::parser::normalize::table_name_from_factor(&from.relation)?
        .and_then(|(_, alias)| alias);
    let info = catalog
        .get_collection(DatabaseId::DEFAULT, &table_name)?
        .ok_or_else(|| SqlError::UnknownTable {
            name: table_name.clone(),
        })?;

    let target_scope = TableScope::single(ResolvedTable {
        name: table_name.clone(),
        alias: target_alias.clone(),
        info: info.clone(),
    })?;
    // See plan_update_rows: a WHERE clause may qualify its own column by the
    // table's name or, once aliased, by that alias -- stripped here, or the
    // qualified name reaches the filter as a field key no stored document
    // ever has, and the DELETE silently matches no row.
    let where_ref = target_alias.as_deref().unwrap_or(table_name.as_str());

    let (filters, target_keys, selection_query) = match &delete.selection {
        Some(expr) if expr_contains_subquery(expr) => (
            Vec::new(),
            Vec::new(),
            Some(plan_dml_selection_query(
                &from.relation,
                where_ref,
                expr,
                &info,
                catalog,
            )?),
        ),
        Some(expr) => {
            let filters = strip_and_convert_filters_with_catalog(
                vec![expr.clone()],
                where_ref,
                &target_scope,
                catalog,
            )?;
            let (target_keys, keys_used_session) = extract_point_keys_with_session(
                Some(expr),
                &info,
                &catalog.crs_context(),
                &catalog.session_context(),
            );
            if keys_used_session {
                catalog.mark_session_dependent();
            }
            (filters, target_keys, None)
        }
        None => (Vec::new(), Vec::new(), None),
    };
    // Vector-primary collection: see `plan_update`.
    if is_vector_primary(&info)
        && let Some(ref vpc) = info.vector_primary
    {
        return Ok(build_vector_primary_delete_plan(
            &table_name,
            &info,
            vpc,
            filters,
            target_keys,
            selection_query,
        ));
    }

    let rules = engine_rules::resolve_engine_rules(info.engine);
    rules.plan_delete(DeleteParams {
        collection: table_name,
        filters,
        target_keys,
        selection_query,
        limit,
    })
}

/// Plan a TRUNCATE statement.
///
/// Each named collection resolves through the catalog: a vector-primary
/// collection lowers to `SqlPlan::VectorPrimaryTruncate`, every other
/// engine routes through its `EngineRules::plan_truncate`.
pub fn plan_truncate_stmt(stmt: &ast::Statement, catalog: &dyn SqlCatalog) -> Result<Vec<SqlPlan>> {
    let ast::Statement::Truncate(truncate) = stmt else {
        return Err(SqlError::Parse {
            detail: "expected TRUNCATE statement".into(),
        });
    };
    let restart_identity = matches!(
        truncate.identity,
        Some(sqlparser::ast::TruncateIdentityOption::Restart)
    );
    let mut plans = Vec::with_capacity(truncate.table_names.len());
    for target in &truncate.table_names {
        let table_name = normalize_object_name_checked(&target.name)?;
        // An array lives in its own catalog namespace, so its refusal comes
        // from `ArrayRules` before the collection lookup can miss it.
        if catalog.array_exists(&table_name) {
            plans.append(
                &mut engine_rules::resolve_engine_rules(EngineType::Array).plan_truncate(
                    TruncateParams {
                        collection: table_name,
                        restart_identity,
                    },
                )?,
            );
            continue;
        }
        let info = catalog
            .get_collection(DatabaseId::DEFAULT, &table_name)?
            .ok_or_else(|| SqlError::UnknownTable {
                name: table_name.clone(),
            })?;
        // Vector-primary collection: see `plan_update`.
        if is_vector_primary(&info)
            && let Some(ref vpc) = info.vector_primary
        {
            plans.push(build_vector_primary_truncate_plan(
                &table_name,
                vpc,
                restart_identity,
            ));
            continue;
        }
        let rules = engine_rules::resolve_engine_rules(info.engine);
        plans.append(&mut rules.plan_truncate(TruncateParams {
            collection: table_name,
            restart_identity,
        })?);
    }
    Ok(plans)
}

#[cfg(test)]
mod tests {
    use crate::types::*;
    use crate::valid_time::ValidTimeWriteError as Fault;
    use crate::valid_time::test_catalog::{one, plan, refusal};

    fn update_parts(plan: SqlPlan) -> (Vec<(String, SqlExpr)>, ValidIntervalAssign) {
        match plan {
            SqlPlan::Update {
                assignments,
                valid_time,
                ..
            } => (assignments, valid_time),
            other => panic!("expected SqlPlan::Update, got {other:?}"),
        }
    }

    #[test]
    fn setting_one_bound_is_a_partial_change() {
        let catalog = one(EngineType::Columnar, true);
        for (set, expected) in [
            (
                "_ts_valid_until = 50",
                ValidIntervalAssign {
                    from_ms: None,
                    until_ms: Some(50),
                },
            ),
            (
                "_ts_valid_from = '2024-01-15T00:00:00Z'",
                ValidIntervalAssign {
                    from_ms: Some(1_705_276_800_000),
                    until_ms: None,
                },
            ),
        ] {
            let (assignments, valid_time) = update_parts(
                plan(&format!("UPDATE t SET v = 2, {set} WHERE id = 1"), &catalog).expect("plans"),
            );
            assert_eq!(valid_time, expected, "{set}");
            let names: Vec<&str> = assignments.iter().map(|(name, _)| name.as_str()).collect();
            assert_eq!(names, ["v"], "{set}");
        }
    }

    /// An UPDATE that names neither column changes no valid time, which
    /// differs from setting the default interval.
    #[test]
    fn an_update_without_the_columns_changes_no_valid_time() {
        let catalog = one(EngineType::Columnar, true);
        let (_, valid_time) =
            update_parts(plan("UPDATE t SET v = 2 WHERE id = 1", &catalog).expect("plans"));
        assert!(valid_time.is_unchanged());
    }

    #[test]
    fn an_update_refuses_the_system_column_and_a_value_that_reads_the_row() {
        let catalog = one(EngineType::Columnar, true);
        let fault = refusal("UPDATE t SET _ts_system = 5 WHERE id = 1", &catalog);
        assert!(matches!(fault, Fault::SystemColumn { .. }), "{fault}");
        let fault = refusal("UPDATE t SET _ts_valid_from = v WHERE id = 1", &catalog);
        assert!(matches!(fault, Fault::NotATime { .. }), "{fault}");
    }

    #[test]
    fn a_temporal_clause_on_update_or_delete_is_refused() {
        let catalog = one(EngineType::Columnar, true);
        let fault = refusal(
            "UPDATE t SET v = 2 WHERE id = 1 FOR VALID_TIME CONTAINS 5",
            &catalog,
        );
        assert!(
            matches!(fault, Fault::TemporalClause { statement: "UPDATE", ref target } if target == "t"),
            "{fault}"
        );
        let fault = refusal("DELETE FROM t WHERE id = 1 AS OF SYSTEM TIME 5", &catalog);
        assert!(
            matches!(
                fault,
                Fault::TemporalClause {
                    statement: "DELETE",
                    ..
                }
            ),
            "{fault}"
        );
    }
}
