// SPDX-License-Identifier: Apache-2.0

//! Target column DEFAULT injection for `INSERT ... SELECT`.

use sqlparser::ast;
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

use crate::catalog::SqlCatalog;
use crate::error::{Result, SqlError};
use crate::parser::normalize::normalize_object_name_checked;
use crate::planner::defaults::ColumnDefaults;
use crate::resolver::columns::{ResolvedTable, TableScope};
use crate::types::*;

/// Prefix for synthetic projection aliases generated when injecting omitted
/// target column DEFAULTs into an `INSERT ... SELECT` source query.
const DEFAULT_OUTPUT_PREFIX: &str = "__nodedb_insert_select_default_";

/// Expand `*` / `t.*` on a single-table `INSERT ... SELECT * FROM src` when
/// the target declares at least one column `DEFAULT` and `src` has a closed
/// schema.
///
/// Expanding `*` into `src`'s declared columns lets omitted target `DEFAULT`s
/// be injected cleanly while preserving explicit `NULL`s stored in `src`.
/// Open-schema sources return `Ok(None)` because their per-row keys are not
/// known at plan time.
pub(crate) fn expand_single_table_select_star(
    source: &ast::Query,
    select: &ast::Select,
    target: &CollectionInfo,
    catalog: &dyn SqlCatalog,
    functions: &crate::functions::registry::FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<Option<(ast::Query, ast::Select)>> {
    let has_target_defaults = target.columns.iter().any(|c| c.default.is_some());
    if !has_target_defaults {
        return Ok(None);
    }
    let is_single_table =
        select.from.len() == 1 && select.from.iter().all(|twj| twj.joins.is_empty());
    let all_star = !select.projection.is_empty()
        && select.projection.iter().all(|item| {
            matches!(
                item,
                ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..)
            )
        });
    if !is_single_table || !all_star {
        return Ok(None);
    }

    let scope = TableScope::resolve_from(catalog, functions, temporal, &select.from)?;
    let mut expanded = Vec::new();
    for item in &select.projection {
        let table: &ResolvedTable = match item {
            ast::SelectItem::Wildcard(_) => {
                let Some(first) = scope.tables_in_order().next() else {
                    return Ok(None);
                };
                first
            }
            ast::SelectItem::QualifiedWildcard(kind, _) => {
                let ast::SelectItemQualifiedWildcardKind::ObjectName(name) = kind else {
                    return Ok(None);
                };
                let normalized = normalize_object_name_checked(name)?;
                let Some(table) = scope.table_by_ref(&normalized) else {
                    return Ok(None);
                };
                table
            }
            _ => return Ok(None),
        };
        if table.info.open_schema {
            return Ok(None);
        }
        let qualifier = table.ref_name();
        for col in &table.info.columns {
            expanded.push(ast::SelectItem::UnnamedExpr(ast::Expr::CompoundIdentifier(
                vec![
                    ast::Ident::with_quote('"', qualifier),
                    ast::Ident::with_quote('"', col.name.as_str()),
                ],
            )));
        }
    }

    let mut new_source = source.clone();
    let ast::SetExpr::Select(new_select) = new_source.body.as_mut() else {
        return Ok(None);
    };
    new_select.projection = expanded;
    let new_select_clone = (**new_select).clone();
    Ok(Some((new_source, new_select_clone)))
}

/// Target columns declared on `target` that carry a `DEFAULT` and are omitted
/// from `names` (matched case-insensitively).
fn omitted_defaulted_columns<'a>(
    target: &'a CollectionInfo,
    names: &[String],
) -> Vec<(&'a ColumnInfo, &'a str)> {
    target
        .columns
        .iter()
        .filter_map(|col| {
            let default_expr = col.default.as_deref()?;
            let supplied = names
                .iter()
                .any(|name| name.eq_ignore_ascii_case(&col.name));
            (!supplied).then_some((col, default_expr))
        })
        .collect()
}

/// Append omitted target `DEFAULT` expressions to the rewritten `SELECT`
/// projection list and `source_columns` so non-scan query sources evaluate
/// literal and volatile defaults (e.g. `gen_random_uuid()`, `CURRENT_TIMESTAMP`)
/// per copied row.
pub(crate) fn append_omitted_defaults_to_query(
    query: &mut ast::Query,
    names: &[String],
    source_columns: &mut Vec<(String, String)>,
    target: &CollectionInfo,
) -> Result<()> {
    if names.is_empty() {
        return Ok(());
    }
    let omitted = omitted_defaulted_columns(target, names);
    if omitted.is_empty() {
        return Ok(());
    }
    let ast::SetExpr::Select(select) = query.body.as_mut() else {
        return Ok(());
    };
    for (idx, (col, default_text)) in omitted.into_iter().enumerate() {
        let expr = parse_default_ast_expr(default_text, &col.name)?;
        let alias = format!("{DEFAULT_OUTPUT_PREFIX}{idx}");
        select.projection.push(ast::SelectItem::ExprWithAlias {
            expr,
            alias: ast::Ident::with_quote('"', alias.as_str()),
        });
        source_columns.push((col.name.clone(), alias));
    }
    Ok(())
}

/// Append omitted target `DEFAULT` expressions to `column_map` so plain
/// document scan sources materialize defaults per copied row inside `RowShaper`.
///
/// Non-volatile defaults are evaluated once and coerced to the column's
/// declared type; volatile defaults are parsed as expressions so each row
/// receives a fresh value and `cacheability::assignments_volatile` keeps the
/// plan out of the plan cache.
pub(crate) fn append_omitted_defaults_to_column_map(
    names: &[String],
    column_map: &mut Vec<(String, SqlExpr)>,
    target: &CollectionInfo,
    catalog: &dyn SqlCatalog,
) -> Result<()> {
    if names.is_empty() || column_map.is_empty() {
        return Ok(());
    }
    let omitted = omitted_defaulted_columns(target, names);
    if omitted.is_empty() {
        return Ok(());
    }
    let compiled = ColumnDefaults::compile_columns(&target.columns)?;
    for (col, default_text) in omitted {
        let Some(default) = compiled.default_for(&col.name) else {
            continue;
        };
        let expr = if default.is_volatile() {
            crate::parse_expr_string(default_text).map_err(|_| SqlError::UnevaluableDefault {
                column: col.name.clone(),
                expr: default_text.to_string(),
            })?
        } else {
            let value = default.evaluate_sql(catalog)?;
            let coerced = crate::planner::declared_type_coerce::coerce_write_literal(col, value)?;
            SqlExpr::Literal(coerced)
        };
        column_map.push((col.name.clone(), expr));
    }
    Ok(())
}

/// Parse a column `DEFAULT` expression string into a `sqlparser::ast::Expr`.
fn parse_default_ast_expr(default_text: &str, column: &str) -> Result<ast::Expr> {
    let probe = format!("SELECT {default_text}");
    let dialect = GenericDialect {};
    let mut statements =
        Parser::parse_sql(&dialect, &probe).map_err(|_| SqlError::UnevaluableDefault {
            column: column.to_string(),
            expr: default_text.to_string(),
        })?;
    if statements.len() != 1 {
        return Err(SqlError::UnevaluableDefault {
            column: column.to_string(),
            expr: default_text.to_string(),
        });
    }
    let stmt = statements.remove(0);
    let ast::Statement::Query(query) = stmt else {
        return Err(SqlError::UnevaluableDefault {
            column: column.to_string(),
            expr: default_text.to_string(),
        });
    };
    let ast::SetExpr::Select(select) = *query.body else {
        return Err(SqlError::UnevaluableDefault {
            column: column.to_string(),
            expr: default_text.to_string(),
        });
    };
    if select.projection.len() != 1 {
        return Err(SqlError::UnevaluableDefault {
            column: column.to_string(),
            expr: default_text.to_string(),
        });
    }
    match select.projection.into_iter().next() {
        Some(ast::SelectItem::UnnamedExpr(expr)) => Ok(expr),
        _ => Err(SqlError::UnevaluableDefault {
            column: column.to_string(),
            expr: default_text.to_string(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::statement::parse_sql;
    use crate::types::{EngineType, SqlDataType};

    fn col(
        name: &str,
        data_type: SqlDataType,
        default: Option<&str>,
        nullable: bool,
    ) -> ColumnInfo {
        ColumnInfo {
            name: name.into(),
            data_type,
            nullable,
            is_primary_key: false,
            default: default.map(str::to_string),
            raw_type: None,
            int_width: None,
            float_width: None,
        }
    }

    fn collection(name: &str, columns: Vec<ColumnInfo>) -> CollectionInfo {
        CollectionInfo {
            name: name.into(),
            engine: EngineType::DocumentStrict,
            columns,
            primary_key: Some("id".into()),
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: false,
            text_indexes: None,
            vector_indexes: None,
        }
    }

    #[test]
    fn omitted_defaults_inject_into_query_and_preserve_explicit_names() {
        let target = collection(
            "dst",
            vec![
                col("id", SqlDataType::Int64, None, false),
                col("status", SqlDataType::String, Some("'active'"), false),
                col("note", SqlDataType::String, Some("'fallback'"), true),
            ],
        );
        let stmts = parse_sql("SELECT id, note FROM src").expect("parses");
        let ast::Statement::Query(mut query) = stmts[0].clone() else {
            panic!("expected query");
        };
        let names = vec!["id".to_string(), "note".to_string()];
        let mut source_columns = vec![
            ("id".to_string(), "id".to_string()),
            ("note".to_string(), "note".to_string()),
        ];
        append_omitted_defaults_to_query(&mut query, &names, &mut source_columns, &target)
            .expect("injects defaults");
        assert_eq!(source_columns.len(), 3);
        assert_eq!(source_columns[2].0, "status");
        let ast::SetExpr::Select(select) = *query.body else {
            panic!("expected select");
        };
        assert_eq!(select.projection.len(), 3);
    }

    #[test]
    fn omitted_defaults_inject_into_column_map_without_overwriting_supplied() {
        struct EmptyCatalog;
        impl SqlCatalog for EmptyCatalog {
            fn get_collection(
                &self,
                _: nodedb_types::DatabaseId,
                _: &str,
            ) -> std::result::Result<Option<CollectionInfo>, crate::catalog::SqlCatalogError>
            {
                Ok(None)
            }
        }
        let target = collection(
            "dst",
            vec![
                col("id", SqlDataType::Int64, None, false),
                col("status", SqlDataType::String, Some("'active'"), false),
                col("score", SqlDataType::Int64, Some("42"), true),
            ],
        );
        let names = vec!["id".to_string(), "score".to_string()];
        let mut column_map = vec![
            ("id".to_string(), SqlExpr::Literal(SqlValue::Int(1))),
            ("score".to_string(), SqlExpr::Literal(SqlValue::Null)),
        ];
        append_omitted_defaults_to_column_map(&names, &mut column_map, &target, &EmptyCatalog)
            .expect("injects into column_map");
        assert_eq!(column_map.len(), 3);
        assert_eq!(column_map[1].0, "score");
        assert!(matches!(column_map[1].1, SqlExpr::Literal(SqlValue::Null)));
        assert_eq!(column_map[2].0, "status");
        assert!(matches!(
            &column_map[2].1,
            SqlExpr::Literal(SqlValue::String(s)) if s == "active"
        ));
    }

    #[test]
    fn expand_single_table_star_expands_closed_source_when_target_has_defaults() {
        struct PairCatalog {
            src: CollectionInfo,
        }
        impl SqlCatalog for PairCatalog {
            fn get_collection(
                &self,
                _: nodedb_types::DatabaseId,
                name: &str,
            ) -> std::result::Result<Option<CollectionInfo>, crate::catalog::SqlCatalogError>
            {
                Ok((name == "src").then(|| self.src.clone()))
            }
        }
        let catalog = PairCatalog {
            src: collection(
                "src",
                vec![
                    col("id", SqlDataType::Int64, None, false),
                    col("name", SqlDataType::String, None, true),
                ],
            ),
        };
        let target = collection(
            "dst",
            vec![
                col("id", SqlDataType::Int64, None, false),
                col("name", SqlDataType::String, None, true),
                col("status", SqlDataType::String, Some("'new'"), false),
            ],
        );
        let stmts = parse_sql("SELECT * FROM src").expect("parses");
        let ast::Statement::Query(query) = stmts[0].clone() else {
            panic!("expected query");
        };
        let ast::SetExpr::Select(select) = *query.body.clone() else {
            panic!("expected select");
        };
        let functions = crate::functions::registry::FunctionRegistry::new();
        let expanded = expand_single_table_select_star(
            &query,
            &select,
            &target,
            &catalog,
            &functions,
            crate::TemporalScope::default(),
        )
        .expect("expands")
        .expect("should expand closed-schema single-table star");
        assert_eq!(expanded.1.projection.len(), 2);
    }
}
