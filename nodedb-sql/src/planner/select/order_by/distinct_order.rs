// SPDX-License-Identifier: Apache-2.0

//! `SELECT DISTINCT ... ORDER BY` select-list membership check.
//!
//! Plain `SELECT DISTINCT` requires every `ORDER BY` expression to appear in
//! the select list (SQLSTATE `42P10`), unless covered by an output alias,
//! positional target (already resolved upstream), or wildcard (`*` / `t.*`).

use sqlparser::ast;

use super::aliases::{exprs_eq, order_by_output_names};
use crate::error::{Result, SqlError};
use crate::parser::normalize::{normalize_ident, normalize_object_name_checked};
use crate::planner::ast_helpers::single_table_qualifiers;
use crate::planner::column_qualifiers::unqualify_columns;
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::resolver::expr::convert_expr;

/// Reject plain `SELECT DISTINCT` queries whose `ORDER BY` contains an
/// expression absent from the select list.
pub(in crate::planner::select) fn check_distinct_order_by(
    select: &ast::Select,
    order_by: Option<&ast::OrderBy>,
    scope: &TableScope,
) -> Result<()> {
    if !matches!(select.distinct, Some(ast::Distinct::Distinct)) {
        return Ok(());
    }
    let Some(ast::OrderBy {
        kind: ast::OrderByKind::Expressions(exprs),
        ..
    }) = order_by
    else {
        return Ok(());
    };
    if exprs.is_empty() {
        return Ok(());
    }

    let output_names = order_by_output_names(&select.projection);
    let sort_scope = scope.with_output_names(output_names.clone());
    let single_qualifiers = scope.single_table().map(single_table_qualifiers);

    for order_item in exprs {
        if !order_expr_in_select_list(
            &order_item.expr,
            &select.projection,
            &output_names,
            scope,
            &sort_scope,
            single_qualifiers.as_deref(),
        ) {
            return Err(SqlError::InvalidColumnReference {
                detail: "for SELECT DISTINCT, ORDER BY expressions must appear in select list"
                    .into(),
                secondary: None,
            });
        }
    }
    Ok(())
}

fn order_expr_in_select_list(
    order_expr: &ast::Expr,
    projection: &[ast::SelectItem],
    output_names: &[String],
    scope: &TableScope,
    sort_scope: &TableScope,
    single_qualifiers: Option<&[&str]>,
) -> bool {
    let bare_order = unwrap_nested(order_expr);

    // 1. Bare identifier matching an explicit SELECT alias or unnamed scalar output name.
    if let ast::Expr::Identifier(ident) = bare_order {
        let needle = normalize_ident(ident);
        if output_names.iter().any(|name| name == &needle) {
            return true;
        }
    }

    // 2. Column covered by `*` or `t.*`.
    if column_covered_by_wildcard(bare_order, projection, scope) {
        return true;
    }

    // 3. Structural / canonical expression match against any projected SELECT item.
    let order_canonical = canonical_expr_key(bare_order, sort_scope, single_qualifiers);
    for item in projection {
        let item_expr = match item {
            ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } => e,
            _ => continue,
        };
        if exprs_eq(bare_order, item_expr) {
            return true;
        }
        if let Some(ref ord_key) = order_canonical
            && let Some(item_key) = canonical_expr_key(item_expr, sort_scope, single_qualifiers)
            && ord_key == &item_key
        {
            return true;
        }
    }

    false
}

fn column_covered_by_wildcard(
    expr: &ast::Expr,
    projection: &[ast::SelectItem],
    scope: &TableScope,
) -> bool {
    let (qualifier, col_name) = match expr {
        ast::Expr::Identifier(ident) => (None, normalize_ident(ident)),
        ast::Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            (Some(normalize_ident(&parts[0])), normalize_ident(&parts[1]))
        }
        _ => return false,
    };

    for item in projection {
        match item {
            ast::SelectItem::Wildcard(_) => return true,
            ast::SelectItem::QualifiedWildcard(
                ast::SelectItemQualifiedWildcardKind::ObjectName(obj),
                _,
            ) => {
                let Ok(star_rel) = normalize_object_name_checked(obj) else {
                    continue;
                };
                match &qualifier {
                    Some(q) if q == &star_rel => return true,
                    None => {
                        if let Some(resolved) = scope.resolve_table_for_column(None, &col_name)
                            && resolved.ref_name() == star_rel
                        {
                            return true;
                        }
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
    false
}

fn canonical_expr_key(
    expr: &ast::Expr,
    sort_scope: &TableScope,
    single_qualifiers: Option<&[&str]>,
) -> Option<String> {
    let mut converted = convert_expr(expr, &ColumnScope::Relations(sort_scope)).ok()?;
    if let Some(names) = single_qualifiers {
        unqualify_columns(&mut converted, names);
    }
    Some(format!("{converted:?}"))
}

fn unwrap_nested(mut expr: &ast::Expr) -> &ast::Expr {
    while let ast::Expr::Nested(inner) = expr {
        expr = inner;
    }
    expr
}

#[cfg(test)]
mod tests {
    use nodedb_types::DatabaseId;

    use crate::error::SqlError;
    use crate::types::{
        CollectionInfo, ColumnInfo, EngineType, SqlCatalog, SqlCatalogError, SqlDataType,
    };

    struct TestCatalog;

    fn col(name: &str, data_type: SqlDataType) -> ColumnInfo {
        ColumnInfo {
            name: name.into(),
            data_type,
            nullable: true,
            is_primary_key: name == "id",
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        }
    }

    fn table(name: &str, cols: &[(&str, SqlDataType)]) -> CollectionInfo {
        CollectionInfo {
            name: name.into(),
            engine: EngineType::DocumentStrict,
            columns: cols.iter().map(|(n, t)| col(n, t.clone())).collect(),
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

    impl SqlCatalog for TestCatalog {
        fn get_collection(
            &self,
            _database_id: DatabaseId,
            name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            match name {
                "t" => Ok(Some(table(
                    "t",
                    &[
                        ("id", SqlDataType::Int64),
                        ("g", SqlDataType::String),
                        ("v", SqlDataType::Int64),
                    ],
                ))),
                "u" => Ok(Some(table(
                    "u",
                    &[("id", SqlDataType::Int64), ("b", SqlDataType::String)],
                ))),
                _ => Ok(None),
            }
        }
    }

    #[test]
    fn distinct_order_by_missing_expression_is_refused() {
        for sql in [
            "SELECT DISTINCT g FROM t ORDER BY id",
            "SELECT DISTINCT g FROM t ORDER BY g, id",
            "SELECT DISTINCT g FROM t ORDER BY v + 1",
            "SELECT DISTINCT g FROM t GROUP BY g, v ORDER BY v",
            "SELECT DISTINCT t.g FROM t JOIN u ON t.id = u.id ORDER BY u.b",
            "SELECT DISTINCT t.* FROM t JOIN u ON t.id = u.id ORDER BY u.b",
        ] {
            let err = crate::plan_sql(sql, &TestCatalog)
                .expect_err(&format!("must refuse DISTINCT ORDER BY: {sql}"));
            assert!(
                matches!(err, SqlError::InvalidColumnReference { .. }),
                "expected InvalidColumnReference for `{sql}`, got {err:?}"
            );
        }
    }

    #[test]
    fn distinct_order_by_valid_expressions_are_allowed() {
        for sql in [
            "SELECT DISTINCT g FROM t ORDER BY g",
            "SELECT DISTINCT g FROM t ORDER BY t.g",
            "SELECT DISTINCT t.g FROM t ORDER BY g",
            "SELECT DISTINCT g AS grp FROM t ORDER BY grp",
            "SELECT DISTINCT g AS grp FROM t ORDER BY g",
            "SELECT DISTINCT g FROM t ORDER BY 1",
            "SELECT DISTINCT v + 1 AS w FROM t ORDER BY w",
            "SELECT DISTINCT v + 1 AS w FROM t ORDER BY v + 1",
            "SELECT DISTINCT * FROM t ORDER BY id",
            "SELECT DISTINCT t.* FROM t JOIN u ON t.id = u.id ORDER BY t.id",
            "SELECT DISTINCT ON (g) g FROM t ORDER BY g, id",
        ] {
            crate::plan_sql(sql, &TestCatalog)
                .unwrap_or_else(|err| panic!("valid DISTINCT query `{sql}` failed: {err:?}"));
        }
    }
}
