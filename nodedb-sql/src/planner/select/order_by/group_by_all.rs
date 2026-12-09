// SPDX-License-Identifier: Apache-2.0

//! `GROUP BY ALL`: the rows group by every SELECT-list item that holds no
//! aggregate, in SELECT-list order, as DuckDB defines it.
//!
//! The clause is rewritten to those items' expressions before any plan reads
//! it. HAVING, ORDER BY and the SELECT list then bind to the keys as they
//! bind to written keys. A SELECT list of aggregates only groups every row
//! into one group. A star lists its catalog columns, each a key. A star over
//! a relation with no fixed column list is refused.

use std::borrow::Cow;

use sqlparser::ast;

use super::star_columns::{StarColumns, StarExpansion};
use crate::aggregate_walk::contains_aggregate;
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;

/// `select` with `GROUP BY ALL` replaced by the keys it names. Borrowed
/// unchanged for any other GROUP BY.
pub(in crate::planner::select) fn expand_group_by_all<'s>(
    select: &'s ast::Select,
    functions: &FunctionRegistry,
    stars: &mut StarColumns<'_>,
) -> Result<Cow<'s, ast::Select>> {
    let ast::GroupByExpr::All(modifiers) = &select.group_by else {
        return Ok(Cow::Borrowed(select));
    };
    let mut keys = Vec::new();
    for item in &select.projection {
        match item {
            ast::SelectItem::UnnamedExpr(expr)
            | ast::SelectItem::ExprWithAlias { expr, .. }
            | ast::SelectItem::ExprWithAliases { expr, .. } => {
                if !contains_aggregate(expr, functions) {
                    keys.push(as_key(expr));
                }
            }
            ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..) => {
                match stars.expand(item)? {
                    StarExpansion::Columns(columns) => keys.extend(columns),
                    StarExpansion::Open { relation, .. } => {
                        return Err(SqlError::FeatureNotSupported {
                            detail: format!(
                                "`{item}` over \"{relation}\" in GROUP BY ALL has no fixed \
                                 column list. Name the columns instead"
                            ),
                        });
                    }
                }
            }
        }
    }
    let mut expanded = select.clone();
    expanded.group_by = ast::GroupByExpr::Expressions(keys, modifiers.clone());
    Ok(Cow::Owned(expanded))
}

/// `expr` as a written GROUP BY key.
///
/// A bare number key names a SELECT-list position. Parentheses keep a
/// constant item apart from a position, so it groups by its value.
fn as_key(expr: &ast::Expr) -> ast::Expr {
    match expr {
        ast::Expr::Value(_) | ast::Expr::UnaryOp { .. } => {
            ast::Expr::Nested(Box::new(expr.clone()))
        }
        _ => expr.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::SqlCatalogError;
    use crate::types::{CollectionInfo, ColumnInfo, EngineType, SqlCatalog, SqlDataType};
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    /// `t (a, b)` is strict. `s` is schemaless.
    struct Catalog;

    impl SqlCatalog for Catalog {
        fn get_collection(
            &self,
            _: nodedb_types::DatabaseId,
            name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            let (engine, columns): (EngineType, &[&str]) = match name {
                "t" => (EngineType::DocumentStrict, &["a", "b"]),
                "s" => (EngineType::DocumentSchemaless, &[]),
                _ => return Ok(None),
            };
            Ok(Some(CollectionInfo {
                name: name.into(),
                engine,
                columns: columns
                    .iter()
                    .map(|c| ColumnInfo {
                        name: (*c).into(),
                        data_type: SqlDataType::Int64,
                        nullable: true,
                        is_primary_key: false,
                        default: None,
                        raw_type: None,
                        int_width: None,
                        float_width: None,
                    })
                    .collect(),
                primary_key: None,
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: CollectionInfo::open_schema_for(engine),
                text_indexes: None,
                vector_indexes: None,
            }))
        }
    }

    /// The GROUP BY keys `GROUP BY ALL` expands to in `sql`, as SQL text.
    fn keys(sql: &str) -> Result<Vec<String>> {
        let statements = Parser::parse_sql(&GenericDialect {}, sql).expect("parses");
        let ast::Statement::Query(query) = &statements[0] else {
            panic!("not a query: {sql}");
        };
        let ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("not a SELECT: {sql}");
        };
        let functions = FunctionRegistry::new();
        let mut stars = StarColumns::new(&select.from, &Catalog, &functions, Default::default());
        let expanded = expand_group_by_all(select, &functions, &mut stars)?;
        match &expanded.group_by {
            ast::GroupByExpr::Expressions(exprs, _) => {
                Ok(exprs.iter().map(ToString::to_string).collect())
            }
            ast::GroupByExpr::All(_) => panic!("GROUP BY ALL stays unexpanded: {sql}"),
        }
    }

    #[test]
    fn every_item_without_an_aggregate_is_a_key_in_order() {
        assert_eq!(
            keys("SELECT lower(a) AS l, count(*), b FROM t GROUP BY ALL").expect("keys"),
            ["lower(a)", "b"]
        );
    }

    #[test]
    fn an_item_over_an_aggregate_is_no_key() {
        assert_eq!(
            keys("SELECT a, sum(b) + 1 AS s FROM t GROUP BY ALL").expect("keys"),
            ["a"]
        );
    }

    #[test]
    fn aggregates_only_group_every_row_into_one_group() {
        assert!(
            keys("SELECT count(*), sum(a) FROM t GROUP BY ALL")
                .expect("keys")
                .is_empty()
        );
    }

    #[test]
    fn a_constant_item_groups_by_its_value() {
        assert_eq!(
            keys("SELECT 1, count(*) FROM t GROUP BY ALL").expect("keys"),
            ["(1)"]
        );
    }

    #[test]
    fn a_star_lists_its_catalog_columns() {
        assert_eq!(
            keys("SELECT *, count(*) FROM t GROUP BY ALL").expect("keys"),
            ["\"t\".\"a\"", "\"t\".\"b\""]
        );
    }

    #[test]
    fn a_star_over_an_open_schema_is_refused() {
        let err = keys("SELECT *, count(*) FROM s GROUP BY ALL").expect_err("refused");
        let SqlError::FeatureNotSupported { detail } = &err else {
            panic!("expected FeatureNotSupported, got {err:?}");
        };
        assert!(
            detail.contains("`*`") && detail.contains("\"s\""),
            "{detail}"
        );
    }

    #[test]
    fn written_keys_stay() {
        assert_eq!(
            keys("SELECT a, count(*) FROM t GROUP BY b").expect("keys"),
            ["b"]
        );
    }
}
