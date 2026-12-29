// SPDX-License-Identifier: Apache-2.0

//! Column references and bare-identifier conversion.

use sqlparser::ast::Ident;

use crate::error::{Result, SqlError};
use crate::parser::normalize::{SCHEMA_QUALIFIED_MSG, normalize_ident};
use crate::resolver::ColumnScope;
use crate::types::*;

/// SQL-standard niladic functions: written without parentheses. Parsers
/// emit them as bare identifiers; we promote them to function calls only when
/// unquoted and not shadowed by a declared column or output alias in scope.
/// Note: `version` is NOT a zero-arg SQL keyword function (`version()` needs
/// parentheses).
pub(crate) fn is_zero_arg_keyword_function(name: &str) -> bool {
    matches!(
        name,
        "current_timestamp"
            | "current_date"
            | "current_time"
            | "localtime"
            | "localtimestamp"
            | "current_user"
            | "current_role"
            | "current_schema"
            | "current_catalog"
            | "session_user"
            | "user"
    )
}

pub(super) fn convert_identifier(ident: &Ident, scope: &ColumnScope<'_>) -> Result<SqlExpr> {
    let name = normalize_ident(ident);
    // Quoted identifiers are always column references. Unquoted SQL niladic
    // keyword functions promote to function calls only when no declared
    // column or output alias with that name exists in scope.
    if ident.quote_style.is_none()
        && is_zero_arg_keyword_function(&name)
        && !scope.has_declared_or_output_column(&name)
    {
        if name == "current_schema" {
            return Ok(crate::resolver::expr::functions::current_schema_literal());
        }
        return Ok(SqlExpr::Function {
            name,
            args: vec![],
            distinct: false,
        });
    }
    if let Some(qualifiers) = scope.using_coalesce_qualifiers(&name) {
        return Ok(SqlExpr::Function {
            name: "coalesce".into(),
            args: qualifiers
                .into_iter()
                .map(|table| SqlExpr::Column {
                    table: Some(table),
                    name: name.clone(),
                })
                .collect(),
            distinct: false,
        });
    }
    let table = scope.column_qualifier(None, &name)?;
    Ok(SqlExpr::Column { table, name })
}

pub(super) fn convert_compound_identifier(
    parts: &[Ident],
    scope: &ColumnScope<'_>,
) -> Result<SqlExpr> {
    if parts.len() >= 3 {
        let qualified: String = parts
            .iter()
            .map(normalize_ident)
            .collect::<Vec<_>>()
            .join(".");
        return Err(SqlError::Unsupported {
            detail: format!(
                "schema-qualified column reference '{qualified}': {SCHEMA_QUALIFIED_MSG}"
            ),
        });
    }
    let table = normalize_ident(&parts[0]);
    let name = normalize_ident(&parts[1]);
    let table = scope.column_qualifier(Some(&table), &name)?;
    Ok(SqlExpr::Column { table, name })
}

#[cfg(test)]
mod tests {
    use sqlparser::ast::Expr;

    use crate::error::SqlError;
    use crate::resolver::ColumnScope;
    use crate::resolver::expr::convert::convert_expr;
    use crate::resolver::expr::convert::entry::tests::first_select_expr;
    use crate::types::*;

    #[test]
    fn compound_identifier_two_parts_is_column() {
        let expr = first_select_expr("SELECT t.col FROM t");
        let result = convert_expr(&expr, &ColumnScope::Unchecked).expect("should succeed");
        match result {
            SqlExpr::Column {
                table: Some(t),
                name,
            } => {
                assert_eq!(t, "t");
                assert_eq!(name, "col");
            }
            other => panic!("expected Column with table, got {other:?}"),
        }
    }

    #[test]
    fn compound_identifier_three_parts_rejected() {
        // schema.table.col — should be rejected.
        use sqlparser::ast::Ident;
        let parts = vec![Ident::new("schema"), Ident::new("table"), Ident::new("col")];
        let expr = Expr::CompoundIdentifier(parts);
        let err = convert_expr(&expr, &ColumnScope::Unchecked).unwrap_err();
        assert!(
            matches!(err, SqlError::Unsupported { .. }),
            "expected Unsupported, got {err:?}"
        );
        let msg = format!("{err}");
        assert!(
            msg.contains("schema.table.col") || msg.contains("schema-qualified"),
            "error should mention the qualified name: {msg}"
        );
    }

    #[test]
    fn compound_identifier_four_parts_rejected() {
        use sqlparser::ast::Ident;
        let parts = vec![
            Ident::new("a"),
            Ident::new("b"),
            Ident::new("c"),
            Ident::new("d"),
        ];
        let expr = Expr::CompoundIdentifier(parts);
        let err = convert_expr(&expr, &ColumnScope::Unchecked).unwrap_err();
        assert!(
            matches!(err, SqlError::Unsupported { .. }),
            "expected Unsupported, got {err:?}"
        );
    }

    /// `"userId"` with the PostgreSQL dialect is an identifier (quoted,
    /// case-preserved), not a string literal.
    #[test]
    fn double_quoted_is_identifier_not_literal() {
        let expr = first_select_expr(r#"SELECT "userId" FROM users"#);
        match expr {
            Expr::Identifier(ident) => {
                assert_eq!(ident.value, "userId");
                assert_eq!(ident.quote_style, Some('"'));
            }
            other => panic!("expected Identifier, got {other:?}"),
        }
    }

    /// A double-quoted identifier in the SELECT list resolves as `SqlExpr::Column`
    /// with the exact case preserved (not lowercased, because it was quoted).
    #[test]
    fn double_quoted_select_col_case_preserved() {
        let expr = first_select_expr(r#"SELECT "userId" FROM users"#);
        let sql_expr =
            convert_expr(&expr, &ColumnScope::Unchecked).expect("convert_expr should succeed");
        match sql_expr {
            SqlExpr::Column { name, table } => {
                assert_eq!(
                    name, "userId",
                    "case must be preserved for quoted identifier"
                );
                assert_eq!(table, None, "no table qualifier expected");
            }
            other => panic!("expected Column, got {other:?}"),
        }
    }

    #[test]
    fn bare_version_resolves_as_column_not_function() {
        let expr = first_select_expr("SELECT version FROM u6");
        let sql_expr = convert_expr(&expr, &ColumnScope::Unchecked).expect("version resolves");
        assert!(
            matches!(
                sql_expr,
                SqlExpr::Column {
                    table: None,
                    ref name,
                } if name == "version"
            ),
            "expected Column(version), got {sql_expr:?}"
        );
    }

    #[test]
    fn quoted_keyword_identifiers_resolve_as_columns() {
        for sql in [
            r#"SELECT "version" FROM u6"#,
            r#"SELECT "user" FROM u7"#,
            r#"SELECT "current_date" FROM u7"#,
            r#"SELECT "current_schema" FROM u7"#,
            r#"SELECT "current_timestamp" FROM u7"#,
        ] {
            let expr = first_select_expr(sql);
            let sql_expr = convert_expr(&expr, &ColumnScope::Unchecked).expect(sql);
            assert!(
                matches!(sql_expr, SqlExpr::Column { table: None, .. }),
                "{sql}: expected Column, got {sql_expr:?}"
            );
        }
    }

    #[test]
    fn qualified_keyword_identifiers_resolve_as_columns() {
        for (sql, expected_col) in [
            ("SELECT u6.version FROM u6", "version"),
            (r#"SELECT u6."version" FROM u6"#, "version"),
            (r#"SELECT u7."user" FROM u7"#, "user"),
            ("SELECT u7.current_date FROM u7", "current_date"),
            ("SELECT u7.current_schema FROM u7", "current_schema"),
        ] {
            let expr = first_select_expr(sql);
            let sql_expr = convert_expr(&expr, &ColumnScope::Unchecked).expect(sql);
            let expected_tbl = if expected_col == "version" {
                "u6"
            } else {
                "u7"
            };
            assert!(
                matches!(
                    sql_expr,
                    SqlExpr::Column {
                        table: Some(ref tbl),
                        ref name,
                    } if tbl == expected_tbl && name == expected_col
                ),
                "{sql}: expected Column({expected_tbl}.{expected_col}), got {sql_expr:?}"
            );
        }
    }

    #[test]
    fn unquoted_current_schema_prefers_declared_column_else_public() {
        use crate::resolver::columns::{ResolvedTable, TableScope};
        let declared_scope = TableScope::single(ResolvedTable {
            name: "u7".into(),
            alias: None,
            info: CollectionInfo {
                name: "u7".into(),
                engine: EngineType::DocumentStrict,
                columns: vec![ColumnInfo {
                    name: "current_schema".into(),
                    data_type: SqlDataType::String,
                    nullable: true,
                    is_primary_key: false,
                    default: None,
                    raw_type: None,
                    int_width: None,
                    float_width: None,
                }],
                primary_key: None,
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: false,
                text_indexes: None,
                vector_indexes: None,
            },
        })
        .expect("scope");

        let expr = first_select_expr("SELECT current_schema FROM u7");
        let sql_expr =
            convert_expr(&expr, &ColumnScope::Relations(&declared_scope)).expect("column");
        assert!(
            matches!(
                sql_expr,
                SqlExpr::Column {
                    table: None,
                    ref name,
                } if name == "current_schema"
            ),
            "expected Column(current_schema), got {sql_expr:?}"
        );

        let empty_scope = TableScope::new();
        let bare = first_select_expr("SELECT current_schema");
        let sql_expr = convert_expr(&bare, &ColumnScope::Relations(&empty_scope)).expect("literal");
        assert!(
            matches!(sql_expr, SqlExpr::Literal(SqlValue::String(ref s)) if s == "public"),
            "expected Literal(\"public\"), got {sql_expr:?}"
        );
    }
}
