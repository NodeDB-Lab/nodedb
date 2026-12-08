// SPDX-License-Identifier: Apache-2.0

//! Parser for the SELECT body of `CREATE MATERIALIZED VIEW ... STREAMING`.
//!
//! Uses sqlparser AST directly instead of string splitting so expressions with
//! commas (such as `doc_get(new_value, '$.total')`), unknown SELECT items,
//! ungrouped columns, `DISTINCT` aggregates, unsupported clauses (`JOIN`,
//! `ORDER BY`, `LIMIT`, `HAVING`), and malformed `WHERE` filters are handled
//! consistently and never silently dropped or accepted.

use sqlparser::ast::{
    self, DuplicateTreatment, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr,
    SelectItem, SetExpr, Statement, TableFactor,
};

use crate::error::{Result, SqlError};
use crate::parser::normalize::{normalize_ident, normalize_object_name_checked};
use crate::parser::streaming_mv_filter::compile_streaming_mv_filter;

/// Aggregate function kind in a streaming materialized view query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamingMvAggKind {
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

/// One aggregate projection entry in a parsed streaming MV query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamingMvAggSpec {
    pub output_name: String,
    pub kind: StreamingMvAggKind,
    pub input_expr: String,
}

/// Whether a `COUNT` input text is a non-null literal, so the call counts
/// every event.
///
/// A stored definition holds the argument as written, such as `1` or `'x'`.
pub fn is_count_literal(input_expr: &str) -> bool {
    let text = input_expr.trim();
    text.eq_ignore_ascii_case("true")
        || text.eq_ignore_ascii_case("false")
        || (text.len() >= 2 && text.starts_with('\'') && text.ends_with('\''))
        || (text.starts_with(|c: char| c.is_ascii_digit()) && text.parse::<f64>().is_ok())
}

/// Validated streaming MV SELECT definition returned by [`parse_streaming_mv_query`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamingMvQuerySpec {
    pub source_stream: String,
    pub group_by_columns: Vec<String>,
    pub aggregates: Vec<StreamingMvAggSpec>,
    pub filter_expr: Option<String>,
    pub filter_columns: Vec<String>,
}

/// Parse and validate the `SELECT ... FROM <stream> [WHERE ...] [GROUP BY ...]`
/// body of a `CREATE MATERIALIZED VIEW ... STREAMING` statement.
pub fn parse_streaming_mv_query(query_sql: &str) -> Result<StreamingMvQuerySpec> {
    let statements = super::statement::parse_sql(query_sql)?;
    if statements.len() != 1 {
        return Err(SqlError::Parse {
            detail: "streaming MV accepts a single SELECT statement".into(),
        });
    }
    let Statement::Query(query) = &statements[0] else {
        return Err(SqlError::Parse {
            detail: "expected SELECT in streaming materialized view".into(),
        });
    };

    if query.with.is_some()
        || query.order_by.is_some()
        || query.limit_clause.is_some()
        || query.fetch.is_some()
        || !query.locks.is_empty()
    {
        return Err(SqlError::Unsupported {
            detail: "streaming MV does not support CTEs, ORDER BY, LIMIT, OFFSET, FETCH, or FOR \
                     clauses"
                .into(),
        });
    }

    let SetExpr::Select(select) = query.body.as_ref() else {
        return Err(SqlError::Unsupported {
            detail: "streaming MV set operations are not supported".into(),
        });
    };

    if select.distinct.is_some() || select.having.is_some() || select.qualify.is_some() {
        return Err(SqlError::Unsupported {
            detail: "streaming MV does not support DISTINCT, HAVING, or QUALIFY clauses".into(),
        });
    }

    if select.from.len() != 1 || !select.from[0].joins.is_empty() {
        return Err(SqlError::Parse {
            detail: "expected a single FROM <stream> source in streaming MV".into(),
        });
    }
    let TableFactor::Table { name, args, .. } = &select.from[0].relation else {
        return Err(SqlError::Unsupported {
            detail: "streaming MV FROM source must be a change stream name".into(),
        });
    };
    if args.is_some() {
        return Err(SqlError::Unsupported {
            detail: "streaming MV does not support table-valued functions in FROM".into(),
        });
    }
    let source_stream = normalize_object_name_checked(name)?;

    let group_by_columns = parse_group_by(&select.group_by)?;

    let (filter_expr, filter_columns) = match &select.selection {
        Some(where_expr) => {
            let text = where_expr.to_string();
            let compiled = compile_streaming_mv_filter(&text)?;
            let columns = nodedb_query::expr_parse::referenced_columns(&compiled);
            (Some(text), columns)
        }
        None => (None, Vec::new()),
    };

    let aggregates = parse_projection(&select.projection, &group_by_columns)?;
    if aggregates.is_empty() {
        return Err(SqlError::Parse {
            detail:
                "streaming MV requires at least one aggregate function (COUNT, SUM, MIN, MAX, AVG)"
                    .into(),
        });
    }

    Ok(StreamingMvQuerySpec {
        source_stream,
        group_by_columns,
        aggregates,
        filter_expr,
        filter_columns,
    })
}

fn parse_group_by(group_by: &GroupByExpr) -> Result<Vec<String>> {
    let exprs = match group_by {
        GroupByExpr::All(_) => {
            return Err(SqlError::Unsupported {
                detail: "streaming MV does not support GROUP BY ALL".into(),
            });
        }
        GroupByExpr::Expressions(exprs, modifiers) => {
            if !modifiers.is_empty() {
                return Err(SqlError::Unsupported {
                    detail: "streaming MV does not support GROUPING SETS, ROLLUP, or CUBE".into(),
                });
            }
            exprs
        }
    };

    let mut cols = Vec::with_capacity(exprs.len());
    for expr in exprs {
        match expr {
            Expr::Identifier(ident) => cols.push(normalize_ident(ident)),
            other => {
                return Err(SqlError::Unsupported {
                    detail: format!(
                        "streaming MV GROUP BY requires plain column names, got '{other}'"
                    ),
                });
            }
        }
    }
    Ok(cols)
}

fn parse_projection(
    items: &[SelectItem],
    group_by_columns: &[String],
) -> Result<Vec<StreamingMvAggSpec>> {
    let mut aggregates = Vec::new();
    for item in items {
        let (expr, alias) = match item {
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => {
                return Err(SqlError::Unsupported {
                    detail: "streaming MV SELECT list cannot contain `*`; list GROUP BY columns \
                             and aggregate calls explicitly"
                        .into(),
                });
            }
            SelectItem::UnnamedExpr(expr) => (expr, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(normalize_ident(alias))),
            SelectItem::ExprWithAliases { .. } => {
                return Err(SqlError::Unsupported {
                    detail: format!("streaming MV SELECT item '{item}' takes one alias"),
                });
            }
        };

        match expr {
            Expr::Identifier(ident) => {
                let col = normalize_ident(ident);
                if !group_by_columns.iter().any(|g| g == &col) {
                    return Err(SqlError::UngroupedColumn { column: col });
                }
            }
            Expr::Function(func) => {
                aggregates.push(parse_aggregate_call(func, alias)?);
            }
            other => {
                return Err(SqlError::Unsupported {
                    detail: format!(
                        "unsupported SELECT item in streaming MV: '{other}'; only GROUP BY \
                         columns and COUNT/SUM/MIN/MAX/AVG aggregates are supported"
                    ),
                });
            }
        }
    }
    Ok(aggregates)
}

fn parse_aggregate_call(func: &ast::Function, alias: Option<String>) -> Result<StreamingMvAggSpec> {
    if func.over.is_some() || func.filter.is_some() || !func.within_group.is_empty() {
        return Err(SqlError::Unsupported {
            detail: format!(
                "streaming MV aggregate '{func}' does not support OVER, FILTER, or WITHIN GROUP"
            ),
        });
    }

    let fn_name = normalize_object_name_checked(&func.name)?;
    let kind = match fn_name.to_ascii_uppercase().as_str() {
        "COUNT" => StreamingMvAggKind::Count,
        "SUM" => StreamingMvAggKind::Sum,
        "MIN" => StreamingMvAggKind::Min,
        "MAX" => StreamingMvAggKind::Max,
        "AVG" => StreamingMvAggKind::Avg,
        _ => {
            return Err(SqlError::Unsupported {
                detail: format!(
                    "unsupported function '{fn_name}' in streaming MV; expected COUNT, SUM, \
                     MIN, MAX, or AVG"
                ),
            });
        }
    };

    let FunctionArguments::List(arg_list) = &func.args else {
        return Err(SqlError::Parse {
            detail: format!("aggregate '{func}' expects a parenthesized argument list"),
        });
    };
    if matches!(
        arg_list.duplicate_treatment,
        Some(DuplicateTreatment::Distinct)
    ) {
        return Err(SqlError::Unsupported {
            detail: format!("DISTINCT in streaming MV aggregate '{func}' is not supported"),
        });
    }
    if arg_list.args.len() != 1 {
        return Err(SqlError::Parse {
            detail: format!(
                "aggregate '{fn_name}' expects exactly 1 argument, got {}",
                arg_list.args.len()
            ),
        });
    }

    let input_expr = match &arg_list.args[0] {
        FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => {
            if kind != StreamingMvAggKind::Count {
                return Err(SqlError::Parse {
                    detail: format!("{fn_name}(*) is only valid with COUNT(*)"),
                });
            }
            String::new()
        }
        FunctionArg::Unnamed(FunctionArgExpr::Expr(inner)) => match inner {
            Expr::Identifier(ident) => {
                let column = normalize_ident(ident);
                // The stored text of such a column reads as a literal.
                if kind == StreamingMvAggKind::Count && is_count_literal(&column) {
                    return Err(SqlError::Unsupported {
                        detail: format!(
                            "streaming MV cannot COUNT the column '{column}': its name reads \
                             as a literal"
                        ),
                    });
                }
                column
            }
            Expr::Value(literal)
                if kind == StreamingMvAggKind::Count
                    && matches!(
                        literal.value,
                        ast::Value::Number(..)
                            | ast::Value::SingleQuotedString(_)
                            | ast::Value::Boolean(_)
                    ) =>
            {
                String::new()
            }
            Expr::Function(inner_fn) => {
                extract_doc_get_call(inner_fn).ok_or_else(|| SqlError::Unsupported {
                    detail: format!(
                        "streaming MV aggregate argument '{inner}' must be a column name or `*`"
                    ),
                })?
            }
            other => {
                return Err(SqlError::Unsupported {
                    detail: format!(
                        "streaming MV aggregate argument '{other}' must be a column name or `*`"
                    ),
                });
            }
        },
        other => {
            return Err(SqlError::Unsupported {
                detail: format!(
                    "unsupported aggregate argument '{other}' in streaming MV aggregate"
                ),
            });
        }
    };

    let output_name = alias.unwrap_or_else(|| {
        func.to_string()
            .to_lowercase()
            .replace(['(', ')', '*', ' '], "_")
    });

    Ok(StreamingMvAggSpec {
        output_name,
        kind,
        input_expr,
    })
}

fn extract_doc_get_call(func: &ast::Function) -> Option<String> {
    let name = normalize_object_name_checked(&func.name).ok()?;
    if !name.eq_ignore_ascii_case("doc_get") {
        return None;
    }
    let FunctionArguments::List(arg_list) = &func.args else {
        return None;
    };
    if arg_list.args.len() != 2 {
        return None;
    }
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(target))) = &arg_list.args[0]
    else {
        return None;
    };
    if !target.value.eq_ignore_ascii_case("new_value") {
        return None;
    }
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(val_with_span))) = &arg_list.args[1]
    else {
        return None;
    };
    let ast::Value::SingleQuotedString(path) = &val_with_span.value else {
        return None;
    };
    // Only a top-level field is read: the processor looks the name up in the
    // body object, so a nested path would read nothing and sum to NULL.
    if !path.starts_with("$.") || path.len() <= 2 || path[2..].contains(['.', '[', ']']) {
        return None;
    }
    Some(format!("doc_get(new_value, '{path}')"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_unknown_select_items_ungrouped_columns_and_distinct() {
        assert!(matches!(
            parse_streaming_mv_query("SELECT a + b, COUNT(*) FROM s"),
            Err(SqlError::Unsupported { .. })
        ));
        assert!(matches!(
            parse_streaming_mv_query("SELECT status, COUNT(*) FROM s"),
            Err(SqlError::UngroupedColumn { .. })
        ));
        assert!(matches!(
            parse_streaming_mv_query("SELECT foo(x), COUNT(*) FROM s"),
            Err(SqlError::Unsupported { .. })
        ));
        assert!(matches!(
            parse_streaming_mv_query("SELECT SUM(a + b) FROM s"),
            Err(SqlError::Unsupported { .. })
        ));
        assert!(matches!(
            parse_streaming_mv_query("SELECT COUNT(DISTINCT status) FROM s"),
            Err(SqlError::Unsupported { .. })
        ));
        assert!(matches!(
            parse_streaming_mv_query("SELECT *, COUNT(*) FROM s"),
            Err(SqlError::Unsupported { .. })
        ));
    }

    #[test]
    fn refuses_a_where_the_view_cannot_evaluate() {
        for predicate in [
            "COUNT(*) > 1",
            "row_number() OVER () = 1",
            "nextval('q') > 1",
            "bm25_score(body, 'x') > 0",
            "text_match(body, 'x')",
            "s.total > 1",
            "doc_get(new_value, '$.total') > 1",
            "old_value IS NULL",
        ] {
            let sql = format!("SELECT COUNT(*) FROM s WHERE {predicate}");
            let result = parse_streaming_mv_query(&sql);
            assert!(
                matches!(result, Err(SqlError::Unsupported { .. })),
                "{predicate}: {result:?}"
            );
        }
    }

    #[test]
    fn accepts_a_row_predicate_and_lists_its_columns() {
        let spec = parse_streaming_mv_query(
            "SELECT COUNT(*) FROM s WHERE event_type = 'INSERT' AND total BETWEEN 1 AND 5 \
             AND name LIKE 'a%' AND status IN ('x', 'y') AND upper(region) = 'EU' \
             AND note IS NOT NULL",
        )
        .expect("a row predicate must be accepted");
        assert_eq!(
            spec.filter_columns,
            ["event_type", "total", "name", "status", "region", "note"]
        );
    }

    #[test]
    fn count_of_a_non_null_literal_counts_every_event() {
        for call in ["COUNT(1)", "COUNT('x')", "COUNT(true)"] {
            let spec = parse_streaming_mv_query(&format!("SELECT {call} AS c FROM s"))
                .unwrap_or_else(|e| panic!("{call}: {e}"));
            assert_eq!(spec.aggregates[0].input_expr, "", "{call}");
        }
        for call in ["COUNT(NULL)", "SUM(1)", "COUNT(\"1\")"] {
            let result = parse_streaming_mv_query(&format!("SELECT {call} AS c FROM s"));
            assert!(
                matches!(result, Err(SqlError::Unsupported { .. })),
                "{call}: {result:?}"
            );
        }
    }

    #[test]
    fn parses_doc_get_without_splitting_on_comma() {
        let spec = parse_streaming_mv_query(
            "SELECT status, SUM(doc_get(new_value, '$.total')) AS s FROM orders_stream GROUP BY status",
        )
        .expect("doc_get aggregate must parse");
        assert_eq!(spec.aggregates.len(), 1);
        assert_eq!(
            spec.aggregates[0].input_expr,
            "doc_get(new_value, '$.total')"
        );
    }

    #[test]
    fn a_nested_doc_get_path_is_refused() {
        for path in ["$.a.b", "$.a[0]"] {
            let result = parse_streaming_mv_query(&format!(
                "SELECT SUM(doc_get(new_value, '{path}')) AS s FROM orders_stream"
            ));
            assert!(
                matches!(result, Err(SqlError::Unsupported { .. })),
                "{path}: {result:?}"
            );
        }
    }
}
