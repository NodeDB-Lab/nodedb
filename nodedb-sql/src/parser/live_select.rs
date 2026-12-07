// SPDX-License-Identifier: Apache-2.0

//! Parser for `LIVE SELECT * FROM <collection>`.
//!
//! `LIVE` is not a standard PostgreSQL keyword recognized by `sqlparser`, so this
//! parser strips the leading `LIVE` token, parses the inner `SELECT` with
//! `PostgreSqlDialect`, and enforces the supported subscription form: an
//! un-filtered wildcard over a single unqualified collection.

use sqlparser::ast::{
    GroupByExpr, Select, SelectFlavor, SelectItem, SetExpr, Statement, TableFactor,
    WildcardAdditionalOptions,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

use crate::error::{Result, SqlError};
use crate::parser::normalize::normalize_object_name_checked;

/// Parsed representation of a `LIVE SELECT * FROM <collection>` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveSelectSpec {
    /// Normalized target collection name (case preserved when double-quoted).
    pub collection: String,
}

/// Parse a `LIVE SELECT * FROM <collection>` statement.
///
/// Accepts only `LIVE SELECT * FROM <collection>` (with optional trailing `;`).
/// Explicit projections, qualified wildcards, and `WHERE` clauses return
/// [`SqlError::FeatureNotSupported`] (`0A000`). Missing projections (`LIVE
/// SELECT FROM t`) or malformed syntax return [`SqlError::Parse`] (`42601`).
/// All other SQL clauses (`WITH`, `ORDER BY`, `LIMIT`, `OFFSET`, joins, set ops,
/// etc.) return [`SqlError::Unsupported`].
pub fn parse_live_select(sql: &str) -> Result<LiveSelectSpec> {
    let inner_sql = strip_live_prefix(sql)?;
    let dialect = PostgreSqlDialect {};
    let stmts = Parser::parse_sql(&dialect, inner_sql)?;
    let [Statement::Query(query)] = stmts.as_slice() else {
        return Err(SqlError::Parse {
            detail: "LIVE expects a SELECT * FROM <collection> statement".into(),
        });
    };

    reject_unsupported_query_clauses(query)?;
    let select = match query.body.as_ref() {
        SetExpr::Select(select) => select.as_ref(),
        _ => {
            return Err(SqlError::Unsupported {
                detail: "LIVE SELECT does not support set operations or parenthesized subqueries"
                    .into(),
            });
        }
    };

    validate_select(select)
}

fn strip_live_prefix(sql: &str) -> Result<&str> {
    let trimmed = sql.trim();
    if !trimmed
        .as_bytes()
        .get(..4)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"LIVE"))
    {
        return Err(SqlError::Parse {
            detail: "expected LIVE SELECT * FROM <collection>".into(),
        });
    }
    let after_live = trimmed.get(4..).ok_or_else(|| SqlError::Parse {
        detail: "expected LIVE SELECT * FROM <collection>".into(),
    })?;
    if !after_live.starts_with(char::is_whitespace) {
        return Err(SqlError::Parse {
            detail: "expected whitespace after LIVE in LIVE SELECT".into(),
        });
    }
    let rest = after_live.trim_start();
    if rest.is_empty() || rest.starts_with(';') {
        return Err(SqlError::Parse {
            detail: "expected SELECT * FROM <collection> after LIVE".into(),
        });
    }
    Ok(rest)
}

fn reject_unsupported_query_clauses(query: &sqlparser::ast::Query) -> Result<()> {
    if query.with.is_some() {
        return Err(SqlError::Unsupported {
            detail: "LIVE SELECT does not support CTEs (WITH clause)".into(),
        });
    }
    if query.order_by.is_some() {
        return Err(SqlError::Unsupported {
            detail: "LIVE SELECT does not support ORDER BY".into(),
        });
    }
    if query.limit_clause.is_some() {
        return Err(SqlError::Unsupported {
            detail: "LIVE SELECT does not support LIMIT or OFFSET".into(),
        });
    }
    if query.fetch.is_some() {
        return Err(SqlError::Unsupported {
            detail: "LIVE SELECT does not support FETCH".into(),
        });
    }
    if !query.locks.is_empty() || query.for_clause.is_some() {
        return Err(SqlError::Unsupported {
            detail: "LIVE SELECT does not support FOR clauses".into(),
        });
    }
    if query.settings.is_some() || query.format_clause.is_some() || !query.pipe_operators.is_empty()
    {
        return Err(SqlError::Unsupported {
            detail: "LIVE SELECT only supports SELECT * FROM <collection>".into(),
        });
    }
    Ok(())
}

fn validate_select(select: &Select) -> Result<LiveSelectSpec> {
    if select.flavor != SelectFlavor::Standard {
        return Err(SqlError::Unsupported {
            detail: "LIVE SELECT only supports standard SELECT * FROM <collection> syntax".into(),
        });
    }
    // `PostgreSqlDialect` permits empty projections (`SELECT FROM t`); reject explicitly.
    if select.projection.is_empty() {
        return Err(SqlError::Parse {
            detail: "LIVE SELECT requires '*' projection (`LIVE SELECT * FROM <collection>`)"
                .into(),
        });
    }
    if select.from.is_empty() {
        return Err(SqlError::Parse {
            detail: "LIVE SELECT requires FROM <collection>".into(),
        });
    }

    reject_unsupported_select_clauses(select)?;

    if select.exclude.is_some() {
        return Err(SqlError::FeatureNotSupported {
            detail: "LIVE SELECT only supports '*' projection (`LIVE SELECT * FROM <collection>`)"
                .into(),
        });
    }
    match select.projection.as_slice() {
        [SelectItem::Wildcard(opts)] if is_plain_wildcard(opts) => {}
        _ => {
            return Err(SqlError::FeatureNotSupported {
                detail:
                    "LIVE SELECT only supports '*' projection (`LIVE SELECT * FROM <collection>`)"
                        .into(),
            });
        }
    }

    if select.selection.is_some() {
        return Err(SqlError::FeatureNotSupported {
            detail: "LIVE SELECT does not support WHERE clauses".into(),
        });
    }

    if select.from.len() != 1 {
        return Err(SqlError::Unsupported {
            detail: "LIVE SELECT does not support joins or multiple tables".into(),
        });
    }
    let from_item = &select.from[0];
    if !from_item.joins.is_empty() {
        return Err(SqlError::Unsupported {
            detail: "LIVE SELECT does not support joins".into(),
        });
    }

    let collection = extract_collection(&from_item.relation)?;
    Ok(LiveSelectSpec { collection })
}

fn reject_unsupported_select_clauses(select: &Select) -> Result<()> {
    if select.distinct.is_some() {
        return Err(SqlError::Unsupported {
            detail: "LIVE SELECT does not support DISTINCT".into(),
        });
    }
    match &select.group_by {
        GroupByExpr::All(_) => {
            return Err(SqlError::Unsupported {
                detail: "LIVE SELECT does not support GROUP BY".into(),
            });
        }
        GroupByExpr::Expressions(exprs, _) if !exprs.is_empty() => {
            return Err(SqlError::Unsupported {
                detail: "LIVE SELECT does not support GROUP BY".into(),
            });
        }
        GroupByExpr::Expressions(_, _) => {}
    }
    if select.having.is_some() {
        return Err(SqlError::Unsupported {
            detail: "LIVE SELECT does not support HAVING".into(),
        });
    }
    if select.qualify.is_some() {
        return Err(SqlError::Unsupported {
            detail: "LIVE SELECT does not support QUALIFY".into(),
        });
    }
    if select.top.is_some()
        || select.select_modifiers.is_some()
        || !select.optimizer_hints.is_empty()
        || select.into.is_some()
        || select.value_table_mode.is_some()
        || !select.lateral_views.is_empty()
        || select.prewhere.is_some()
        || !select.connect_by.is_empty()
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
        || !select.named_window.is_empty()
    {
        return Err(SqlError::Unsupported {
            detail: "LIVE SELECT only supports SELECT * FROM <collection>".into(),
        });
    }
    Ok(())
}

fn extract_collection(relation: &TableFactor) -> Result<String> {
    let TableFactor::Table {
        name,
        alias,
        args,
        with_hints,
        version,
        with_ordinality,
        partitions,
        json_path,
        sample,
        index_hints,
    } = relation
    else {
        return Err(SqlError::Unsupported {
            detail: "LIVE SELECT only supports a single collection name in FROM".into(),
        });
    };

    if args.is_some() {
        return Err(SqlError::Unsupported {
            detail: "LIVE SELECT does not support table functions".into(),
        });
    }
    if alias.is_some()
        || !with_hints.is_empty()
        || version.is_some()
        || *with_ordinality
        || !partitions.is_empty()
        || json_path.is_some()
        || sample.is_some()
        || !index_hints.is_empty()
    {
        return Err(SqlError::Unsupported {
            detail: "LIVE SELECT does not support table aliases or modifiers".into(),
        });
    }

    normalize_object_name_checked(name)
}

fn is_plain_wildcard(options: &WildcardAdditionalOptions) -> bool {
    options.opt_ilike.is_none()
        && options.opt_exclude.is_none()
        && options.opt_except.is_none()
        && options.opt_replace.is_none()
        && options.opt_rename.is_none()
        && options.opt_alias.is_none()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_plain_and_quoted_live_select() {
        assert_eq!(
            parse_live_select("LIVE SELECT * FROM orders").expect("plain"),
            LiveSelectSpec {
                collection: "orders".into()
            }
        );
        assert_eq!(
            parse_live_select("  live   select  *  from  Orders ; ").expect("unquoted case folded"),
            LiveSelectSpec {
                collection: "orders".into()
            }
        );
        assert_eq!(
            parse_live_select(r#"LIVE SELECT * FROM "MixedCase""#).expect("quoted case preserved"),
            LiveSelectSpec {
                collection: "MixedCase".into()
            }
        );
        assert_eq!(
            parse_live_select(r#"live select * from "MyCollection";"#).expect("trailing semicolon"),
            LiveSelectSpec {
                collection: "MyCollection".into()
            }
        );
    }

    #[test]
    fn explicit_projection_and_where_return_feature_not_supported() {
        for sql in [
            "LIVE SELECT id FROM orders",
            "LIVE SELECT id, status FROM orders",
            "LIVE SELECT orders.* FROM orders",
            "LIVE SELECT *, id FROM orders",
            "LIVE SELECT * AS alias FROM orders",
            "LIVE SELECT * FROM orders WHERE status = 'open'",
            "LIVE SELECT id FROM orders WHERE status = 'open'",
        ] {
            let err = parse_live_select(sql).expect_err(sql);
            assert!(
                matches!(err, SqlError::FeatureNotSupported { .. }),
                "{sql}: expected FeatureNotSupported (0A000), got {err:?}"
            );
        }
    }

    #[test]
    fn missing_projection_or_malformed_syntax_return_parse_error() {
        for sql in [
            "",
            "SELECT * FROM orders",
            "LIVE",
            "LIVES SELECT * FROM orders",
            "LIVE ; SELECT * FROM orders",
            "LIVE SELECT FROM orders",
            "LIVE SELECT *",
            "LIVE SELECT * FROM",
            "LIVE INSERT INTO orders VALUES ('a')",
            "LIVE SELECT * FROM orders; SELECT * FROM users",
            "LIVE SELECT * FROM (",
        ] {
            let err = parse_live_select(sql).expect_err(sql);
            assert!(
                matches!(err, SqlError::Parse { .. }),
                "{sql}: expected Parse (42601), got {err:?}"
            );
        }
    }

    #[test]
    fn unsupported_clauses_joins_functions_and_qualifiers_are_rejected() {
        for sql in [
            "LIVE WITH c AS (SELECT * FROM orders) SELECT * FROM c",
            "LIVE SELECT * FROM orders ORDER BY id",
            "LIVE SELECT * FROM orders LIMIT 10",
            "LIVE SELECT * FROM orders OFFSET 5",
            "LIVE SELECT * FROM orders FETCH FIRST 5 ROWS ONLY",
            "LIVE SELECT * FROM orders FOR UPDATE",
            "LIVE SELECT * FROM orders UNION SELECT * FROM archive",
            "LIVE SELECT DISTINCT * FROM orders",
            "LIVE SELECT * FROM orders GROUP BY id",
            "LIVE SELECT * FROM orders HAVING count(*) > 1",
            "LIVE SELECT * FROM orders QUALIFY row_number() OVER () = 1",
            "LIVE SELECT * FROM orders JOIN users ON orders.uid = users.id",
            "LIVE SELECT * FROM orders, users",
            "LIVE SELECT * FROM generate_series(1, 5)",
            "LIVE SELECT * FROM (SELECT * FROM orders)",
            "LIVE SELECT * FROM orders AS o",
            "LIVE SELECT * FROM public.orders",
        ] {
            let err = parse_live_select(sql).expect_err(sql);
            assert!(
                matches!(err, SqlError::Unsupported { .. }),
                "{sql}: expected Unsupported, got {err:?}"
            );
        }
    }

    #[test]
    fn reserved_collection_identifier_requires_quoting() {
        let err = parse_live_select("LIVE SELECT * FROM match").expect_err("reserved keyword");
        assert!(
            matches!(err, SqlError::ReservedIdentifier { .. }),
            "expected ReservedIdentifier, got {err:?}"
        );
        assert_eq!(
            parse_live_select(r#"LIVE SELECT * FROM "match""#).expect("quoted reserved word"),
            LiveSelectSpec {
                collection: "match".into()
            }
        );
    }
}
