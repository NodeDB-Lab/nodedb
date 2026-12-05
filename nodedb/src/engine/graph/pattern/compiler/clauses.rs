// SPDX-License-Identifier: BUSL-1.1

//! RETURN and ORDER BY clause parsers (WHERE lives in `where_clause.rs`).
//!
//! Each parser reads its whole section. Text it cannot read is a
//! `BadRequest` error, never a dropped predicate or column.

use super::super::ast::{OrderByColumn, ReturnColumn};
use super::helpers::{bad, find_keyword_all, split_top_level_commas, top_level_mask};
pub(super) use super::where_clause::parse_where;

/// Parse the RETURN section into columns and the DISTINCT flag. `*` means
/// every bound variable and gives no columns.
pub(super) fn parse_return(text: &str) -> crate::Result<(Vec<ReturnColumn>, bool)> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(bad("MATCH: RETURN needs at least one column"));
    }
    if trimmed == "*" {
        return Ok((Vec::new(), false));
    }

    let mask = top_level_mask(trimmed);
    let (effective, distinct) = match find_keyword_all(trimmed, &mask, "DISTINCT").first() {
        Some(&(0, end)) => (trimmed[end..].trim(), true),
        _ => (trimmed, false),
    };
    if effective.is_empty() {
        return Err(bad("MATCH: RETURN DISTINCT needs at least one column"));
    }

    let columns = split_top_level_commas(effective)
        .into_iter()
        .map(parse_return_column)
        .collect::<crate::Result<Vec<_>>>()?;
    Ok((columns, distinct))
}

fn parse_return_column(col: &str) -> crate::Result<ReturnColumn> {
    let col = col.trim();
    if col.is_empty() {
        return Err(bad("MATCH: empty column in RETURN"));
    }
    let mask = top_level_mask(col);
    let Some(&(as_start, as_end)) = find_keyword_all(col, &mask, "AS").last() else {
        return Ok(ReturnColumn {
            expr: col.to_string(),
            alias: None,
        });
    };
    let expr = col[..as_start].trim();
    let alias = col[as_end..].trim();
    if expr.is_empty() || alias.is_empty() || alias.contains(char::is_whitespace) {
        return Err(bad(format!(
            "MATCH: RETURN column must be <expr> [AS <alias>], found '{col}'"
        )));
    }
    Ok(ReturnColumn {
        expr: expr.to_string(),
        alias: Some(alias.to_string()),
    })
}

/// Parse the ORDER BY section. Each column takes an optional `ASC` or
/// `DESC`, in any case.
pub(super) fn parse_order_by(text: &str) -> crate::Result<Vec<OrderByColumn>> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(bad("MATCH: ORDER BY needs at least one column"));
    }
    split_top_level_commas(trimmed)
        .into_iter()
        .map(|col| {
            let col = col.trim();
            let (expr, ascending) = match col.rsplit_once(char::is_whitespace) {
                Some((head, dir)) if dir.eq_ignore_ascii_case("DESC") => (head.trim(), false),
                Some((head, dir)) if dir.eq_ignore_ascii_case("ASC") => (head.trim(), true),
                _ => (col, true),
            };
            if expr.is_empty() {
                return Err(bad("MATCH: empty column in ORDER BY"));
            }
            Ok(OrderByColumn {
                expr: expr.to_string(),
                ascending,
            })
        })
        .collect()
}
