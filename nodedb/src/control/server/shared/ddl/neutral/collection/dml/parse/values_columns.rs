// SPDX-License-Identifier: BUSL-1.1

//! Column-list extraction and pre-`VALUES` structural validation for DDL
//! `INSERT` / `UPSERT` statements.

use nodedb_sql::parser::preprocess::lex::{SqlSegment, segments};

use crate::control::server::shared::ddl::result::DdlError;
use crate::control::server::shared::ddl::sql_parse::split_values;

use super::types::ddl_err;

fn seg_offset(haystack: &str, seg: &SqlSegment<'_>) -> usize {
    let slice = match seg {
        SqlSegment::Text(s)
        | SqlSegment::SingleQuotedString(s)
        | SqlSegment::QuotedIdent(s)
        | SqlSegment::LineComment(s)
        | SqlSegment::BlockComment(s) => s,
    };
    slice.as_ptr() as usize - haystack.as_ptr() as usize
}

/// Produce a `42601` detail message when `VALUES` is absent after the collection token.
pub(super) fn missing_values_detail(body: &str, keyword: &str) -> String {
    let starts_with_cols = segments(body)
        .into_iter()
        .find_map(|seg| match seg {
            SqlSegment::LineComment(_) | SqlSegment::BlockComment(_) => None,
            SqlSegment::Text(t) => t.chars().find(|c| !c.is_whitespace()).map(|c| c == '('),
            SqlSegment::SingleQuotedString(_) | SqlSegment::QuotedIdent(_) => Some(false),
        })
        .unwrap_or(false);
    if starts_with_cols {
        "missing VALUES clause".to_string()
    } else {
        format!("missing column list in {}", keyword.trim())
    }
}

/// Extract the `(col1, col2, ...)` column list from the slice before `VALUES`.
///
/// Missing, unclosed, empty, or malformed column lists return SQLSTATE `42601`
/// instead of slicing unchecked bounds.
pub(super) fn extract_column_list<'a>(
    before_values: &'a str,
    keyword: &str,
) -> Result<Vec<&'a str>, DdlError> {
    let verb = keyword.trim();
    let mut open_abs: Option<usize> = None;
    let mut close_abs: Option<usize> = None;
    let mut depth: usize = 0;

    for seg in segments(before_values) {
        let base = seg_offset(before_values, &seg);
        match seg {
            SqlSegment::LineComment(_) | SqlSegment::BlockComment(_) => {}
            SqlSegment::SingleQuotedString(_) | SqlSegment::QuotedIdent(_) => {
                if close_abs.is_some() {
                    return Err(ddl_err(
                        "42601",
                        format!("unexpected token before VALUES in {verb}"),
                    ));
                }
                if open_abs.is_none() {
                    return Err(ddl_err("42601", format!("missing column list in {verb}")));
                }
            }
            SqlSegment::Text(text) => {
                for (rel, ch) in text.char_indices() {
                    if close_abs.is_some() {
                        if !ch.is_whitespace() {
                            return Err(ddl_err(
                                "42601",
                                format!("unexpected token before VALUES in {verb}"),
                            ));
                        }
                        continue;
                    }
                    if open_abs.is_none() {
                        if ch == '(' {
                            open_abs = Some(base + rel);
                            depth = 1;
                        } else if !ch.is_whitespace() {
                            return Err(ddl_err("42601", format!("missing column list in {verb}")));
                        }
                    } else {
                        match ch {
                            '(' => depth += 1,
                            ')' => {
                                depth -= 1;
                                if depth == 0 {
                                    close_abs = Some(base + rel);
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
    }

    let Some(open) = open_abs else {
        return Err(ddl_err("42601", format!("missing column list in {verb}")));
    };
    if depth != 0 {
        return Err(ddl_err("42601", "missing closing ) for column list"));
    }
    let Some(close) = close_abs else {
        return Err(ddl_err("42601", "missing closing ) for column list"));
    };
    let cols_str = before_values
        .get(open + 1..close)
        .ok_or_else(|| ddl_err("42601", "invalid column list bounds"))?;
    if cols_str.trim().is_empty() {
        return Err(ddl_err("42601", format!("empty column list in {verb}")));
    }
    if cols_str.trim_end().ends_with(',') {
        return Err(ddl_err(
            "42601",
            format!("trailing comma in column list of {verb}"),
        ));
    }
    let columns = split_values(cols_str).map_err(|detail| ddl_err("42601", detail))?;
    if columns.is_empty() || columns.iter().any(|c| c.trim().is_empty()) {
        return Err(ddl_err(
            "42601",
            format!("empty column name in column list of {verb}"),
        ));
    }
    Ok(columns)
}
