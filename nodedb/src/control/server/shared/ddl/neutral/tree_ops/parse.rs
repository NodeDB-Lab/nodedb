// SPDX-License-Identifier: BUSL-1.1

//! Parsing helpers shared across the tree-ops DDL entry points.

use nodedb_sql::parser::preprocess::lex::find_ascii_case_insensitive;

use super::super::super::result::DdlError;
use super::support::ddl_err;

/// Largest accepted value for tree MAX_DEPTH. Prevents a single
/// statement from saturating `cross_core_bfs` with an unbounded
/// fan-out per hop.
pub(super) const TREE_MAX_DEPTH_CAP: usize = 1024;

/// Parse `(parent_col -> id_col)` from CREATE GRAPH INDEX DDL.
pub(super) fn parse_edge_columns(sql: &str) -> Result<(String, String), DdlError> {
    let paren_start = sql
        .find('(')
        .ok_or_else(|| ddl_err("42601", "missing (parent_col -> id_col)"))?;
    let paren_end = sql
        .rfind(')')
        .ok_or_else(|| ddl_err("42601", "missing closing ')'"))?;
    let inner = sql
        .get(paren_start + 1..paren_end)
        .ok_or_else(|| ddl_err("42601", "missing (parent_col -> id_col)"))?;

    // Split on -> or →
    let (parent, child) = if let Some(pos) = inner.find("->") {
        (&inner[..pos], &inner[pos + 2..])
    } else if let Some(pos) = inner.find('→') {
        (&inner[..pos], &inner[pos + '→'.len_utf8()..])
    } else {
        return Err(ddl_err(
            "42601",
            "edge definition requires '->' or '→' between columns",
        ));
    };

    let parent = crate::control::server::shared::ddl::sql_parse::resolve_name_token(parent.trim());
    let child = crate::control::server::shared::ddl::sql_parse::resolve_name_token(child.trim());

    if parent.is_empty() || child.is_empty() {
        return Err(ddl_err(
            "42601",
            "both parent and child columns required in (parent -> child)",
        ));
    }

    Ok((parent, child))
}

/// Extract function arguments from `FUNC_NAME(arg1, arg2, arg3)`.
pub(super) fn extract_function_args<'a>(
    _upper: &str,
    original: &'a str,
    func_name: &str,
) -> Result<Vec<&'a str>, DdlError> {
    let pos = find_ascii_case_insensitive(original, func_name)
        .ok_or_else(|| ddl_err("42601", format!("missing {func_name}")))?;
    let after = original
        .get(pos + func_name.len()..)
        .ok_or_else(|| ddl_err("42601", format!("{func_name} requires (...) arguments")))?;
    let paren_start = after
        .find('(')
        .ok_or_else(|| ddl_err("42601", format!("{func_name} requires (...) arguments")))?;
    let paren_end = after
        .find(')')
        .ok_or_else(|| ddl_err("42601", "missing closing ')'"))?;
    let inner = after
        .get(paren_start + 1..paren_end)
        .ok_or_else(|| ddl_err("42601", format!("{func_name} requires (...) arguments")))?;
    Ok(inner.split(',').collect())
}

/// Extract a number after a keyword and clamp to `TREE_MAX_DEPTH_CAP`.
///
/// Returns `Ok(None)` when the keyword is absent; the caller supplies
/// its own default. Rejects out-of-range values with SQLSTATE 22023
/// instead of forwarding them to the BFS loop.
pub(super) fn extract_number_after(upper: &str, keyword: &str) -> Result<Option<usize>, DdlError> {
    let Some(pos) = upper.find(keyword) else {
        return Ok(None);
    };
    let after = upper[pos + keyword.len()..].trim_start();
    let Some(tok) = after.split_whitespace().next() else {
        return Ok(None);
    };
    let v: usize = tok
        .parse()
        .map_err(|_| ddl_err("22023", format!("{keyword} must be a non-negative integer")))?;
    if v > TREE_MAX_DEPTH_CAP {
        return Err(ddl_err(
            "22023",
            format!("{keyword} {v} exceeds maximum allowed value {TREE_MAX_DEPTH_CAP}"),
        ));
    }
    Ok(Some(v))
}

/// Convert a typed cell to Decimal for summation. A Decimal reads exactly.
///
/// Non-numeric values (null, objects, arrays, unparseable strings, NaN, Infinity)
/// are treated as zero — TREE_SUM skips them silently.
pub(super) fn value_to_decimal(v: &nodedb_types::Value) -> rust_decimal::Decimal {
    match v {
        nodedb_types::Value::Decimal(d) => *d,
        nodedb_types::Value::Integer(i) => rust_decimal::Decimal::from(*i),
        nodedb_types::Value::Float(f) => {
            rust_decimal::Decimal::try_from(*f).unwrap_or(rust_decimal::Decimal::ZERO)
        }
        nodedb_types::Value::String(s) => s.parse().unwrap_or(rust_decimal::Decimal::ZERO),
        _ => rust_decimal::Decimal::ZERO,
    }
}
