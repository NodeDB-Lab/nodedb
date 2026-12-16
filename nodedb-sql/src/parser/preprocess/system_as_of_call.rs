// SPDX-License-Identifier: Apache-2.0

//! The `__system_as_of__(<ms>)` function form of a system-time scope.

use super::lex::keyword_positions_outside_literals;
use super::temporal::{TemporalParseError, replace_span};

/// Match `__system_as_of__(<int>)` outside literals and comments and strip the
/// call by replacing it with the literal `TRUE` so the surrounding
/// expression still parses (e.g. `SELECT __system_as_of__(100), x` →
/// `SELECT TRUE, x`). Returning `TRUE` keeps the projection column count
/// stable; the planner ignores the synthetic column because the temporal
/// scope is carried out-of-band.
pub(super) fn strip_system_as_of_function(
    sql: &str,
) -> Result<Option<(String, i64)>, TemporalParseError> {
    const NAME: &str = "__SYSTEM_AS_OF__";
    let Some(start) = keyword_positions_outside_literals(sql, NAME)
        .into_iter()
        .find(|position| {
            sql.get(position + NAME.len()..)
                .is_some_and(|rest| rest.starts_with('('))
        })
    else {
        return Ok(None);
    };
    let name_end = start + NAME.len();
    let after_open = name_end + 1;
    let Some(close_rel) = sql.get(after_open..).and_then(|s| s.find(')')) else {
        return Err(TemporalParseError(
            "__system_as_of__(...) missing closing paren".into(),
        ));
    };
    let close_abs = after_open + close_rel;
    let arg = sql
        .get(after_open..close_abs)
        .map(str::trim)
        .unwrap_or_default();
    let ms: i64 = arg
        .parse()
        .map_err(|_| TemporalParseError(format!("__system_as_of__ arg not i64: {arg}")))?;
    Ok(Some((
        replace_span(sql, start, close_abs + 1, "TRUE", false),
        ms,
    )))
}
