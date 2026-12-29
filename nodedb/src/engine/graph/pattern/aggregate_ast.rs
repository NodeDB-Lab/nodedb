// SPDX-License-Identifier: BUSL-1.1

//! Parsing and validation of aggregate calls in MATCH `RETURN` and `ORDER BY`.
//!
//! Supported aggregate functions: `count(*)`, `count([DISTINCT] expr)`,
//! `sum([DISTINCT] expr)`, `min([DISTINCT] expr)`, `max([DISTINCT] expr)`,
//! and `avg([DISTINCT] expr)`. Any other function call besides `id(<var>)`
//! is refused with `FeatureNotSupported` (`0A000`) at parse time.

use super::ast::{MatchQuery, parse_id_call};

/// Supported MATCH `RETURN` aggregate functions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateFunc {
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

impl AggregateFunc {
    /// Canonical lowercase name of this aggregate function.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::Sum => "sum",
            Self::Min => "min",
            Self::Max => "max",
            Self::Avg => "avg",
        }
    }
}

/// Argument of an aggregate call in `RETURN` or `ORDER BY`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateArg<'a> {
    /// `*` (valid only for `count(*)` without `DISTINCT`).
    Star,
    /// A non-aggregate MATCH expression (`<var>`, `<var>.<field>`, or `id(<var>)`).
    Expr(&'a str),
}

/// Parsed aggregate invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AggregateCall<'a> {
    pub func: AggregateFunc,
    pub arg: AggregateArg<'a>,
    pub distinct: bool,
}

/// Parsed form of one `RETURN` or `ORDER BY` expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReturnExpr<'a> {
    Plain(&'a str),
    Aggregate(AggregateCall<'a>),
}

/// Parse one `RETURN` or `ORDER BY` expression into a plain expression or an
/// aggregate call. Refuses unknown functions with `FeatureNotSupported`
/// (`0A000`) and malformed calls with `BadRequest` (`42601`).
pub fn parse_return_expr(expr: &str) -> crate::Result<ReturnExpr<'_>> {
    let trimmed = expr.trim();
    let Some(open) = trimmed.find('(') else {
        return Ok(ReturnExpr::Plain(trimmed));
    };
    let Some(inner) = trimmed[open..]
        .strip_prefix('(')
        .and_then(|s| s.strip_suffix(')'))
    else {
        return Err(crate::Error::BadRequest {
            detail: format!("MATCH: malformed call expression '{trimmed}'"),
        });
    };
    if !parens_balanced_outer(inner) {
        return Err(crate::Error::BadRequest {
            detail: format!("MATCH: malformed call expression '{trimmed}'"),
        });
    }
    let fn_name = trimmed[..open].trim();
    if !is_identifier(fn_name) {
        return Err(crate::Error::BadRequest {
            detail: format!("MATCH: invalid function name in '{trimmed}'"),
        });
    }
    if fn_name.eq_ignore_ascii_case("id") {
        if parse_id_call(trimmed).is_some() {
            return Ok(ReturnExpr::Plain(trimmed));
        }
        return Err(crate::Error::BadRequest {
            detail: format!("MATCH: id() requires one variable name, found '{trimmed}'"),
        });
    }
    let func = match fn_name.to_ascii_lowercase().as_str() {
        "count" => AggregateFunc::Count,
        "sum" => AggregateFunc::Sum,
        "min" => AggregateFunc::Min,
        "max" => AggregateFunc::Max,
        "avg" => AggregateFunc::Avg,
        _ => {
            return Err(crate::Error::FeatureNotSupported {
                detail: format!("MATCH: function '{fn_name}' in RETURN is not supported"),
            });
        }
    };
    let arg_raw = inner.trim();
    if arg_raw.is_empty() {
        return Err(crate::Error::BadRequest {
            detail: format!("MATCH: {}() requires an argument", func.name()),
        });
    }
    if has_top_level_comma(arg_raw) {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "MATCH: {}() takes one argument, found '{trimmed}'",
                func.name()
            ),
        });
    }
    let (distinct, arg_text) = strip_distinct_prefix(arg_raw);
    if arg_text.is_empty() {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "MATCH: {}() requires an expression after DISTINCT",
                func.name()
            ),
        });
    }
    if arg_text == "*" {
        if func != AggregateFunc::Count || distinct {
            return Err(crate::Error::BadRequest {
                detail: format!("MATCH: '*' is only valid in count(*), found '{trimmed}'"),
            });
        }
        return Ok(ReturnExpr::Aggregate(AggregateCall {
            func,
            arg: AggregateArg::Star,
            distinct: false,
        }));
    }
    if arg_text.contains('(') {
        match parse_return_expr(arg_text)? {
            ReturnExpr::Plain(_) => {}
            ReturnExpr::Aggregate(_) => {
                return Err(crate::Error::BadRequest {
                    detail: format!("MATCH: nested aggregate calls are not supported: '{trimmed}'"),
                });
            }
        }
    } else if arg_text.contains(')') || arg_text.contains(char::is_whitespace) {
        return Err(crate::Error::BadRequest {
            detail: format!("MATCH: invalid aggregate argument '{arg_text}' in '{trimmed}'"),
        });
    }
    Ok(ReturnExpr::Aggregate(AggregateCall {
        func,
        arg: AggregateArg::Expr(arg_text),
        distinct,
    }))
}

/// Unwrap an aggregate expression to its inner expression, returning `None` for
/// `count(*)`. Plain expressions return themselves.
pub(super) fn unwrap_aggregate_expr(expr: &str) -> Option<&str> {
    match parse_return_expr(expr) {
        Ok(ReturnExpr::Aggregate(AggregateCall {
            arg: AggregateArg::Expr(inner),
            ..
        })) => Some(inner),
        Ok(ReturnExpr::Aggregate(AggregateCall {
            arg: AggregateArg::Star,
            ..
        })) => None,
        Ok(ReturnExpr::Plain(plain)) => Some(plain),
        Err(_) => Some(expr),
    }
}

/// Extract `(binding, field)` from a plain or aggregate-wrapped expression.
pub(super) fn expr_property_access(expr: &str) -> Option<(&str, &str)> {
    unwrap_aggregate_expr(expr)?.split_once('.')
}

/// Extract `<var>` from a plain or aggregate-wrapped `id(<var>)` call.
pub(super) fn expr_id_call(expr: &str) -> Option<&str> {
    parse_id_call(unwrap_aggregate_expr(expr)?)
}

/// Validate all function calls in `RETURN` and `ORDER BY` at parse time.
pub fn validate_return_and_order(query: &MatchQuery) -> crate::Result<()> {
    let mut has_agg = false;
    for col in &query.return_columns {
        if matches!(parse_return_expr(&col.expr)?, ReturnExpr::Aggregate(_)) {
            has_agg = true;
        }
    }
    for col in &query.order_by {
        if matches!(parse_return_expr(&col.expr)?, ReturnExpr::Aggregate(_)) && !has_agg {
            return Err(crate::Error::BadRequest {
                detail: format!(
                    "MATCH: aggregate '{}' in ORDER BY requires an aggregate in RETURN",
                    col.expr
                ),
            });
        }
    }
    Ok(())
}

/// Strip an optional leading `DISTINCT` keyword followed by whitespace.
fn strip_distinct_prefix(text: &str) -> (bool, &str) {
    let bytes = text.as_bytes();
    if bytes.len() >= 8
        && bytes[..8].eq_ignore_ascii_case(b"DISTINCT")
        && (bytes.len() == 8 || bytes[8].is_ascii_whitespace())
    {
        return (true, text[8..].trim());
    }
    (false, text)
}

fn is_identifier(name: &str) -> bool {
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// True when `inner` (between outer `(` and `)`) has balanced parentheses and
/// never closes the outer call early (e.g., rejects `count(a) + count(b)`).
fn parens_balanced_outer(inner: &str) -> bool {
    let mut depth = 0i32;
    for ch in inner.chars() {
        match ch {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth < 0 {
                    return false;
                }
            }
            _ => {}
        }
    }
    depth == 0
}

fn has_top_level_comma(text: &str) -> bool {
    let mut depth = 0usize;
    for ch in text.chars() {
        match ch {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => return true,
            _ => {}
        }
    }
    false
}
