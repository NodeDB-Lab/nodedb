// SPDX-License-Identifier: BUSL-1.1

//! `_ts_system` predicates of a timeseries scan, in stored ordinals.
//!
//! A timeseries row stores the system-time ordinal of its batch in
//! `_ts_system`, and the scan compares predicates against the stored cell.
//! A user writes and reads the column in milliseconds. So each comparison
//! with a constant millisecond becomes the equivalent ordinal bound:
//!
//! - `<= ms` and `> ms` compare with `ms_to_ordinal_upper(ms)`.
//! - `< ms` and `>= ms` compare with `ms_to_ordinal_upper(ms - 1)`, as
//!   `<=` and `>` of it.
//! - `= ms` is the range of `ms`, `!= ms` its complement.
//! - `IN` is a disjunction of ranges, `NOT IN` a conjunction of complements.
//!
//! A predicate the rewrite cannot express in ordinals is refused: the
//! rewrite compares an ordinal with a millisecond.

use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::Value;
use nodedb_types::columnar::schema::TS_SYSTEM;

/// Rewrite every `_ts_system` predicate of `filters` from milliseconds to
/// stored ordinals. Every other predicate passes through unchanged.
pub(crate) fn system_time_filters_to_ordinals(
    filters: Vec<ScanFilter>,
) -> crate::Result<Vec<ScanFilter>> {
    let mut out = Vec::with_capacity(filters.len());
    for filter in filters {
        out.extend(rewrite(filter)?);
    }
    Ok(out)
}

/// The AND-group that replaces `filter`.
fn rewrite(filter: ScanFilter) -> crate::Result<Vec<ScanFilter>> {
    if matches!(filter.op, FilterOp::Or | FilterOp::Not) {
        let op = filter.op;
        let clauses = filter
            .clauses
            .into_iter()
            .map(system_time_filters_to_ordinals)
            .collect::<crate::Result<Vec<_>>>()?;
        return Ok(vec![ScanFilter {
            field: String::new(),
            op,
            value: Value::Null,
            clauses,
            expr: None,
        }]);
    }
    if let Some(expr) = &filter.expr
        && expr_reads_system_time(expr)
    {
        return Err(refusal("An expression"));
    }
    if !names_system_time(&filter.field) && !column_operand_is_system_time(&filter) {
        return Ok(vec![filter]);
    }
    let field = filter.field.clone();
    match filter.op {
        FilterOp::Lte => Ok(vec![bound(
            &field,
            FilterOp::Lte,
            upper(ms(&filter.value)?),
        )]),
        FilterOp::Gt => Ok(vec![bound(&field, FilterOp::Gt, upper(ms(&filter.value)?))]),
        FilterOp::Lt => Ok(vec![bound(
            &field,
            FilterOp::Lte,
            below(ms(&filter.value)?),
        )]),
        FilterOp::Gte => Ok(vec![bound(&field, FilterOp::Gt, below(ms(&filter.value)?))]),
        FilterOp::Eq => Ok(within(&field, ms(&filter.value)?)),
        FilterOp::Ne => Ok(vec![outside(&field, ms(&filter.value)?)]),
        FilterOp::In => {
            let clauses = list(&filter.value)?
                .into_iter()
                .map(|m| within(&field, m))
                .collect();
            Ok(vec![or(clauses)])
        }
        FilterOp::NotIn => Ok(list(&filter.value)?
            .into_iter()
            .map(|m| outside(&field, m))
            .collect()),
        FilterOp::IsNull | FilterOp::IsNotNull | FilterOp::Exists | FilterOp::NotExists => {
            Ok(vec![filter])
        }
        FilterOp::MatchAll | FilterOp::Or | FilterOp::Not | FilterOp::Expr => Ok(vec![filter]),
        FilterOp::Contains
        | FilterOp::Like
        | FilterOp::NotLike
        | FilterOp::Ilike
        | FilterOp::NotIlike
        | FilterOp::ArrayContains
        | FilterOp::ArrayContainsAll
        | FilterOp::ArrayOverlap => Err(refusal("A text or array operator")),
        FilterOp::GtColumn
        | FilterOp::GteColumn
        | FilterOp::LtColumn
        | FilterOp::LteColumn
        | FilterOp::EqColumn
        | FilterOp::NeColumn => Err(refusal("A column comparison")),
    }
}

/// True when `field` names `_ts_system`, bare or qualified.
fn names_system_time(field: &str) -> bool {
    field == TS_SYSTEM
        || field
            .rsplit_once('.')
            .is_some_and(|(_, column)| column == TS_SYSTEM)
}

/// True for a column-vs-column filter whose other column is `_ts_system`.
fn column_operand_is_system_time(filter: &ScanFilter) -> bool {
    matches!(
        filter.op,
        FilterOp::GtColumn
            | FilterOp::GteColumn
            | FilterOp::LtColumn
            | FilterOp::LteColumn
            | FilterOp::EqColumn
            | FilterOp::NeColumn
    ) && matches!(&filter.value, Value::String(other) if names_system_time(other))
}

/// True when `expr` reads `_ts_system`.
fn expr_reads_system_time(expr: &nodedb_query::expr::SqlExpr) -> bool {
    let mut columns = Vec::new();
    crate::control::planner::redaction_refusal::collect_columns(expr, &mut columns);
    columns.into_iter().any(names_system_time)
}

/// The millisecond constant a `_ts_system` comparison carries.
fn ms(value: &Value) -> crate::Result<i64> {
    match value {
        Value::Integer(ms) => Ok(*ms),
        other => Err(crate::Error::PlanError {
            detail: format!(
                "a {TS_SYSTEM} predicate compares with an integer millisecond, got {other:?}"
            ),
        }),
    }
}

/// The milliseconds of an `IN` / `NOT IN` list.
fn list(value: &Value) -> crate::Result<Vec<i64>> {
    match value {
        Value::Array(items) => items.iter().map(ms).collect(),
        other => Err(crate::Error::PlanError {
            detail: format!("a {TS_SYSTEM} IN list holds integer milliseconds, got {other:?}"),
        }),
    }
}

/// The last ordinal of millisecond `ms`.
fn upper(ms: i64) -> i64 {
    nodedb_types::ms_to_ordinal_upper(ms)
}

/// The last ordinal before millisecond `ms`.
fn below(ms: i64) -> i64 {
    nodedb_types::ms_to_ordinal_upper(ms.saturating_sub(1))
}

/// The AND-group that admits exactly the ordinals of millisecond `ms`.
fn within(field: &str, ms: i64) -> Vec<ScanFilter> {
    vec![
        bound(field, FilterOp::Gt, below(ms)),
        bound(field, FilterOp::Lte, upper(ms)),
    ]
}

/// The filter that admits every ordinal outside millisecond `ms`.
fn outside(field: &str, ms: i64) -> ScanFilter {
    or(vec![
        vec![bound(field, FilterOp::Lte, below(ms))],
        vec![bound(field, FilterOp::Gt, upper(ms))],
    ])
}

fn bound(field: &str, op: FilterOp, ordinal: i64) -> ScanFilter {
    ScanFilter {
        field: field.to_string(),
        op,
        value: Value::Integer(ordinal),
        clauses: Vec::new(),
        expr: None,
    }
}

fn or(clauses: Vec<Vec<ScanFilter>>) -> ScanFilter {
    ScanFilter {
        field: String::new(),
        op: FilterOp::Or,
        value: Value::Null,
        clauses,
        expr: None,
    }
}

fn refusal(shape: &str) -> crate::Error {
    crate::Error::PlanError {
        detail: format!(
            "{TS_SYSTEM} on a timeseries collection takes comparisons with integer \
             milliseconds, IN lists, and NULL checks. {shape} over it is not supported"
        ),
    }
}

#[cfg(test)]
#[path = "system_time_tests.rs"]
mod tests;
