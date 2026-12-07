// SPDX-License-Identifier: BUSL-1.1

//! Row-level WHERE predicate evaluation for memtable scans.

use nodedb_crs::CrsContext;
use nodedb_query::EvalError;
use nodedb_query::scan_filter::{FilterOp, ScanFilter};

use crate::bridge::scan_filter::decode_scan_filters;

/// Check whether a memtable row satisfies all filter predicates.
///
/// Returns `Ok(true)` if every filter passes (AND semantics). Uses the full
/// `ScanFilter::matches_value` path which handles `FilterOp::Expr` predicates
/// (scalar functions, JSON operators, column arithmetic) in addition to simple
/// comparison operators.
///
/// Returns `Err(EvalError::DivisionByZero)` when a `FilterOp::Expr`
/// predicate divides or takes a modulus by zero — this is the columnar
/// engine's WHERE predicate, so the behavior-flip rule applies: the query
/// fails instead of the row being silently excluded.
pub(in crate::data::executor) fn row_matches_filters(
    row: &[nodedb_types::value::Value],
    schema: &nodedb_types::columnar::ColumnarSchema,
    filters: &[ScanFilter],
    crs: &CrsContext<'_>,
) -> Result<bool, EvalError> {
    // Build the row image through the ONE builder every user-facing columnar
    // path uses — the write gate and a `RETURNING` projection call it too. A
    // private copy here is how the same schema-ordered row came to mean two
    // different objects on the read and write sides.
    let doc =
        crate::data::executor::handlers::columnar_write::row_values_to_user_object(schema, row);
    value_matches_filters(&doc, filters, crs)
}

/// Check whether an already-assembled row object satisfies all predicates.
///
/// The single evaluator both the columnar WHERE path above and the write gate
/// share, so a row-level-security predicate can never mean one thing when it
/// decides which rows a query returns and another when it decides which rows a
/// statement may write.
pub(in crate::data::executor) fn value_matches_filters(
    doc: &nodedb_types::Value,
    filters: &[ScanFilter],
    crs: &CrsContext<'_>,
) -> Result<bool, EvalError> {
    for filter in filters {
        if filter.op == FilterOp::MatchAll {
            continue;
        }
        if !filter.matches_value(doc, crs)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Decode the planner's row-level-security slot into predicates.
///
/// Empty bytes mean no policy governs the caller on this collection and every
/// row is admitted. Bytes that do not decode as a MessagePack
/// `Vec<ScanFilter>` are an error that fails the scan: a policy the Data
/// Plane cannot read never admits the rows it governs.
pub(in crate::data::executor) fn decode_rls_filters(
    bytes: &[u8],
) -> crate::Result<Vec<ScanFilter>> {
    decode_scan_filters(bytes, "RLS filter")
}

/// Evaluate the caller's read policy fail-closed first, then `filters`.
///
/// If `rls_filters` rejects, evaluates to Unknown, or errors, returns `Ok(false)`
/// without touching `filters`. Expression errors in `filters` propagate only
/// on RLS-visible rows.
pub(in crate::data::executor) fn row_matches_filters_and_policy(
    row: &[nodedb_types::value::Value],
    schema: &nodedb_types::columnar::ColumnarSchema,
    filters: &[ScanFilter],
    rls_filters: &[ScanFilter],
    crs: &CrsContext<'_>,
) -> Result<bool, EvalError> {
    if filters.is_empty() && rls_filters.is_empty() {
        return Ok(true);
    }
    let doc =
        crate::data::executor::handlers::columnar_write::row_values_to_user_object(schema, row);
    ScanFilter::rls_then_where_value(rls_filters, filters, &doc, crs)
}
