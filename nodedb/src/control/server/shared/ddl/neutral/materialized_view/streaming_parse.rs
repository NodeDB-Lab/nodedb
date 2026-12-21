// SPDX-License-Identifier: BUSL-1.1

//! Parser for the streaming variant of `CREATE MATERIALIZED VIEW ... STREAMING`.

use crate::event::streaming_mv::types::{AggDef, AggFunction};
use nodedb_sql::{StreamingMvAggKind, parse_streaming_mv_query};

use super::super::super::result::DdlError;

/// Parsed pieces of a streaming materialized view definition.
pub struct ParsedStreamingMv {
    /// GROUP BY column names (normalized).
    pub group_by_columns: Vec<String>,
    /// Aggregate functions to compute, in SELECT-list order.
    pub aggregates: Vec<AggDef>,
    /// Optional WHERE filter expression.
    pub filter_expr: Option<String>,
    /// Columns referenced inside `filter_expr`.
    pub filter_columns: Vec<String>,
    /// Source change stream name, derived from the FROM clause.
    pub source_stream: String,
}

/// Parse the SELECT body of a streaming MV.
///
/// `query_sql` is the query text after ` AS ` (e.g.
/// `SELECT status, count(*) AS cnt FROM orders_stream GROUP BY status`).
pub fn parse_streaming_mv(
    query_sql: &str,
    tenant_id: crate::types::TenantId,
) -> Result<ParsedStreamingMv, DdlError> {
    let spec = parse_streaming_mv_query(query_sql)
        .map_err(|err| DdlError::from_sql_error(err, tenant_id))?;
    let aggregates = spec
        .aggregates
        .into_iter()
        .map(|agg| AggDef {
            output_name: agg.output_name,
            function: match agg.kind {
                StreamingMvAggKind::Count => AggFunction::Count,
                StreamingMvAggKind::Sum => AggFunction::Sum,
                StreamingMvAggKind::Min => AggFunction::Min,
                StreamingMvAggKind::Max => AggFunction::Max,
                StreamingMvAggKind::Avg => AggFunction::Avg,
            },
            input_expr: agg.input_expr,
        })
        .collect();

    Ok(ParsedStreamingMv {
        group_by_columns: spec.group_by_columns,
        aggregates,
        filter_expr: spec.filter_expr,
        filter_columns: spec.filter_columns,
        source_stream: spec.source_stream,
    })
}

#[cfg(test)]
#[path = "streaming_parse_tests.rs"]
mod tests;
