// SPDX-License-Identifier: BUSL-1.1

//! Shared helpers for LATERAL join handlers.

use crate::bridge::envelope::{ErrorCode, PhysicalPlan, describe_row_context};
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::handlers::join::{binary_row_project, merge_join_docs_binary};
use crate::data::executor::response_codec::{RowContext, scan_rows_in_context};
use nodedb_physical::physical_plan::{DocumentOp, JoinProjection};
use nodedb_query::join_match::ProbeScratch;
use nodedb_types::object_msgpack::ObjectView;

use super::on_subquery::OnSubqueryTests;
use super::outer_filter::{column_comparison, inner_field};

pub(super) const MAX_RESULT_ROWS: usize = 100_000;

/// One outer row of a LATERAL join, split by the row shape its plan
/// produces.
pub(super) struct OuterRow {
    /// The user-visible fields as one flat body.
    pub body: Vec<u8>,
    /// The storage key of a scan envelope. `None` for a flat row.
    pub envelope_id: Option<String>,
}

/// The rows of the outer plan's `payload`, split under the row shape
/// `outer_plan` produces: a document scan answers `{id, data}` envelopes, and
/// a materialized `ProviderScan` answers flat rows. A flat row whose columns
/// are `id` and `data` stays whole.
pub(super) fn outer_rows(
    payload: &[u8],
    outer_plan: &PhysicalPlan,
) -> crate::Result<Vec<OuterRow>> {
    let context = describe_row_context(outer_plan);
    Ok(scan_rows_in_context(payload, context)?
        .into_iter()
        .map(|(id, body)| OuterRow {
            body,
            envelope_id: match context {
                RowContext::ScanEnvelope => Some(id),
                RowContext::Flat => None,
            },
        })
        .collect())
}

/// The bodies of the inner scan's `payload`, split under the row shape
/// `inner_plan` produces.
pub(super) fn inner_rows(payload: &[u8], inner_plan: &PhysicalPlan) -> crate::Result<Vec<Vec<u8>>> {
    Ok(
        scan_rows_in_context(payload, describe_row_context(inner_plan))?
            .into_iter()
            .map(|(_, body)| body)
            .collect(),
    )
}

/// Extract a field value from an outer row.
///
/// The field is read from the row's body. A scan envelope's storage key
/// answers `id` when the body has no `id` field, so a correlation on the
/// primary key (e.g. `WHERE e.user_id = u.id`) binds.
///
/// `Ok(None)` when the row has no such field. A field whose bytes do not
/// decode is an error, never a missing field: a missing correlation value
/// drops the predicate it binds.
pub(super) fn extract_outer_field(
    outer: &OuterRow,
    field: &str,
) -> crate::Result<Option<nodedb_types::Value>> {
    let view = ObjectView::new(&outer.body).map_err(|error| crate::Error::Codec {
        detail: format!("LATERAL outer object: {error}"),
    })?;
    let value = view.get(field).map_err(|error| crate::Error::Codec {
        detail: format!("LATERAL outer field '{field}': {error}"),
    })?;
    Ok(match (value, &outer.envelope_id) {
        (Some(value), _) => Some(value),
        (None, Some(id)) if field == "id" => Some(nodedb_types::Value::String(id.clone())),
        (None, _) => None,
    })
}

/// The outer-row field an outer column reference names. `None` for an inner
/// column.
///
/// The planner names each outer column `<mark>.<relation>.<column>`. A row
/// of the one relation `outer_alias` names keys its fields bare. A merged
/// outer row, which `outer_alias` leaves empty, keys them
/// `<relation>.<column>`.
pub(super) fn outer_field<'a>(column: &'a str, outer_alias: &str) -> Option<&'a str> {
    let qualified = nodedb_query::working_field::lateral_outer_column(column)?;
    if outer_alias.is_empty() {
        return Some(qualified);
    }
    Some(
        qualified
            .strip_prefix(outer_alias)
            .and_then(|rest| rest.strip_prefix('.'))
            .unwrap_or(qualified),
    )
}

/// The correlation value `outer_col` supplies for an equality with an inner
/// column. `Ok(None)` when the outer value is missing or NULL: `inner = NULL`
/// is never true, so no inner row matches.
pub(super) fn correlation_value(
    outer: &OuterRow,
    outer_col: &str,
) -> crate::Result<Option<nodedb_types::Value>> {
    Ok(extract_outer_field(outer, outer_col)?.filter(|v| !matches!(v, nodedb_types::Value::Null)))
}

/// Strip table-alias qualifiers from filter field names without binding
/// outer-row values. Used for base inner filters in LateralTopK where no
/// outer-correlated `*Column` ops are present but field names may still be
/// qualified (e.g. `"e.score"` → `"score"`). A column comparison names its
/// second column in `value`, which loses its qualifier too. An expression
/// filter names its columns bare already.
pub(super) fn strip_filter_qualifiers(filters: Vec<ScanFilter>) -> Vec<ScanFilter> {
    filters
        .into_iter()
        .map(|f| {
            let value = match f.value {
                nodedb_types::Value::String(column) if column_comparison(f.op).is_some() => {
                    nodedb_types::Value::String(inner_field(&column).to_string())
                }
                value => value,
            };
            ScanFilter {
                field: inner_field(&f.field).to_string(),
                value,
                clauses: f.clauses.into_iter().map(strip_filter_qualifiers).collect(),
                ..f
            }
        })
        .collect()
}

/// Build a `DocumentOp::Scan` physical plan for the inner collection, read
/// at `system_time`: the LATERAL join's inner scope. The scan runs under the
/// join's task, so a transaction snapshot merges the task's staged writes.
pub(super) fn build_scan_plan(
    database_id: nodedb_types::DatabaseId,
    collection: &str,
    filter_bytes: Vec<u8>,
    rls_filter_bytes: Vec<u8>,
    order_by: &[nodedb_physical::physical_plan::SortKeySpec],
    limit: usize,
    system_time: nodedb_types::SystemTimeScope,
) -> Result<PhysicalPlan, ErrorCode> {
    let collection =
        nodedb_types::QualifiedCollection::from_stored(database_id, collection.to_string())
            .map_err(|e| ErrorCode::from(crate::Error::from(e)))?;
    Ok(PhysicalPlan::Document(DocumentOp::Scan {
        collection,
        // One row past the result cap, so an inner result the cap cuts
        // overflows it and errors instead of being cut silently.
        limit: limit.min(MAX_RESULT_ROWS + 1),
        offset: 0,
        sort_keys: order_by.to_vec(),
        filters: filter_bytes,
        rls_filters: rls_filter_bytes,
        distinct: false,
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        system_time,
        valid_at_ms: None,
        prefilter: None,
    }))
}

/// The merged row of `outer` and `inner`, projected, when it passes the ON
/// predicate `on`: its filters, then its subqueries. `None` when the ON
/// predicate rejects it.
pub(super) fn build_matching_row(
    outer: &[u8],
    inner: &[u8],
    aliases: (&str, &str),
    projection: &[JoinProjection],
    on: (&[ScanFilter], &OnSubqueryTests<'_>),
    crs: &nodedb_crs::CrsContext<'_>,
    scratch: &mut ProbeScratch,
) -> crate::Result<Option<Vec<u8>>> {
    let (outer_alias, lateral_alias) = aliases;
    let (join_filters, on_subqueries) = on;
    let merged = merge_join_docs_binary(outer, Some(inner), outer_alias, lateral_alias)?;
    if !join_filters.is_empty() && !ScanFilter::all_match_binary(join_filters, &merged, crs)? {
        return Ok(None);
    }
    if !on_subqueries.pass(&merged, crs, scratch)? {
        return Ok(None);
    }
    if projection.is_empty() {
        Ok(Some(merged))
    } else {
        Ok(Some(binary_row_project(&merged, projection)?))
    }
}

/// Build and optionally project a merged row.
pub(super) fn build_row(
    outer: &[u8],
    inner: Option<&[u8]>,
    outer_alias: &str,
    lateral_alias: &str,
    projection: &[JoinProjection],
) -> crate::Result<Vec<u8>> {
    let merged = merge_join_docs_binary(outer, inner, outer_alias, lateral_alias)?;
    if projection.is_empty() {
        Ok(merged)
    } else {
        Ok(binary_row_project(&merged, projection)?)
    }
}

#[cfg(test)]
#[path = "shared_tests.rs"]
mod native_tests;
