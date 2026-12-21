// SPDX-License-Identifier: BUSL-1.1

//! Project documents into a `RowsPayload`: read policy first, then the
//! `RETURNING` columns.

use crate::data::executor::handlers::rls_eval;
use crate::data::executor::response_codec::{IngestRejection, RejectingRowsPayload, RowsPayload};
use nodedb_physical::physical_plan::{ReturningColumns, ReturningSpec};
use nodedb_types::{NativeCell, Value};

/// [`build_rows_payload`] for a KV or vector-primary write, whose encode
/// errors name `RETURNING encode`.
pub(in crate::data::executor) fn encode_stored_rows_payload(
    spec: &ReturningSpec,
    rls_filters: &[u8],
    docs: &[Value],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<u8>> {
    build_rows_payload(spec, rls_filters, docs, crs).map_err(|e| crate::Error::Internal {
        detail: format!("RETURNING encode: {e}"),
    })
}

/// Project documents per `spec` (Star = field name order, Named = spec
/// order, missing → `Value::Null`) into a `RowsPayload` msgpack blob.
/// `rls_filters` (the compiled read policy) is applied BEFORE projection — a
/// predicate often references a column `RETURNING` omits, so a
/// post-projection check would leak the row. Only the visible row set
/// shrinks; the affected count already counted the write.
pub(in crate::data::executor::handlers) fn build_rows_payload(
    spec: &ReturningSpec,
    rls_filters: &[u8],
    docs: &[Value],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<u8>> {
    build_rejecting_rows_payload(spec, rls_filters, docs, None, crs)
}

/// [`build_rows_payload`] for an ingest that rejected rows: with a
/// `rejection`, the blob is a [`RejectingRowsPayload`] that reports them
/// beside the rows.
pub(in crate::data::executor::handlers) fn build_rejecting_rows_payload(
    spec: &ReturningSpec,
    rls_filters: &[u8],
    docs: &[Value],
    rejection: Option<IngestRejection>,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<u8>> {
    let RowsPayload { columns, rows } = rows_payload(spec, rls_filters, docs, crs)?;
    let encoded = match rejection {
        None => zerompk::to_msgpack_vec(&RowsPayload { columns, rows }),
        Some(rejected) => zerompk::to_msgpack_vec(&RejectingRowsPayload {
            columns,
            rows,
            rejected,
        }),
    };
    encoded.map_err(|e| crate::Error::Codec {
        detail: format!("RowsPayload encode: {e}"),
    })
}

/// The projected, policy-filtered rows of `docs`.
fn rows_payload(
    spec: &ReturningSpec,
    rls_filters: &[u8],
    docs: &[Value],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<RowsPayload> {
    use nodedb_physical::physical_plan::ReturningItem;
    let visible: Vec<&Value> = docs
        .iter()
        .filter(|doc| rls_eval::rls_check_value(rls_filters, doc, crs))
        .collect();
    let star_names: Vec<String> = visible
        .iter()
        .filter_map(|row| match row {
            Value::Object(fields) => Some(fields.keys()),
            _ => None,
        })
        .flatten()
        .cloned()
        .collect::<std::collections::BTreeSet<String>>()
        .into_iter()
        .collect();
    let items = match &spec.columns {
        ReturningColumns::Star => vec![ReturningItem::Star],
        ReturningColumns::Named(items) => items.clone(),
    };
    let mut columns = Vec::new();
    let mut expressions = Vec::with_capacity(items.len());
    for item in &items {
        match item {
            ReturningItem::Star => {
                columns.extend(star_names.iter().cloned());
                expressions.push(None);
            }
            ReturningItem::Column { .. } => {
                columns.push(item.output_name().to_owned());
                expressions.push(None);
            }
            ReturningItem::Computed { expression, name } => {
                columns.push(name.clone());
                let expr = zerompk::from_msgpack::<nodedb_query::expr::SqlExpr>(expression)
                    .map_err(|error| crate::Error::Codec {
                        detail: format!("decode RETURNING expression '{name}': {error}"),
                    })?;
                expressions.push(Some(expr));
            }
        }
    }
    let rows = visible
        .into_iter()
        .map(|doc| {
            let mut row = Vec::with_capacity(columns.len());
            for (item, expr) in items.iter().zip(&expressions) {
                match item {
                    ReturningItem::Star => row.extend(
                        star_names
                            .iter()
                            .map(|name| NativeCell(doc.get(name).cloned().unwrap_or(Value::Null))),
                    ),
                    ReturningItem::Column { name, .. } => {
                        row.push(NativeCell(doc.get(name).cloned().unwrap_or(Value::Null)))
                    }
                    ReturningItem::Computed { name, .. } => {
                        let expression = expr.as_ref().ok_or_else(|| crate::Error::Internal {
                            detail: format!("RETURNING expression '{name}' is not compiled"),
                        })?;
                        let value = expression.eval(doc, crs)?;
                        row.push(NativeCell(value));
                    }
                }
            }
            Ok(row)
        })
        .collect::<crate::Result<Vec<_>>>()?;
    Ok(RowsPayload { columns, rows })
}

#[cfg(test)]
#[path = "project_tests.rs"]
mod tests;
