// SPDX-License-Identifier: BUSL-1.1

//! Evaluate and freeze one write response before the source commits.

use std::collections::HashSet;

use nodedb_query::expr::SqlExpr;
use nodedb_types::{NativeCell, Value};

use crate::control::server::response_shape::project::cell_keys;
use crate::control::server::response_shape::returning::retype_cell;
use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::response_shape::stamp::substitute::resolve_accessors;
use crate::control::server::response_shape::types::{ShapedRow, ShapedRows};
use crate::control::server::shared::returning::{ReturningColumns, ReturningItem, ReturningSpec};
use crate::data::executor::response_codec::RowsPayload;

use super::columns::{compile_items, source_columns};
use super::limits::{encode_rows, limit};
use super::types::{FrozenReturningReply, PrecommitReturning, PreparedReturningRow};
use crate::control::server::shared::returning::transcript::{
    AccessorTranscript, EvaluationBinding,
};

/// Evaluate read-visible actual rows in mutation order.
/// The caller closes the source writer before invoking this function.
/// Retain the transcript even when evaluation or encoding returns an error.
pub(crate) fn finalize_returning(
    request: &PrecommitReturning<'_>,
    rows: Vec<PreparedReturningRow>,
    transcript: &AccessorTranscript,
) -> crate::Result<FrozenReturningReply> {
    limit("rows", rows.len(), request.limits.rows)?;
    let mut identities = HashSet::with_capacity(rows.len());
    for row in &rows {
        if row.identity.collection != request.redaction.collection()
            || row.identity.stable_row_key.is_empty()
            || !identities.insert(&row.identity)
        {
            return Err(crate::Error::PlanError {
                detail:
                    "RETURNING requires unique prepared identities in the authenticated collection"
                        .into(),
            });
        }
    }
    let mut masked_rows: Vec<ShapedRow> = rows.iter().map(|row| row.fields.clone()).collect();
    for row in &mut masked_rows {
        request.redaction.apply(row);
    }
    let source_columns = source_columns(request.source_columns, &masked_rows);
    let announced = request
        .projection
        .filter(|schema| !schema.is_star && !schema.columns.is_empty());
    let items = match announced {
        Some(schema) => match compile_announced_star_items(request.spec, schema)? {
            Some(items) => items,
            None => compile_items(request.spec, &source_columns)?,
        },
        None => compile_items(request.spec, &source_columns)?,
    };
    limit("columns", items.len(), request.limits.columns)?;
    let cells = rows.len().checked_mul(items.len()).ok_or_else(|| {
        crate::Error::ExecutionLimitExceeded {
            detail: "RETURNING cell count overflow".into(),
        }
    })?;
    limit("cells", cells, request.limits.cells)?;
    // The announced columns, one per item in item order, name and type each
    // cell: the client read them before any row existed.
    let (columns, types): (Vec<String>, Vec<_>) = match announced {
        Some(schema) => {
            if schema.columns.len() != items.len() {
                return Err(crate::Error::PlanError {
                    detail: format!(
                        "RETURNING lists {} items and the response announced {} columns",
                        items.len(),
                        schema.columns.len()
                    ),
                });
            }
            schema
                .columns
                .iter()
                .map(|column| (column.display_name.clone(), column.ty))
                .unzip()
        }
        None => (
            items.iter().map(|(name, _)| name.clone()).collect(),
            ShapedRows::text_types(items.len()),
        ),
    };
    let keys = cell_keys(&columns);
    transcript.bind(EvaluationBinding {
        rows,
        expressions: items.clone(),
        masked_rows: masked_rows.clone(),
        policy_version: request.redaction.version(),
        tenant_id: request.redaction.tenant_id(),
        collection: request.redaction.collection().to_owned(),
        roles: request.redaction.roles().to_vec(),
    })?;
    let access = transcript.begin(request.sequences);
    let crs = nodedb_crs::CrsContext::new(request.crs_set);
    let mut encoded_rows = Vec::with_capacity(masked_rows.len());
    let mut output_rows = Vec::with_capacity(masked_rows.len());
    for (row_index, row) in masked_rows.iter().enumerate() {
        let document = Value::Object(
            row.iter()
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect(),
        );
        let mut cells = Vec::with_capacity(items.len());
        let mut output = ShapedRow::new();
        for (index, (_, expression)) in items.iter().enumerate() {
            access.set_occurrence(row_index, index);
            let resolved = resolve_accessors(expression, &document, &access, &crs)?;
            let mut value = resolved.eval(&document, &crs)?;
            retype_cell(types[index], &mut value);
            output.insert(keys[index].clone(), value.clone());
            cells.push(NativeCell(value));
        }
        output_rows.push(output);
        encoded_rows.push(cells);
    }
    access.finish()?;
    let payload = encode_rows(
        &RowsPayload {
            columns: columns.clone(),
            rows: encoded_rows,
        },
        request.limits.payload_bytes,
    )?;
    Ok(FrozenReturningReply {
        payload,
        shaped: ShapedRows::from_rows(columns, types, output_rows),
        sequence_effects: transcript.sequence_effects(),
    })
}

/// Compile `spec` against the concrete `schema` already announced via Describe
/// whenever `spec` contains `*` (schemaless / open-schema `RETURNING *` on
/// zero, sparse, or variably-ordered rows). Returns `Ok(None)` when `spec`
/// has no `*`, keeping strict item-count validation.
fn compile_announced_star_items(
    spec: &ReturningSpec,
    schema: &OutputSchema,
) -> crate::Result<Option<Vec<(String, SqlExpr)>>> {
    match &spec.columns {
        ReturningColumns::Star => Ok(Some(
            schema
                .columns
                .iter()
                .map(|column| {
                    (
                        column.display_name.clone(),
                        SqlExpr::Column(column.display_name.clone()),
                    )
                })
                .collect(),
        )),
        ReturningColumns::Named(items) => {
            let star_count = items
                .iter()
                .filter(|item| matches!(item, ReturningItem::Star))
                .count();
            if star_count == 0 {
                return Ok(None);
            }
            let explicit_count = items.len() - star_count;
            let Some(star_total) = schema.columns.len().checked_sub(explicit_count) else {
                return Ok(None);
            };
            if !star_total.is_multiple_of(star_count) {
                return Ok(None);
            }
            let star_width = star_total / star_count;
            let mut compiled = Vec::with_capacity(schema.columns.len());
            let mut col_idx = 0usize;
            for item in items {
                match item {
                    ReturningItem::Star => {
                        let Some(slice) = schema.columns.get(col_idx..col_idx + star_width) else {
                            return Ok(None);
                        };
                        for column in slice {
                            compiled.push((
                                column.display_name.clone(),
                                SqlExpr::Column(column.display_name.clone()),
                            ));
                        }
                        col_idx += star_width;
                    }
                    ReturningItem::Column { name, alias } => {
                        compiled.push((
                            alias.as_ref().unwrap_or(name).clone(),
                            SqlExpr::Column(name.clone()),
                        ));
                        col_idx += 1;
                    }
                    ReturningItem::Computed { expression, name } => {
                        let expression =
                            zerompk::from_msgpack::<SqlExpr>(expression).map_err(|error| {
                                crate::Error::Codec {
                                    detail: format!(
                                        "RETURNING expression {name:?} decode: {error}"
                                    ),
                                }
                            })?;
                        compiled.push((name.clone(), expression));
                        col_idx += 1;
                    }
                }
            }
            Ok(Some(compiled))
        }
    }
}

#[cfg(test)]
#[path = "finalize_tests.rs"]
mod tests;
