// SPDX-License-Identifier: BUSL-1.1

//! Plan classification and response formatting.

use std::sync::Arc;

use futures::stream;
use pgwire::api::results::{DataRowEncoder, QueryResponse, Response};
use pgwire::error::PgWireResult;
use sonic_rs;

use crate::data::executor::response_codec::{RowContext, decode_row_payload_to_json};

use super::super::types::{error_to_pg_in_context, text_field};

pub(super) use crate::control::server::response_shape::types::{PlanKind, describe_plan};

/// Render a payload as rows of one `result` text column. `context` is the
/// row shape of the payload's producer. A row that fails to encode fails the
/// statement with the encoder's own error.
pub(super) fn multirow_payload_to_response(
    payload: &[u8],
    context: RowContext,
) -> PgWireResult<Response> {
    let schema = Arc::new(vec![text_field("result")]);
    if payload.is_empty() {
        return Ok(Response::Query(QueryResponse::new(schema, stream::empty())));
    }
    let text = decode_row_payload_to_json(payload, context)
        .map_err(|e| error_to_pg_in_context("failed to decode result rows", &e))?;

    // For multi-row results, parse the JSON array and stream each
    // element as a separate pgwire row. This avoids materializing
    // a single giant row for large result sets.
    if let Ok(serde_json::Value::Array(items)) = sonic_rs::from_str::<serde_json::Value>(&text) {
        let mut rows = Vec::with_capacity(items.len());
        for item in &items {
            let mut encoder = DataRowEncoder::new(schema.clone());
            encoder.encode_field(&item.to_string())?;
            rows.push(Ok(encoder.take_row()));
        }
        return Ok(Response::Query(QueryResponse::new(
            schema,
            stream::iter(rows),
        )));
    }

    // Single document or non-array: send as one row.
    let mut encoder = DataRowEncoder::new(schema.clone());
    encoder.encode_field(&text)?;
    let row = encoder.take_row();
    Ok(Response::Query(QueryResponse::new(
        schema,
        stream::iter(vec![Ok(row)]),
    )))
}

#[cfg(test)]
#[path = "plan_tests.rs"]
mod tests;
