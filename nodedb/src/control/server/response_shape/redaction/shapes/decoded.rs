// SPDX-License-Identifier: BUSL-1.1

//! Redaction of decoded result values: scan envelopes, flat rows and
//! positional `RETURNING` payloads.

use crate::control::security::redaction::RedactionStore;
use crate::control::server::response_shape::project::is_scan_wrapper_json;
use crate::data::executor::response_codec::RowContext;

use super::super::query::QueryRedaction;

/// Redact one raw scan-envelope row in place, leaving its wire shape intact.
///
/// The document scan's `{id, data}` wrapper is unwrapped first so the rules,
/// which name stored fields, match the fields the row actually carries. This
/// is the shared hook for every client-facing path whose rows never reach the
/// named-projection shaping core — the pgwire single-column streamed-text
/// shape and the WS-RPC orchestrated `InsertSelect`/`Merge`/`UpdateFromJoin`
/// RETURNING results both ship whatever the payload decodes to, envelope
/// wrapper included, so redaction has to be applied at this level instead of
/// inside `shape_decoded_rows`. The Redis-wire field-get and scan-entry
/// payloads are flat field-keyed maps, which take the non-wrapper branch.
///
/// `context` is the row shape of the payload's producer. Only a
/// [`RowContext::ScanEnvelope`] row is unwrapped: a flat row whose columns
/// are `id` and `data` is redacted as the user row it is.
pub fn redact_envelope_row(
    redaction: Option<&QueryRedaction>,
    store: &RedactionStore,
    context: RowContext,
    item: &mut serde_json::Value,
) {
    let Some(resolved) = redaction else {
        return;
    };
    let ctx = resolved.ctx(store);
    let Some(map) = item.as_object_mut() else {
        return;
    };
    let target = if context == RowContext::ScanEnvelope && is_scan_wrapper_json(map) {
        map.get_mut("data")
            .and_then(serde_json::Value::as_object_mut)
    } else {
        Some(map)
    };
    if let Some(fields) = target {
        ctx.store
            .apply_flat_row(ctx.tenant_id, ctx.roles, ctx.collections, fields);
    }
}

/// Redact a decoded result value in place, whichever of the shapes it decoded
/// into.
///
/// WS-RPC's orchestrated `InsertSelect`/`Merge`/`UpdateFromJoin` statements,
/// its generic dispatch path, and `COPY ... TO`'s export scan all turn
/// `decode_payload_to_json` output straight into a `serde_json::Value` and
/// hand it to the client, never routing through the named-projection shaping
/// core — see [`redact_envelope_row`]'s doc comment for why that hook exists
/// at this level instead. Three shapes reach here:
///
/// - A JSON array of rows (a plain multi-row SELECT/scan result, whose
///   elements are `{id, data}` document envelopes or flat column maps) — each
///   element is redacted via [`redact_envelope_row`].
/// - A `RowsPayload` DML-`RETURNING` object (`{"columns": [...], "rows":
///   [[cell, ...], ...]}`) — cells are positional, keyed by the sibling
///   `columns` list rather than carried inline per row, so
///   `redact_envelope_row`'s field-keyed matching cannot reach them; these go
///   through [`redact_rows_payload`] instead.
/// - Anything else (a scalar count object like `{"inserted": N}`, or a single
///   scan-envelope row) — redacted via [`redact_envelope_row`], a no-op when
///   there is nothing shaped like a stored field to match.
pub fn redact_decoded_value(
    redaction: Option<&QueryRedaction>,
    store: &RedactionStore,
    context: RowContext,
    value: &mut serde_json::Value,
) {
    if redaction.is_none() {
        return;
    }
    if let serde_json::Value::Array(items) = value {
        for item in items {
            redact_envelope_row(redaction, store, context, item);
        }
        return;
    }
    if is_rows_payload_shape(value) {
        redact_rows_payload(redaction, store, value);
        return;
    }
    redact_envelope_row(redaction, store, context, value);
}

/// True when `value` has the `RowsPayload` DML-`RETURNING` shape: a
/// `"columns"` array of strings alongside a `"rows"` array of arrays.
///
/// This is a structural check, not a plan-driven one — the WS-RPC sites that
/// call [`redact_decoded_value`] cover every `DocumentOp` variant that can
/// carry a `ReturningSpec` (point/bulk update, point/bulk delete, the join
/// orchestrators), so matching on the decoded shape instead of enumerating
/// those variants keeps this one check correct as new `RETURNING`-capable ops
/// are added.
fn is_rows_payload_shape(value: &serde_json::Value) -> bool {
    let Some(obj) = value.as_object() else {
        return false;
    };
    let Some(columns) = obj.get("columns").and_then(serde_json::Value::as_array) else {
        return false;
    };
    if columns.is_empty() || !columns.iter().all(serde_json::Value::is_string) {
        return false;
    }
    let Some(rows) = obj.get("rows").and_then(serde_json::Value::as_array) else {
        return false;
    };
    rows.iter().all(serde_json::Value::is_array)
}

/// Redact one decoded `RowsPayload` RETURNING response in place.
///
/// Each row is positional (`rows[i][j]` is the value of `columns[j]`), so it
/// is round-tripped through [`RedactionStore::apply_flat_row`]'s name-keyed
/// matching by zipping it into a scratch map keyed by `columns`, then the
/// (possibly rewritten) cells are written back at their original positions —
/// the `{"columns": ..., "rows": ...}` wire shape itself never changes.
pub fn redact_rows_payload(
    redaction: Option<&QueryRedaction>,
    store: &RedactionStore,
    item: &mut serde_json::Value,
) {
    let Some(resolved) = redaction else {
        return;
    };
    let ctx = resolved.ctx(store);
    let Some(obj) = item.as_object_mut() else {
        return;
    };
    let columns: Vec<String> = match obj.get("columns").and_then(serde_json::Value::as_array) {
        Some(cols) => cols
            .iter()
            .filter_map(|c| c.as_str().map(str::to_string))
            .collect(),
        None => return,
    };
    if columns.is_empty() {
        return;
    }
    let Some(rows) = obj
        .get_mut("rows")
        .and_then(serde_json::Value::as_array_mut)
    else {
        return;
    };
    // One scratch map for the whole payload, cleared per row: `apply_flat_row`
    // is name-keyed while the wire rows are positional, so each row has to be
    // zipped into a map and written back. Allocating that map per row would put
    // an allocation on every RETURNING row of every request.
    let mut scratch: serde_json::Map<String, serde_json::Value> = serde_json::Map::new();
    for row in rows {
        let Some(cells) = row.as_array_mut() else {
            continue;
        };
        if cells.len() != columns.len() {
            continue;
        }
        scratch.clear();
        for (col, cell) in columns.iter().zip(cells.iter()) {
            scratch.insert(col.clone(), cell.clone());
        }
        ctx.store
            .apply_flat_row(ctx.tenant_id, ctx.roles, ctx.collections, &mut scratch);
        for (cell, col) in cells.iter_mut().zip(columns.iter()) {
            if let Some(v) = scratch.get(col) {
                *cell = v.clone();
            }
        }
    }
}

#[cfg(test)]
#[path = "decoded_tests.rs"]
mod tests;
