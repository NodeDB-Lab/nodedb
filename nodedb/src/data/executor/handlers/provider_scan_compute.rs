// SPDX-License-Identifier: BUSL-1.1

//! Window-function and computed-column evaluation for `QueryOp::ProviderScan`.
//!
//! Runs after filter and before sort/distinct/offset/project/limit in the
//! `ProviderScan` pipeline. Each msgpack row decodes to a `nodedb_types::Value`,
//! windows evaluate over the full row set, computed columns evaluate
//! per-row, and the result re-encodes to msgpack. `Value` keeps NaN and
//! ±Infinity results, which a JSON number cannot. Skipped entirely when both
//! byte slices are empty, so the zero-decode msgpack path stays untouched for
//! a plain relational scan.

use crate::bridge::envelope::ErrorCode;
use crate::bridge::expr_eval::{ComputedColumn, SqlExpr};
use crate::bridge::window_func::{WindowFuncSpec, evaluate_window_functions};

/// Decode a `Vec<T>` from MessagePack, tagging decode failures with which
/// byte slice (`kind`, e.g. `"window"` or `"computed"`) failed.
fn decode_bytes<'a, T: zerompk::FromMessagePack<'a>>(
    bytes: &'a [u8],
    kind: &str,
) -> crate::Result<T> {
    zerompk::from_msgpack(bytes).map_err(|e| {
        crate::Error::DataPlane(ErrorCode::Internal {
            detail: format!("ProviderScan: malformed {kind} bytes: {e}"),
        })
    })
}

/// The join sides whose star the tail writes under bare column names: the
/// computed entries `side.* AS *`. They name columns and compute no value.
pub(super) fn bare_star_sides(computed_bytes: &[u8]) -> crate::Result<Vec<String>> {
    if computed_bytes.is_empty() {
        return Ok(Vec::new());
    }
    let columns: Vec<ComputedColumn> = decode_bytes(computed_bytes, "computed")?;
    Ok(columns
        .iter()
        .filter_map(bare_star_side)
        .map(str::to_owned)
        .collect())
}

fn bare_star_side(column: &ComputedColumn) -> Option<&str> {
    match &column.expr {
        SqlExpr::Column(source) if column.alias == "*" => source.strip_suffix(".*"),
        _ => None,
    }
}

/// Apply window functions then computed columns to `rows`, both optional and
/// independently controlled by `window_bytes` / `computed_bytes` being
/// non-empty. Returns `rows` unchanged, still msgpack-encoded, when both are
/// empty.
pub(in crate::data::executor) fn apply_windows_and_computed(
    rows: Vec<Vec<u8>>,
    window_bytes: &[u8],
    computed_bytes: &[u8],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<Vec<u8>>> {
    if window_bytes.is_empty() && computed_bytes.is_empty() {
        return Ok(rows);
    }

    let window_specs: Vec<WindowFuncSpec> = if window_bytes.is_empty() {
        Vec::new()
    } else {
        decode_bytes(window_bytes, "window")?
    };
    let mut computed_cols: Vec<ComputedColumn> = if computed_bytes.is_empty() {
        Vec::new()
    } else {
        decode_bytes(computed_bytes, "computed")?
    };
    computed_cols.retain(|column| bare_star_side(column).is_none());

    let mut value_rows: Vec<(String, nodedb_types::Value)> = Vec::with_capacity(rows.len());
    for (idx, row) in rows.iter().enumerate() {
        let value = crate::data::executor::doc_format::decode_document_value(row).map_err(|e| {
            crate::Error::DataPlane(ErrorCode::Internal {
                detail: format!("ProviderScan: malformed row for window/computed evaluation: {e}"),
            })
        })?;
        value_rows.push((idx.to_string(), value));
    }

    if !window_specs.is_empty() {
        evaluate_window_functions(&mut value_rows, &window_specs, crs)
            .map_err(crate::Error::from)?;
    }

    if !computed_cols.is_empty() {
        let mut updates: Vec<(usize, nodedb_types::Value)> =
            Vec::with_capacity(computed_cols.len());
        for (_, row) in &mut value_rows {
            // Every computed column evaluates against the row as it stood before
            // this loop, matching `apply_projection_msgpack`'s semantics: later computed
            // columns never observe earlier ones' results.
            updates.clear();
            for (idx, cc) in computed_cols.iter().enumerate() {
                // A value under an internal computed key is that entry's value,
                // computed below this scan. Any other name can be a stored
                // column, which the entry's own value replaces.
                let computed_below = cc.writes_internal_key()
                    && matches!(row.get(&cc.alias), Some(v) if !v.is_null());
                if computed_below {
                    continue;
                }
                updates.push((idx, cc.expr.eval(row, crs)?));
            }
            if let nodedb_types::Value::Object(obj) = row {
                for (idx, v) in updates.drain(..) {
                    if let Some(cc) = computed_cols.get(idx) {
                        obj.insert(cc.alias.clone(), v);
                    }
                }
            }
        }
    }

    let mut out = Vec::with_capacity(value_rows.len());
    for (_, row) in value_rows {
        let bytes = zerompk::to_msgpack_vec(&row).map_err(|e| {
            crate::Error::DataPlane(ErrorCode::Internal {
                detail: format!(
                    "ProviderScan: failed to re-encode row after window/computed evaluation: {e}"
                ),
            })
        })?;
        out.push(bytes);
    }

    Ok(out)
}

#[cfg(test)]
#[path = "provider_scan_compute_tests.rs"]
mod tests;
