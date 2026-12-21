// SPDX-License-Identifier: BUSL-1.1

//! Primary-key shadowing for clone reads.
//!
//! A source row whose primary key the clone target already holds is hidden,
//! whether or not a copy-up mapping or a KV tombstone records it. A target row
//! written before its mapping or tombstone (a copy-up that failed between the
//! two, or a materializer copy) then reads once.
//!
//! Both result sets reach this node in full, so the keys are compared on the
//! rows themselves. A document row's key is its identity under the rule
//! INSERT applies ([`RowIdentity::of_stored_row`]): the declared primary key's
//! body value, else the `id` body value, else the storage surrogate. The rule
//! reads only the row and the replicated collection descriptor, so every node
//! derives the same keys, with no surrogate binding and no RPC. A KV row is
//! named by its real KV key, never by a body field (see `kv_read`).
//!
//! Only a plain row scan qualifies. A projected, computed, or aggregated row
//! does not carry the full body, and its `id` can be a user column.

use std::collections::HashSet;

use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan, QueryOp};
use nodedb_query::msgpack_scan;
use nodedb_types::{RowIdentity, StorageKey};

use super::kv_read::{KvRead, kv_leaf, kv_read};
use crate::control::server::response_shape::kv::apply_kv_wrap;

/// Which key a plain row scan's rows carry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RowScan {
    /// `{id, data}` rows: `id` is the storage key, `data` the full body.
    Document,
    /// Batch-get `{key, value}` rows. The response shaper pairs each row
    /// with its plan key in `key`.
    KvBatch,
    /// A point read's one row, named by the key in its plan. The clone read
    /// skips a shadowed source point read before dispatch.
    KvPoint,
    /// Stamped sync envelopes `{id, data, ...}`: `id` is the entry's KV key.
    KvEnvelope,
}

/// The row shape of `plan` when it returns whole rows, else `None`.
///
/// Gather and post-process wrappers qualify only when they keep every row
/// whole: no projection, computed column, or window function.
pub(super) fn plain_row_scan(plan: &PhysicalPlan) -> Option<RowScan> {
    match plan {
        PhysicalPlan::Query(QueryOp::Exchange(op)) => plain_row_scan(&op.child),
        PhysicalPlan::Query(QueryOp::PostProcess {
            input,
            projection,
            computed_columns,
            window_functions,
            ..
        }) if projection.is_empty()
            && computed_columns.is_empty()
            && window_functions.is_empty() =>
        {
            plain_row_scan(input)
        }
        PhysicalPlan::Document(DocumentOp::Scan {
            projection,
            computed_columns,
            window_functions,
            ..
        }) if projection.is_empty()
            && computed_columns.is_empty()
            && window_functions.is_empty() =>
        {
            Some(RowScan::Document)
        }
        PhysicalPlan::Kv(op) => match kv_read(op) {
            // A clone read reads a plain scan as envelopes. A bare row's
            // `key` cell can be a body field, so it names no row.
            KvRead::PlainScan(_) | KvRead::Unkeyed => None,
            // An envelope scan carries no projection or computed column.
            KvRead::EnvelopeScan => Some(RowScan::KvEnvelope),
            KvRead::Point(_) => Some(RowScan::KvPoint),
            KvRead::Batch => Some(RowScan::KvBatch),
        },
        _ => None,
    }
}

/// Every row's key in a msgpack array of plain scan rows.
///
/// `plan` shapes a KV point read's bare row first. `declared_primary_key` is
/// the collection's declared key column, `None` for the default `id`.
pub(super) fn row_keys(
    shape: RowScan,
    plan: &PhysicalPlan,
    payload: &[u8],
    declared_primary_key: Option<&str>,
) -> crate::Result<HashSet<String>> {
    let mut keys = HashSet::new();
    if shape == RowScan::KvPoint {
        // A point read misses with an empty payload. Any row it answers is
        // the plan key's row, whatever its body holds.
        if let Some(KvRead::Point(key)) = kv_leaf(plan).map(kv_read)
            && !payload.is_empty()
        {
            keys.insert(String::from_utf8_lossy(key).into_owned());
        }
        return Ok(keys);
    }
    let wrapped = super::merge::wrap_single_map_as_array(apply_kv_wrap(plan, payload)?);
    for_each_row(&wrapped, |row| {
        if let Some(key) = row_key(shape, row, declared_primary_key) {
            keys.insert(key);
        }
    });
    Ok(keys)
}

/// Drop every row of a msgpack array whose key is in `shadowed`. Returns the
/// payload unchanged when nothing is dropped, and `None` only when a non-empty
/// payload is not a msgpack array.
pub(super) fn drop_shadowed_rows(
    shape: RowScan,
    payload: &[u8],
    declared_primary_key: Option<&str>,
    shadowed: &HashSet<String>,
) -> Option<Vec<u8>> {
    if shadowed.is_empty() || payload.is_empty() {
        return Some(payload.to_vec());
    }
    let (count, _) = msgpack_scan::array_header(payload, 0)?;
    let mut kept: Vec<&[u8]> = Vec::with_capacity(count);
    let walked = for_each_row(payload, |row| {
        let hidden =
            row_key(shape, row, declared_primary_key).is_some_and(|k| shadowed.contains(&k));
        if !hidden {
            kept.push(row);
        }
    });
    if walked != count {
        return None;
    }
    if kept.len() == count {
        return Some(payload.to_vec());
    }
    let mut buf = Vec::with_capacity(payload.len());
    msgpack_scan::write_array_header(&mut buf, kept.len());
    for row in kept {
        buf.extend_from_slice(row);
    }
    Some(buf)
}

/// Call `visit` with each element of a msgpack array. Returns how many
/// elements were visited, fewer than the header count on a malformed payload.
fn for_each_row<'a>(payload: &'a [u8], mut visit: impl FnMut(&'a [u8])) -> usize {
    let Some((count, mut offset)) = msgpack_scan::array_header(payload, 0) else {
        return 0;
    };
    for visited in 0..count {
        let Some(next) = msgpack_scan::skip_value(payload, offset) else {
            return visited;
        };
        visit(&payload[offset..next]);
        offset = next;
    }
    count
}

/// One row's key. A document row without a parseable storage key has none.
/// A KV row without its key cell has none. Such a row is never shadowed here.
/// A point read's row names no key in its bytes: its plan key does.
fn row_key(shape: RowScan, row: &[u8], declared_primary_key: Option<&str>) -> Option<String> {
    match shape {
        RowScan::KvPoint => None,
        RowScan::KvBatch => msgpack_scan::extract_field(row, 0, "key")
            .and_then(|(start, _)| msgpack_scan::read_str(row, start))
            .map(str::to_string),
        RowScan::KvEnvelope => msgpack_scan::extract_field(row, 0, "id")
            .and_then(|(start, _)| msgpack_scan::read_str(row, start))
            .map(str::to_string),
        RowScan::Document => {
            let storage_key = msgpack_scan::extract_field(row, 0, "id")
                .and_then(|(start, _)| msgpack_scan::read_str(row, start))
                .and_then(StorageKey::parse)?;
            let (start, end) = msgpack_scan::extract_field(row, 0, "data")?;
            Some(
                RowIdentity::of_stored_row(&row[start..end], declared_primary_key, storage_key)
                    .into_string(),
            )
        }
    }
}

#[cfg(test)]
#[path = "shadow_tests.rs"]
mod tests;
