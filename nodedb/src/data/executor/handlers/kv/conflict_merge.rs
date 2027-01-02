// SPDX-License-Identifier: BUSL-1.1

//! The one `INSERT ... ON CONFLICT (key) DO UPDATE SET` post-image for a KV
//! row.
//!
//! The live handler, the transaction resolver, statement staging, and WAL
//! replay all compute the post-image here, so a staged value, its durable
//! replay, and the autocommit write never diverge. A KV body is either raw
//! scalar bytes or a msgpack map; the merge decodes both sides through
//! `kv_body_to_row` and re-encodes in the existing body's shape, so a raw
//! row stays raw and RESP `GET` keeps returning the bare value.

use nodedb_physical::physical_plan::{DeclaredColumn, UpdateValue};
use nodedb_query::msgpack_scan::{KvBodyError, KvBodyShape, kv_body_to_row, row_to_kv_body};
use nodedb_types::Value;

use crate::data::executor::handlers::kv::declared_body::coerce_kv_body;
use crate::data::executor::handlers::upsert::apply_on_conflict_updates;
use crate::data::executor::strict_format::coerce_declared_row;

/// The body the upsert stores. With no `existing` row it is `incoming`.
/// Otherwise it is `updates` applied to `existing`, with `incoming` as the
/// `EXCLUDED` row, in `existing`'s shape.
///
/// Every `declared` column of the stored body holds the value its type
/// stores, in both branches.
pub(in crate::data::executor) fn merge_kv_conflict_body(
    existing: Option<&[u8]>,
    incoming: &[u8],
    updates: &[(String, UpdateValue)],
    declared: &[DeclaredColumn],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<u8>> {
    let Some(existing) = existing else {
        return Ok(coerce_kv_body(incoming, declared)?.into_owned());
    };
    let (mut existing_row, shape) = kv_body_to_row(existing).map_err(KvBodyError::from)?;
    if let Value::Object(map) = &mut existing_row {
        coerce_declared_row(map, declared)?;
    }
    let (mut excluded_row, _) = kv_body_to_row(incoming).map_err(KvBodyError::from)?;
    if let Value::Object(map) = &mut excluded_row {
        coerce_declared_row(map, declared)?;
    }
    let mut merged = apply_on_conflict_updates(existing_row, &excluded_row, updates, crs)?;
    if let Value::Object(map) = &mut merged {
        coerce_declared_row(map, declared)?;
    }
    let shape = if shape == KvBodyShape::Map && !nodedb_types::plain_msgpack_keeps_type(&merged) {
        KvBodyShape::Native
    } else {
        shape
    };
    Ok(row_to_kv_body(&merged, shape)?)
}

#[cfg(test)]
#[path = "conflict_merge_tests.rs"]
mod tests;
