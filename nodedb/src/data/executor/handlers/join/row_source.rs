// SPDX-License-Identifier: BUSL-1.1

//! Uniform row-source abstraction for join sides.
//!
//! A [`RowSource`] represents one side of a join and allows the grace-hash-join
//! driver to consume rows through a single `for_each` call instead of inline
//! `scan_collection_for_each` calls scattered through `drive_grace_build`.
//!
//! Three variants exist:
//! - [`RowSource::LocalScan`] — pass-through wrapper around
//!   `CoreLoop::scan_collection_for_each`.
//! - [`RowSource::MsgpackArray`] — streams elements from a serialized msgpack
//!   array payload (`ProviderScan.rows`) one row at a time with zero
//!   intermediate `Vec` materialization.
//! - [`RowSource::ShuffleStream`] — streams rows from a LOCAL `[u32 LE len][row-bytes]`
//!   scratch file written by a cross-node shuffle or coordinator join spill.
//!
//! The `match self` inside [`RowSource::for_each`] is the single dispatch seam:
//! the grace driver in `grace_drive.rs` is parameterized over `RowSource` values
//! and never branches on the variant itself.

use std::path::{Path, PathBuf};

use nodedb_query::msgpack_scan::{array_header, resolve_qualified_key, skip_value};

use super::grace_repartition::FrameStreamReader;
use crate::bridge::scan_filter::decode_scan_filters;
use crate::data::executor::core_loop::CoreLoop;

/// One side of a join consumed through a uniform interface.
#[derive(Clone)]
pub(super) enum RowSource {
    /// Scan rows directly from a local collection on this core.
    LocalScan {
        database_id: u64,
        tenant_id: u64,
        collection: String,
        rls_filters: Vec<u8>,
        scan_filters: Vec<u8>,
    },
    /// Stream rows one element at a time directly from a canonical msgpack
    /// array payload without materializing a `Vec<(String, Vec<u8>)>`.
    MsgpackArray { payload: Vec<u8> },
    /// Stream rows from a LOCAL framed file (`[u32 LE len][row-bytes]` per row).
    ShuffleStream { path: PathBuf },
}

fn msgpack_row_error(detail: &str) -> crate::Error {
    crate::Error::Codec {
        detail: format!("RowSource::MsgpackArray: {detail}"),
    }
}

fn for_each_msgpack_array_row(
    payload: &[u8],
    mut f: impl FnMut(&[u8]) -> crate::Result<()>,
) -> crate::Result<()> {
    if payload.is_empty() {
        return Ok(());
    }
    let (count, mut pos) = array_header(payload, 0)
        .ok_or_else(|| msgpack_row_error("expected msgpack array header"))?;
    for _ in 0..count {
        let next = skip_value(payload, pos)
            .ok_or_else(|| msgpack_row_error("truncated element in msgpack array"))?;
        let entry = payload
            .get(pos..next)
            .ok_or_else(|| msgpack_row_error("element bounds out of range"))?;
        f(entry)?;
        pos = next;
    }
    if pos != payload.len() {
        return Err(msgpack_row_error("trailing bytes after msgpack array"));
    }
    Ok(())
}

fn resolve_doc_keys(first_doc: &[u8], resolved: &mut [String]) -> crate::Result<()> {
    for key in resolved {
        if let Some(qualified) = resolve_qualified_key(first_doc, key)? {
            *key = qualified;
        }
    }
    Ok(())
}

/// Resolve potentially qualified join keys (e.g. `k` -> `t.k`) against ONLY
/// the first element of a `ProviderScan` msgpack array payload.
pub(super) fn resolve_first_row_keys(
    payload: &[u8],
    keys: &[String],
) -> crate::Result<Vec<String>> {
    let mut resolved = keys.to_vec();
    if payload.is_empty() || resolved.is_empty() {
        return Ok(resolved);
    }
    let (count, pos) = array_header(payload, 0)
        .ok_or_else(|| msgpack_row_error("expected msgpack array header"))?;
    if count == 0 {
        return Ok(resolved);
    }
    let next = skip_value(payload, pos)
        .ok_or_else(|| msgpack_row_error("truncated first row in msgpack array"))?;
    let first_doc = payload
        .get(pos..next)
        .ok_or_else(|| msgpack_row_error("first row bounds out of range"))?;
    resolve_doc_keys(first_doc, &mut resolved)?;
    Ok(resolved)
}

/// Resolve potentially qualified join keys against the first frame of a
/// `[u32 LE len][row-bytes]` spill/shuffle file.
pub(super) fn resolve_first_frame_keys(path: &Path, keys: &[String]) -> crate::Result<Vec<String>> {
    let mut resolved = keys.to_vec();
    if resolved.is_empty() {
        return Ok(resolved);
    }
    let mut reader = FrameStreamReader::open(path)?;
    if let Some(first_doc) = reader.next_row()? {
        resolve_doc_keys(&first_doc, &mut resolved)?;
    }
    Ok(resolved)
}

impl RowSource {
    /// Resolve join keys against the source's first row when needed (`MsgpackArray`
    /// or `ShuffleStream` inputs produced from flattened sub-plans).
    pub(super) fn resolve_keys(&self, keys: &[String]) -> crate::Result<Vec<String>> {
        match self {
            RowSource::LocalScan { .. } => Ok(keys.to_vec()),
            RowSource::MsgpackArray { payload } => resolve_first_row_keys(payload, keys),
            RowSource::ShuffleStream { path } => resolve_first_frame_keys(path, keys),
        }
    }

    /// Iterate every row in this source, calling `f(id, bytes)` for each.
    ///
    /// For [`RowSource::MsgpackArray`] and [`RowSource::ShuffleStream`], `id` is
    /// always `""`: join semantics extract keys from the row bytes rather than
    /// the storage key, so `id.len()` contributes zero bytes.
    pub(super) fn for_each<F>(&self, core: &CoreLoop, mut f: F) -> crate::Result<()>
    where
        F: FnMut(&str, &[u8]) -> crate::Result<()>,
    {
        let crs = core.crs_context();
        match self {
            RowSource::LocalScan {
                database_id,
                tenant_id,
                collection,
                rls_filters,
                scan_filters,
            } => {
                if rls_filters.is_empty() && scan_filters.is_empty() {
                    return core.scan_collection_for_each(*database_id, *tenant_id, collection, f);
                }
                let mut filters = decode_scan_filters(rls_filters, "RLS filter (join side)")?;
                filters.extend(decode_scan_filters(scan_filters, "join side predicate")?);
                core.scan_collection_for_each(*database_id, *tenant_id, collection, |id, bytes| {
                    if crate::bridge::scan_filter::ScanFilter::all_match_binary(
                        &filters, bytes, &crs,
                    )? {
                        f(id, bytes)?;
                    }
                    Ok(())
                })
            }
            RowSource::MsgpackArray { payload } => {
                for_each_msgpack_array_row(payload, |row| f("", row))
            }
            RowSource::ShuffleStream { path } => {
                let mut reader = FrameStreamReader::open(path)?;
                while let Some(row) = reader.next_row()? {
                    f("", &row)?;
                }
                Ok(())
            }
        }
    }
}

#[cfg(test)]
#[path = "row_source_tests.rs"]
mod tests;
