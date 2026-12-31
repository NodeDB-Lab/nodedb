// SPDX-License-Identifier: BUSL-1.1

//! Universal document scan: routes to the correct engine and returns every
//! row as an object row, plain or native tagged, that `ObjectView` reads.
//!
//! Every query handler (aggregate, join, sort, filter, subquery) should
//! use `scan_collection` instead of calling engine-specific scan methods.
//! This gives a single place to handle format differences:
//! - Schemaless document → msgpack (already standard, or JSON transcoded)
//! - Strict document → Binary Tuple → decode → msgpack
//! - Key-Value → zerompk Value → transcode → msgpack
//! - Columnar → segment and memtable rows → msgpack
//! - Timeseries → memtable and partition rows → msgpack

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_read::flushed_segment::SegmentBlocks;
use crate::engine::kv::KvScanParams;

impl CoreLoop {
    /// Whether a stored row passes the caller's row-level-security filters.
    ///
    /// `rls_filters` is the MessagePack `Vec<ScanFilter>` the planner injected;
    /// empty means no policy applies and every row passes. Used by point and
    /// batch reads, which have no pushdown filter slot in storage and so
    /// evaluate the policy on the fetched bytes.
    ///
    /// A raw scalar KV body (the single-`value` SQL form, RESP `SET`) is
    /// decided against the `{value}` row reads present for it, so a policy
    /// naming another column excludes it as it excludes any row lacking that
    /// column.
    pub(in crate::data::executor) fn row_passes_rls(
        &self,
        row: &[u8],
        rls_filters: &[u8],
    ) -> crate::Result<bool> {
        use crate::bridge::scan_filter::ScanFilter;
        use nodedb_query::msgpack_scan::{KvBodyShape, kv_body_shape, kv_body_to_row};

        if rls_filters.is_empty() {
            return Ok(true);
        }
        let filters = crate::bridge::scan_filter::decode_scan_filters(rls_filters, "RLS filter")?;
        let crs = self.crs_context();
        let raw_scalar = kv_body_shape(row) == KvBodyShape::Raw
            && !crate::data::executor::response_codec::is_native_row(row);
        if raw_scalar {
            let (presented, _) = kv_body_to_row(row).map_err(|e| crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("KV raw body for an RLS check: {e}"),
            })?;
            return Ok(ScanFilter::rls_admits_value(&filters, &presented, &crs));
        }
        Ok(ScanFilter::rls_admits_binary(&filters, row, &crs))
    }

    /// Universal scan: reads from the correct engine for `collection` and
    /// returns `(doc_id, msgpack_bytes)` pairs, each an object row.
    ///
    /// Routing order:
    /// 1. Timeseries (by identity): memtable rows, then flushed partitions
    /// 2. KV engine (if collection has KV entries)
    /// 3. Columnar storage (plain/spatial engine)
    /// 4. Sparse/document engine (default)
    ///
    /// Every row is an object row that keeps its typed cells, so callers
    /// (aggregate, join, sort, filter) never need engine-specific code.
    pub fn scan_collection(
        &self,
        did: u64,
        tid: u64,
        collection: &str,
        limit: usize,
    ) -> crate::Result<Vec<(String, Vec<u8>)>> {
        // 1. Timeseries
        if self.is_timeseries_collection(did, tid, collection) {
            return self.scan_timeseries_docs(did, tid, collection, limit);
        }

        // 2. KV engine
        let kv_docs = self.scan_kv(did, tid, collection, limit)?;
        if !kv_docs.is_empty() {
            return Ok(kv_docs);
        }

        // 3. Columnar engine
        let col_docs = self.scan_columnar(
            did,
            tid,
            collection,
            limit,
            nodedb_columnar::VersionCut::Current,
        )?;
        if !col_docs.is_empty() {
            return Ok(col_docs);
        }

        // 4. Sparse/document engine (schemaless + strict)
        self.scan_sparse(did, tid, collection, limit)
    }

    /// Row-at-a-time scan: invokes `f(id, raw_msgpack_bytes)` for every row
    /// in `collection` without an upper-row cap.
    ///
    /// Routing follows the same priority order as [`scan_collection`]:
    /// Timeseries → KV → Columnar → Sparse/document. Each row is an object row
    /// when it is passed to `f`.
    ///
    /// The callback receives shared references to the data; it must copy any
    /// bytes it wants to retain beyond the call. If `f` returns `Err`, iteration
    /// stops immediately and the error is propagated. Scan errors from the
    /// underlying engine are also propagated via `crate::Result`.
    ///
    /// There is intentionally no `limit` parameter — bounding is the caller's
    /// responsibility (e.g. the grace-hash join pipeline).
    // Consumed by the streamed grace-hash join build/probe pipeline
    // (`drive_grace_build`).
    pub(in crate::data::executor) fn scan_collection_for_each<F>(
        &self,
        did: u64,
        tid: u64,
        collection: &str,
        mut f: F,
    ) -> crate::Result<()>
    where
        F: FnMut(&str, &[u8]) -> crate::Result<()>,
    {
        // Timeseries — read by identity from memtable and partitions.
        if self.is_timeseries_collection(did, tid, collection) {
            for (id, bytes) in &self.scan_timeseries_docs(did, tid, collection, usize::MAX)? {
                f(id, bytes)?;
            }
            return Ok(());
        }

        // 1. KV engine — TRULY streams row-at-a-time via `scan_for_each`.
        //    Mirrors the materializing path's `if !kv_docs.is_empty()`
        //    early-return: a KV collection with zero live rows falls through.
        let now_ms = self.kv_read_now_ms();
        let kv_shape = self.kv_row_shape_of(did, tid, collection);
        let mut found = false;
        self.kv_engine.scan_for_each(
            KvScanParams {
                database_id: did,
                tenant_id: tid,
                collection,
                cursor: &[],
                count: usize::MAX,
                now_ms,
                match_pattern: None,
                filter_field: None,
                filter_value: None,
                surrogate_ceiling: None,
            },
            |key, value| {
                found = true;
                let (key_str, mp) = kv_row_to_doc_with_shape(key, value, kv_shape.as_shape())?;
                f(&key_str, &mp)
            },
        )?;
        if found {
            return Ok(());
        }

        // 2. Columnar — materializes internally; iterate the batch per-row.
        // columnar stays materialized — per-row segment streaming is a separate
        // follow-up (flushed-segment decode).
        let col_docs = self.scan_columnar(
            did,
            tid,
            collection,
            usize::MAX,
            nodedb_columnar::VersionCut::Current,
        )?;
        if !col_docs.is_empty() {
            for (id, bytes) in &col_docs {
                f(id, bytes)?;
            }
            return Ok(());
        }

        // 3. Sparse/document engine (schemaless + strict + vector-primary
        //    sidecar) — streams each row's current version via
        //    `for_each_current_row`, one row at a time. The body encoding is
        //    resolved once up
        //    front through the same helper `scan_sparse` uses, so the streaming
        //    and materializing scans cannot disagree about a row's shape.
        let database_id = crate::types::DatabaseId::new(did);
        let tenant_id = crate::types::TenantId::new(tid);
        let format = self.sparse_body_format(database_id, tenant_id, collection);
        let identity_column = self.identity_column(did, tid, collection);
        let vector_field = if matches!(
            format,
            crate::data::executor::sparse_body_format::SparseBodyFormat::VectorSidecar
        ) {
            self.vector_primary_field(did, tid, collection)
        } else {
            None
        };
        // Each row at its current version, so a bitemporal collection scans.
        self.for_each_current_row(did, tid, collection, |id, raw| {
            let (id_s, mut mp) =
                sparse_row_to_relational_doc(id, raw, format.as_format_ref(), &identity_column)?;
            if let Some(ref field) = vector_field {
                let vector =
                    self.committed_primary_vector(did, tid, collection, field, id.surrogate())?;
                mp = super::handlers::vector_row_column::with_vector_column(&mp, field, &vector)?;
            }
            f(&id_s, &mp).map(|()| std::ops::ControlFlow::Continue(()))
        })
    }

    /// Scan KV engine entries as object rows, each carrying its `key`
    /// ([`kv_row_to_doc_with_shape`]).
    fn scan_kv(
        &self,
        did: u64,
        tid: u64,
        collection: &str,
        limit: usize,
    ) -> crate::Result<Vec<(String, Vec<u8>)>> {
        let now_ms = self.kv_read_now_ms();
        let kv_shape = self.kv_row_shape_of(did, tid, collection);
        let (entries, _next_cursor) = self.kv_engine.scan(KvScanParams {
            database_id: did,
            tenant_id: tid,
            collection,
            cursor: &[],
            count: limit,
            now_ms,
            match_pattern: None,
            filter_field: None,
            filter_value: None,
            surrogate_ceiling: None,
        });
        entries
            .iter()
            .map(|(key, value)| kv_row_to_doc_with_shape(key, value, kv_shape.as_shape()))
            .collect()
    }

    /// Scan plain/spatial columnar rows → standard msgpack: flushed
    /// segments, then the live memtable. The scan reads the row versions
    /// visible at `cut`. At `Current` the delete bitmap marks every ended
    /// version.
    pub(in crate::data::executor) fn scan_columnar(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        limit: usize,
        cut: nodedb_columnar::VersionCut,
    ) -> crate::Result<Vec<(String, Vec<u8>)>> {
        let columnar_key = (
            nodedb_types::DatabaseId::new(database_id),
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        let Some(engine) = self.columnar_engines.get(&columnar_key) else {
            return Ok(Vec::new());
        };

        let schema = engine.schema();
        let mut results = Vec::new();

        // 1. Read from flushed segments (older rows drained from prior memtable flushes).
        if let Some(segments) = self.columnar_flushed_segments.get(&columnar_key) {
            for (seg_idx, seg_bytes) in segments.iter().enumerate() {
                if results.len() >= limit {
                    break;
                }
                let seg_id = seg_idx as u64 + 1;
                if engine.segment_skippable(seg_id, cut) {
                    continue;
                }
                // A segment that does not read refuses the scan. Skipping it
                // would answer without the segment's rows.
                let segment = self.decode_flushed_segment(
                    &columnar_key,
                    seg_id,
                    seg_bytes,
                    schema,
                    SegmentBlocks::Visible {
                        engine,
                        cut,
                        predicates: &[],
                    },
                    "columnar_normalized_scan",
                )?;
                for row_idx in 0..segment.row_count() {
                    if results.len() >= limit {
                        break;
                    }
                    if !segment.holds_row(row_idx) {
                        continue;
                    }
                    // A row the cut does not see is skipped.
                    let visible = u32::try_from(row_idx)
                        .is_ok_and(|row| engine.row_visible(seg_id, row, cut));
                    if !visible {
                        continue;
                    }
                    let row = segment.row(schema, row_idx)?;
                    results.push(columnar_row_to_doc(schema, row)?);
                }
            }
        }

        // 2. Read from the live memtable (most-recent rows not yet flushed).
        if results.len() < limit {
            for row in engine.scan_memtable_versions(cut) {
                if results.len() >= limit {
                    break;
                }
                let (_, _, row) = row?;
                results.push(columnar_row_to_doc(schema, row)?);
            }
        }

        Ok(results)
    }

    /// Scan sparse/document engine → standard msgpack.
    /// Handles both schemaless (msgpack) and strict (Binary Tuple) formats.
    pub(super) fn scan_sparse(
        &self,
        did: u64,
        tid: u64,
        collection: &str,
        limit: usize,
    ) -> crate::Result<Vec<(String, Vec<u8>)>> {
        // Each row at its current version, so a bitemporal collection scans.
        let docs = self.current_rows(did, tid, collection, limit)?;
        let database_id = crate::types::DatabaseId::new(did);
        let tenant_id = crate::types::TenantId::new(tid);
        let format = self.sparse_body_format(database_id, tenant_id, collection);
        let identity_column = self.identity_column(did, tid, collection);

        let mut normalized = Vec::with_capacity(docs.len());
        for (id, raw) in docs {
            normalized.push(sparse_row_to_relational_doc(
                &id,
                &raw,
                format.as_format_ref(),
                &identity_column,
            )?);
        }
        Ok(normalized)
    }
}

/// A positional columnar row as `(id, native tagged object)`: the `id`
/// column's text, or empty when the row has none, and the row keyed by
/// column name. The native encoding keeps `DECIMAL`, `UUID` and other typed
/// cells typed for the relational paths that read these rows.
pub(in crate::data::executor) fn columnar_row_to_doc(
    schema: &nodedb_types::columnar::ColumnarSchema,
    row: Vec<nodedb_types::value::Value>,
) -> crate::Result<(String, Vec<u8>)> {
    let mut id = String::new();
    let mut map = std::collections::HashMap::with_capacity(schema.columns.len());
    for (col_def, val) in schema.columns.iter().zip(row) {
        if col_def.name == "id"
            && let nodedb_types::value::Value::String(s) = &val
        {
            id.clone_from(s);
        }
        map.insert(col_def.name.clone(), val);
    }
    let mp = zerompk::to_msgpack_vec(&nodedb_types::value::Value::Object(map)).map_err(|e| {
        crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("encode normalized columnar row: {e}"),
        }
    })?;
    Ok((id, mp))
}

// The per-row shape converters live in `row_shape`, beside each other and
// away from the scan orchestration above. Re-exported here because every
// caller in this directory reaches them through `scan_normalize::` and the
// split must not be visible to them.
pub(in crate::data::executor) use super::kv_row_shape::kv_row_to_doc_with_shape;
pub(in crate::data::executor) use super::row_shape::{
    decoded_col_to_value, sparse_body_to_msgpack, sparse_row_to_doc, sparse_row_to_native_doc,
    sparse_row_to_relational_doc,
};

#[cfg(test)]
#[path = "scan_normalize_tests.rs"]
mod tests;
