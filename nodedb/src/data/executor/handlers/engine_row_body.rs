// SPDX-License-Identifier: BUSL-1.1

//! Engine-aware row body lookup and live-row enumeration across Columnar, KV,
//! and Sparse/Document collections.
//!
//! Search read, hydration, and backfill paths call these helpers so Columnar
//! and KV rows render as standard MessagePack maps without routing through
//! `SparseBodyFormat::Strict`.

use nodedb_columnar::VersionCut;
use nodedb_columnar::pk_index::RowLocation;
use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::{StorageKey, Surrogate, SystemTimeScope, Value};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_read::flushed_segment::SegmentBlocks;
use crate::data::executor::handlers::columnar_write::row_values_to_user_object;
use crate::data::executor::row_shape::{kv_row_to_doc, sparse_body_to_msgpack};
use crate::engine::kv::KvVersionedScan;
use crate::engine::kv::entry::NO_EXPIRY;
use crate::types::{DatabaseId, TenantId};

pub(in crate::data::executor) use super::engine_vector_backfill::EngineVectorBackfill;

/// Build the `(DatabaseId, TenantId, String)` engine lookup key.
fn engine_key(database_id: u64, tid: u64, collection: &str) -> (DatabaseId, TenantId, String) {
    (
        DatabaseId::new(database_id),
        TenantId::new(tid),
        collection.to_string(),
    )
}

/// Encode a schema-ordered columnar row as a standard MessagePack map.
pub(in crate::data::executor) fn encode_columnar_row_msgpack(
    schema: &ColumnarSchema,
    values: &[Value],
) -> crate::Result<Vec<u8>> {
    let obj = row_values_to_user_object(schema, values);
    nodedb_types::value_to_msgpack(&obj).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("columnar row encode: {e}"),
    })
}

impl CoreLoop {
    /// Whether `(database_id, tid, collection)` is backed by the columnar
    /// engine on this core.
    pub(in crate::data::executor) fn is_columnar_collection(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> bool {
        let key = engine_key(database_id, tid, collection);
        self.columnar_engines.contains_key(&key)
            || self.columnar_flushed_segments.contains_key(&key)
    }

    /// Whether `(database_id, tid, collection)` is backed by the KV engine on
    /// this core. Checks `kv_engine` directly so document collections are
    /// never misclassified.
    pub(in crate::data::executor) fn is_kv_collection(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> bool {
        self.kv_engine.has_collection(database_id, tid, collection)
            || self.kv_engine.has_indexes(database_id, tid, collection)
    }

    /// Whether `(database_id, tid, collection)` stores its rows in a
    /// non-sparse engine (Columnar or KV).
    pub(in crate::data::executor) fn is_non_sparse_collection(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> bool {
        self.is_columnar_collection(database_id, tid, collection)
            || self.is_kv_collection(database_id, tid, collection)
    }

    /// Whether a Columnar or KV collection holds at least one live row on this
    /// core.
    pub(in crate::data::executor) fn has_live_engine_rows(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> bool {
        let key = engine_key(database_id, tid, collection);
        if let Some(engine) = self.columnar_engines.get(&key) {
            return engine.live_row_count() > 0;
        }
        if self.kv_engine.has_collection(database_id, tid, collection) {
            let now_ms = self.kv_read_now_ms();
            return self
                .kv_engine
                .export_collection(database_id, tid, collection)
                .iter()
                .any(|entry| entry.expire_at_ms == NO_EXPIRY || entry.expire_at_ms > now_ms);
        }
        false
    }

    /// Fetch the columnar row matching `surrogate` visible at `at` (or live
    /// when `None`), encoded as a standard MessagePack map.
    pub(in crate::data::executor) fn columnar_row_by_surrogate_at(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        surrogate: Surrogate,
        at: Option<i64>,
    ) -> crate::Result<Option<Vec<u8>>> {
        let key = engine_key(database_id, tid, collection);
        let Some(engine) = self.columnar_engines.get(&key) else {
            return Ok(None);
        };
        let cut = at.map_or(VersionCut::Current, VersionCut::At);
        let schema = engine.schema();

        for (row_idx, slot) in engine.memtable_surrogates().iter().enumerate().rev() {
            if *slot == Some(surrogate)
                && let Some(values) = engine.get_memtable_version(row_idx, cut)?
            {
                return Ok(Some(encode_columnar_row_msgpack(schema, &values)?));
            }
        }

        if let (Some(segments), Some(sidecars)) = (
            self.columnar_flushed_segments.get(&key),
            self.columnar_flushed_surrogates.get(&key),
        ) {
            for (seg_idx, seg_bytes) in segments.iter().enumerate().rev() {
                let seg_id = seg_idx as u64 + 1;
                if engine.segment_skippable(seg_id, cut) {
                    continue;
                }
                let Some(seg_surrogates) = sidecars.get(seg_idx) else {
                    continue;
                };
                for (row_idx, slot) in seg_surrogates.iter().enumerate().rev() {
                    let Ok(row_u32) = u32::try_from(row_idx) else {
                        continue;
                    };
                    if *slot != Some(surrogate) || !engine.row_visible(seg_id, row_u32, cut) {
                        continue;
                    }
                    let segment = self.decode_flushed_segment(
                        &key,
                        seg_id,
                        seg_bytes,
                        schema,
                        SegmentBlocks::Row(row_idx),
                        "engine_row_body",
                    )?;
                    let values = segment.row(schema, row_idx)?;
                    return Ok(Some(encode_columnar_row_msgpack(schema, &values)?));
                }
            }
        }
        Ok(None)
    }

    /// Return every `(surrogate, sys_from, msgpack_map)` triple visible at
    /// `at` (or live when `None`) for a columnar collection.
    pub(in crate::data::executor) fn columnar_rows_with_ordinals_at(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        at: Option<i64>,
    ) -> crate::Result<Vec<(Surrogate, i64, Vec<u8>)>> {
        let key = engine_key(database_id, tid, collection);
        let Some(engine) = self.columnar_engines.get(&key) else {
            return Ok(Vec::new());
        };
        let cut = at.map_or(VersionCut::Current, VersionCut::At);
        let schema = engine.schema();
        let mut out = Vec::new();

        if let Some(segments) = self.columnar_flushed_segments.get(&key) {
            let sidecars = self.columnar_flushed_surrogates.get(&key);
            for (seg_idx, seg_bytes) in segments.iter().enumerate() {
                let seg_id = seg_idx as u64 + 1;
                if engine.segment_skippable(seg_id, cut) {
                    continue;
                }
                let Some(seg_surrogates) = sidecars.and_then(|s| s.get(seg_idx)) else {
                    continue;
                };
                let segment = self.decode_flushed_segment(
                    &key,
                    seg_id,
                    seg_bytes,
                    schema,
                    SegmentBlocks::Visible {
                        engine,
                        cut,
                        predicates: &[],
                    },
                    "engine_row_body",
                )?;
                for row_idx in 0..segment.row_count() {
                    let Ok(row_u32) = u32::try_from(row_idx) else {
                        continue;
                    };
                    if !segment.holds_row(row_idx) || !engine.row_visible(seg_id, row_u32, cut) {
                        continue;
                    }
                    let Some(surrogate) = seg_surrogates.get(row_idx).copied().flatten() else {
                        continue;
                    };
                    let values = segment.row(schema, row_idx)?;
                    let loc = RowLocation {
                        segment_id: seg_id,
                        row_index: row_u32,
                    };
                    let ordinal = engine.sys_from_at(loc).unwrap_or(0);
                    out.push((
                        surrogate,
                        ordinal,
                        encode_columnar_row_msgpack(schema, &values)?,
                    ));
                }
            }
        }

        let mem_seg_id = engine.memtable_segment_id();
        for row_res in engine.scan_memtable_versions(cut) {
            let (row_u32, Some(surrogate), values) = row_res? else {
                continue;
            };
            let loc = RowLocation {
                segment_id: mem_seg_id,
                row_index: row_u32,
            };
            let ordinal = engine.sys_from_at(loc).unwrap_or(0);
            out.push((
                surrogate,
                ordinal,
                encode_columnar_row_msgpack(schema, &values)?,
            ));
        }
        Ok(out)
    }

    /// Fetch the KV row matching `surrogate` visible at `at` (or live when
    /// `None`), encoded as a standard MessagePack map.
    pub(in crate::data::executor) fn kv_row_by_surrogate_at(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        surrogate: Surrogate,
        at: Option<i64>,
    ) -> crate::Result<Option<Vec<u8>>> {
        let now_ms = self.kv_read_now_ms();
        match at {
            None => {
                let Some(raw_key) =
                    self.kv_engine
                        .key_for_surrogate(database_id, tid, collection, surrogate)
                else {
                    return Ok(None);
                };
                let Some(raw_val) =
                    self.kv_engine
                        .get(database_id, tid, collection, &raw_key, now_ms)
                else {
                    return Ok(None);
                };
                Ok(Some(kv_row_to_doc(&raw_key, &raw_val)?.1))
            }
            Some(ordinal) => {
                let scope = SystemTimeScope::AsOf(ordinal);
                if let Some(raw_key) =
                    self.kv_engine
                        .key_for_surrogate(database_id, tid, collection, surrogate)
                    && let Some((raw_val, _)) =
                        self.kv_engine
                            .get_at(database_id, tid, collection, &raw_key, scope, now_ms)
                {
                    return Ok(Some(kv_row_to_doc(&raw_key, &raw_val)?.1));
                }
                let (rows, _) = self.kv_engine.scan_at(KvVersionedScan {
                    database_id,
                    tenant_id: tid,
                    collection,
                    cursor: &[],
                    count: usize::MAX,
                    now_ms,
                    match_pattern: None,
                    surrogate_ceiling: None,
                    system_time: scope,
                });
                for row in rows {
                    if row.surrogate == surrogate {
                        return Ok(Some(kv_row_to_doc(&row.key, &row.value)?.1));
                    }
                }
                Ok(None)
            }
        }
    }

    /// Return every `(surrogate, sys_from, msgpack_map)` triple visible at
    /// `at` (or live when `None`) for a KV collection.
    pub(in crate::data::executor) fn kv_rows_with_ordinals_at(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        at: Option<i64>,
    ) -> crate::Result<Vec<(Surrogate, i64, Vec<u8>)>> {
        let now_ms = self.kv_read_now_ms();
        let mut out = Vec::new();
        match at {
            None => {
                for entry in self
                    .kv_engine
                    .export_collection(database_id, tid, collection)
                {
                    if (entry.expire_at_ms != NO_EXPIRY && entry.expire_at_ms <= now_ms)
                        || entry.surrogate == Surrogate::ZERO
                    {
                        continue;
                    }
                    let (_, mp) = kv_row_to_doc(&entry.key, &entry.value)?;
                    out.push((entry.surrogate, entry.sys_from, mp));
                }
            }
            Some(ordinal) => {
                let (rows, _) = self.kv_engine.scan_at(KvVersionedScan {
                    database_id,
                    tenant_id: tid,
                    collection,
                    cursor: &[],
                    count: usize::MAX,
                    now_ms,
                    match_pattern: None,
                    surrogate_ceiling: None,
                    system_time: SystemTimeScope::AsOf(ordinal),
                });
                for row in rows {
                    if row.surrogate == Surrogate::ZERO {
                        continue;
                    }
                    let (_, mp) = kv_row_to_doc(&row.key, &row.value)?;
                    out.push((row.surrogate, row.sys_from, mp));
                }
            }
        }
        Ok(out)
    }

    /// Return live `(surrogate, sys_from, msgpack_map)` rows for a Columnar or
    /// KV collection, or empty for sparse/document collections.
    pub(in crate::data::executor) fn engine_live_rows_with_ordinals(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> crate::Result<Vec<(Surrogate, i64, Vec<u8>)>> {
        if self.is_columnar_collection(database_id, tid, collection) {
            return self.columnar_rows_with_ordinals_at(database_id, tid, collection, None);
        }
        if self.is_kv_collection(database_id, tid, collection) {
            return self.kv_rows_with_ordinals_at(database_id, tid, collection, None);
        }
        Ok(Vec::new())
    }

    /// Return `(surrogate, msgpack_map)` rows visible at `at` (or live when
    /// `None`) for a Columnar or KV collection.
    pub(in crate::data::executor) fn engine_rows_with_surrogates_at(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        at: Option<i64>,
    ) -> crate::Result<Vec<(Surrogate, Vec<u8>)>> {
        let rows = if self.is_columnar_collection(database_id, tid, collection) {
            self.columnar_rows_with_ordinals_at(database_id, tid, collection, at)?
        } else if self.is_kv_collection(database_id, tid, collection) {
            self.kv_rows_with_ordinals_at(database_id, tid, collection, at)?
        } else {
            return Ok(Vec::new());
        };
        Ok(rows.into_iter().map(|(s, _, body)| (s, body)).collect())
    }

    /// Fetch the normalized MessagePack row body of `key` visible at `at` (or
    /// live when `None`), dispatching across Columnar, KV, and Sparse engines.
    pub(in crate::data::executor) fn engine_row_body_at(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        key: &StorageKey,
        at: Option<i64>,
    ) -> crate::Result<Option<Vec<u8>>> {
        if self.is_columnar_collection(database_id, tid, collection) {
            return self.columnar_row_by_surrogate_at(
                database_id,
                tid,
                collection,
                key.surrogate(),
                at,
            );
        }
        if self.is_kv_collection(database_id, tid, collection) {
            return self.kv_row_by_surrogate_at(database_id, tid, collection, key.surrogate(), at);
        }
        let raw = match at {
            None => self.current_row_body(database_id, tid, collection, key)?,
            Some(ordinal) => self.sparse.versioned_get_as_of(
                database_id,
                tid,
                collection,
                key,
                Some(ordinal),
                None,
            )?,
        };
        let Some(bytes) = raw else {
            return Ok(None);
        };
        let format =
            self.sparse_body_format(DatabaseId::new(database_id), TenantId::new(tid), collection);
        Ok(Some(
            sparse_body_to_msgpack(&bytes, format.as_format_ref())?.into_owned(),
        ))
    }
}
