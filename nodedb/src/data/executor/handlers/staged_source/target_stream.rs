// SPDX-License-Identifier: BUSL-1.1

//! Streaming target-row iteration and join-key hashing matching
//! [`nodedb_query::partition_hash_seeded`].

use std::collections::hash_map::DefaultHasher;
use std::hash::Hasher;
use std::ops::ControlFlow;
use std::path::Path;

use nodedb_types::columnar::StrictSchema;
use nodedb_types::value::coerce::EqCoercedBucket;
use nodedb_types::{DatabaseId, ObjectView, StorageKey, Surrogate, TenantId, Value};

use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format;
use crate::data::executor::handlers::transaction::overlay::{DocBaseRow, StagedValidity};
use crate::data::executor::strict_format;
use crate::engine::sparse::btree_versioned::VersionedScanParams;
use crate::engine::sparse::scan_stop::never_stop;
use crate::types::TxnId;
use nodedb_physical::physical_plan::{ValidTimeBounds, ValidTimeChange};

const TARGET_HEADER_LEN: usize = 12; // 4B LE surrogate + 8B LE target_seq

/// Frame one target row as `[4B LE surrogate][8B LE target_seq][stored_body]`.
pub(super) fn encode_target_frame(surrogate: u32, target_seq: u64, body: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(TARGET_HEADER_LEN + body.len());
    frame.extend_from_slice(&surrogate.to_le_bytes());
    frame.extend_from_slice(&target_seq.to_le_bytes());
    frame.extend_from_slice(body);
    frame
}

/// Decode one target frame produced by [`encode_target_frame`].
pub(super) fn decode_target_frame(frame: &[u8]) -> crate::Result<(StorageKey, u64, &[u8])> {
    if frame.len() < TARGET_HEADER_LEN {
        return Err(crate::Error::Storage {
            engine: "staged_source".into(),
            detail: format!("truncated staged target frame ({} bytes)", frame.len()),
        });
    }
    let mut sur_bytes = [0u8; 4];
    sur_bytes.copy_from_slice(&frame[..4]);
    let mut seq_bytes = [0u8; 8];
    seq_bytes.copy_from_slice(&frame[4..TARGET_HEADER_LEN]);
    let key = StorageKey::for_surrogate(Surrogate::new(u32::from_le_bytes(sur_bytes)));
    let target_seq = u64::from_le_bytes(seq_bytes);
    Ok((key, target_seq, &frame[TARGET_HEADER_LEN..]))
}

/// Extract the join key's [`EqCoercedBucket`] from one stored target row.
///
/// Decodes strict Binary Tuples via `strict_schema` and schemaless rows via
/// [`ObjectView`] (with whole-row decode fallback and optional `identity_column`
/// injection when `inject_identity` is set). Returns `Ok(None)` when the field
/// is missing, NULL, or incomparable/non-routable.
pub(super) fn target_join_route_key(
    key: StorageKey,
    bytes: &[u8],
    strict_schema: Option<&StrictSchema>,
    identity_column: &str,
    join_col: &str,
    collection: &str,
    inject_identity: bool,
) -> crate::Result<Option<EqCoercedBucket>> {
    let identity = key.to_identity();
    if let Some(schema) = strict_schema {
        let row = strict_format::binary_tuple_to_row_value(bytes, schema).ok_or_else(|| {
            crate::diag::strict_row_undecodable(collection, &key.to_string(), "target_join_key");
            strict_format::undecodable_strict_row(collection, identity.as_str())
        })?;
        return Ok(extract_value_field(&row, join_col).and_then(Value::eq_coerced_bucket));
    }

    if let Ok(view) = ObjectView::new(bytes) {
        let map_view_err = |e: nodedb_types::MsgpackError| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("target row decode: {e}"),
        };
        if let Some(val) = view.get(join_col).map_err(map_view_err)? {
            return Ok(val.eq_coerced_bucket());
        }
        if let Some((_, bare)) = join_col.rsplit_once('.')
            && let Some(val) = view.get(bare).map_err(map_view_err)?
        {
            return Ok(val.eq_coerced_bucket());
        }
        if inject_identity && matches_identity_col(join_col, identity_column) {
            return Ok(Value::String(identity.as_str().to_owned()).eq_coerced_bucket());
        }
        return Ok(None);
    }

    let val = doc_format::decode_document_value(bytes)?;
    if let Some(found) = extract_value_field(&val, join_col) {
        return Ok(found.eq_coerced_bucket());
    }
    if inject_identity && matches_identity_col(join_col, identity_column) {
        return Ok(Value::String(identity.as_str().to_owned()).eq_coerced_bucket());
    }
    Ok(None)
}

fn matches_identity_col(join_col: &str, identity_column: &str) -> bool {
    join_col == identity_column
        || join_col
            .rsplit_once('.')
            .is_some_and(|(_, bare)| bare == identity_column)
}

fn extract_value_field<'a>(row: &'a Value, join_col: &str) -> Option<&'a Value> {
    if let Some(v) = row.get(join_col) {
        return Some(v);
    }
    join_col
        .rsplit_once('.')
        .and_then(|(_, bare)| row.get(bare))
}

/// Compute the identical partition hash to `nodedb_query::partition_hash_seeded`
/// for one non-null target [`EqCoercedBucket`].
pub(super) fn hash_target_route_key(bucket: &EqCoercedBucket, seed: u64) -> u64 {
    let mut hasher = DefaultHasher::new();
    hasher.write_u64(seed);
    nodedb_query::join_match::hash_join_key(&mut hasher, Some(std::slice::from_ref(bucket)));
    hasher.finish()
}

/// Directory holding temporary target spill partitions during one `ClassifyStagedWrite`.
pub(super) fn target_spill_dir(
    data_dir: &Path,
    core_id: usize,
    txn_id: TxnId,
    stage_id: u64,
) -> std::path::PathBuf {
    crate::data::executor::handlers::transaction::overlay_gauge::txn_spill_dir(
        data_dir, core_id, txn_id,
    )
    .join(format!("tgt-{stage_id}"))
}

impl CoreLoop {
    /// Stream every live row of `collection` under BASE(`target_cut`) ∪
    /// OVERLAY(`txn_id`), applying `filters` per row without buffering the
    /// collection in RAM.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::data::executor) fn for_each_target_row(
        &self,
        txn_id: TxnId,
        database_id: u64,
        tid: u64,
        collection: &str,
        target_cut: Option<i64>,
        filters: Option<&[ScanFilter]>,
        mut visit: impl FnMut(StorageKey, &[u8]) -> crate::Result<()>,
    ) -> crate::Result<()> {
        let coll_key = (
            DatabaseId::new(database_id),
            TenantId::new(tid),
            collection.to_string(),
        );
        let mut overlay_view = self.doc_overlay_view(txn_id, &coll_key, None);
        let crs = self.crs_context();
        let active_filters = filters.filter(|f| !f.is_empty());
        let matcher = active_filters
            .map(|f| self.strict_aware_matcher(database_id, tid, collection, f, &crs));

        let mut dispatch_row = |key: StorageKey, body: &[u8]| -> crate::Result<()> {
            if let Some(m) = &matcher
                && !m(&key, body)?
            {
                return Ok(());
            }
            visit(key, body)
        };

        if let Some(ordinal) = target_cut {
            self.sparse.versioned_visit_as_of(
                VersionedScanParams {
                    database_id,
                    tenant: tid,
                    coll: collection,
                    sys_cutoff: Some(ordinal),
                    valid_at_ms: None,
                    limit: usize::MAX,
                },
                None,
                &never_stop,
                |key, base_bytes| {
                    match overlay_view.as_mut() {
                        Some(view) => match view.resolve_base(key)? {
                            DocBaseRow::Hidden => {}
                            DocBaseRow::Base => dispatch_row(*key, base_bytes)?,
                            DocBaseRow::Staged(staged) => dispatch_row(*key, &staged)?,
                        },
                        None => dispatch_row(*key, base_bytes)?,
                    }
                    Ok(true)
                },
            )?;
        } else {
            self.sparse
                .scan_documents_while(database_id, tid, collection, |key, base_bytes| {
                    match overlay_view.as_mut() {
                        Some(view) => match view.resolve_base(key)? {
                            DocBaseRow::Hidden => {}
                            DocBaseRow::Base => dispatch_row(*key, base_bytes)?,
                            DocBaseRow::Staged(staged) => dispatch_row(*key, &staged)?,
                        },
                        None => dispatch_row(*key, base_bytes)?,
                    }
                    Ok(ControlFlow::Continue(()))
                })?;
        }

        if let Some(view) = overlay_view.as_ref() {
            view.for_each_addition::<crate::Error, _>(|key, staged| {
                dispatch_row(key, staged)?;
                Ok(true)
            })?;
        }
        Ok(())
    }

    /// Resolve valid-time bounds for an updated target row without requiring `&mut self`.
    pub(in crate::data::executor) fn resolve_target_valid(
        &self,
        bitemporal: bool,
        database_id: u64,
        tid: u64,
        txn_id: TxnId,
        collection: &str,
        key: StorageKey,
    ) -> crate::Result<ValidTimeBounds> {
        if !bitemporal {
            return Ok(ValidTimeBounds::ALL_TIME);
        }
        let coll_key = (
            DatabaseId::new(database_id),
            TenantId::new(tid),
            collection.to_string(),
        );
        let staged = match self.txn_overlays.get(&txn_id) {
            Some(ov) => ov.staged_validity(&coll_key, key.surrogate().as_u32())?,
            None => StagedValidity::Unstaged,
        };
        let prior = match staged {
            StagedValidity::Interval(valid) => valid,
            StagedValidity::Deleted => ValidTimeBounds::ALL_TIME,
            StagedValidity::Unstaged => self
                .sparse
                .versioned_current_validity(database_id, tid, collection, &key)?
                .map_or(ValidTimeBounds::ALL_TIME, ValidTimeBounds::from),
        };
        Ok(ValidTimeChange::default().apply_to(prior)?)
    }
}

#[cfg(test)]
#[path = "target_stream_tests.rs"]
mod tests;
