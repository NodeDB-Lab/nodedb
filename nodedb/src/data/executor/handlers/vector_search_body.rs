// SPDX-License-Identifier: BUSL-1.1

//! The row bodies vector and hybrid searches attach to their hits, at the search's cut.

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay::{Staged, staged_vector_sidecar};
use crate::data::executor::sparse_body_format::SparseBodyFormat;
use crate::data::executor::task::ExecutionTask;
use crate::types::TenantId;

impl CoreLoop {
    /// Fetch the document body via the sparse engine (keyed by
    /// surrogate-hex) and attach it to the hit. Used both by the RLS path
    /// (the Control Plane evaluates the predicate against `body`) and by
    /// the slow-path SELECT (the Control Plane response translator flattens
    /// the body's fields into the hit JSON so payload columns surface to
    /// the client). When `attach == false`, or the hit carries no surrogate
    /// binding, the hit is returned unchanged. A storage read error fails
    /// the call: a hit without its body would skip the RLS predicate check.
    ///
    /// The bytes are normalized to a standard msgpack map through the shared
    /// sparse-body normalizer, resolved from the collection's registered kind.
    /// A vector-primary collection's rows are `zerompk` TAGGED sidecars and a
    /// classic collection's are ordinary document bodies; the two are
    /// indistinguishable byte-wise, and both the RLS filter evaluator and the
    /// Control-Plane flatten read the attached body as one shape.
    ///
    /// `at` is the system-time ordinal a search at a cut reads: the body is
    /// the row's version visible there. `None` attaches the current version.
    #[inline]
    pub(in crate::data::executor) fn attach_body(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        attach: bool,
        at: Option<i64>,
        mut hit: super::super::response_codec::VectorSearchHit,
    ) -> crate::Result<super::super::response_codec::VectorSearchHit> {
        if !attach {
            return Ok(hit);
        }
        let Some(key) = hit.id.storage_key() else {
            return Ok(hit);
        };
        if let Some(bytes) = self.row_body_at(database_id, tid, collection, &key, at)? {
            let format = self.sparse_body_format(
                crate::types::DatabaseId::new(database_id),
                crate::types::TenantId::new(tid),
                collection,
            );
            // Owned: the hit outlives `bytes`, which is the storage read's
            // local buffer.
            hit.body = Some(
                crate::data::executor::scan_normalize::sparse_body_to_msgpack(
                    &bytes,
                    format.as_format_ref(),
                )?
                .into_owned(),
            );
        }
        Ok(hit)
    }

    /// The stored body of `key` at `at`, or its current version for `None`.
    /// A current read takes the row at its current version, so a bitemporal
    /// collection attaches.
    fn row_body_at(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        key: &nodedb_types::StorageKey,
        at: Option<i64>,
    ) -> crate::Result<Option<Vec<u8>>> {
        match at {
            None => self.current_row_body(database_id, tid, collection, key),
            Some(ordinal) => Ok(self.sparse.versioned_get_as_of(
                database_id,
                tid,
                collection,
                key,
                Some(ordinal),
                None,
            )?),
        }
    }

    /// [`Self::attach_body`] for a candidate the residual filter has yet to
    /// pass. A strict body decodes only `columns`, the fields the filter
    /// reads, so a candidate the filter drops never pays for its other
    /// columns. Any other body format attaches whole.
    pub(in crate::data::executor) fn attach_filter_body(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        columns: &[String],
        at: Option<i64>,
        mut hit: super::super::response_codec::VectorSearchHit,
    ) -> crate::Result<super::super::response_codec::VectorSearchHit> {
        let format = self.sparse_body_format(
            crate::types::DatabaseId::new(database_id),
            crate::types::TenantId::new(tid),
            collection,
        );
        let crate::data::executor::sparse_body_format::SparseBodyFormat::Strict(schema) = &format
        else {
            return self.attach_body(database_id, tid, collection, true, at, hit);
        };
        let Some(key) = hit.id.storage_key() else {
            return Ok(hit);
        };
        if let Some(bytes) = self.row_body_at(database_id, tid, collection, &key, at)? {
            hit.body = crate::data::executor::strict_format::binary_tuple_columns_to_msgpack(
                &bytes, schema, columns,
            );
        }
        Ok(hit)
    }

    /// Fetch and normalize the document body of one fused hybrid-search hit at
    /// `cut`, consulting the active transaction's staging overlay when
    /// `cut.merge_overlay` is set.
    ///
    /// Returns `Ok(None)` for a headless hit (no surrogate binding), a staged
    /// tombstone, or a missing row. A staged vector-primary row unwraps its
    /// sidecar before normalizing through `sparse_body_to_msgpack`.
    pub(in crate::data::executor) fn hybrid_hit_body(
        &self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
        cut: super::search_cut::SearchCut,
        key: &super::hybrid_key::HybridFusionKey,
    ) -> crate::Result<Option<Vec<u8>>> {
        let Some(storage_key) = key.storage_key() else {
            return Ok(None);
        };
        let database_id = task.request.database_id;
        let tenant_id = TenantId::new(tid);
        let format = self.sparse_body_format(database_id, tenant_id, collection);

        let raw_bytes = if let Some(txn_id) = task.request.txn_id.filter(|_| cut.merge_overlay) {
            self.touch_overlay(txn_id);
            let coll_key = (database_id, tenant_id, collection.to_string());
            let overlay_hit = match self.txn_overlays.get(&txn_id) {
                Some(overlay) => {
                    let surrogate = storage_key.surrogate().as_u32();
                    match overlay.get(&coll_key, surrogate)?.as_deref() {
                        Some(Staged::Put(body)) => {
                            let bytes = if matches!(format, SparseBodyFormat::VectorSidecar) {
                                staged_vector_sidecar(body)?
                            } else {
                                body.clone()
                            };
                            Some(Some(bytes))
                        }
                        Some(Staged::Tombstone) => Some(None),
                        None if overlay.is_truncated(&coll_key) => Some(None),
                        None => None,
                    }
                }
                None => None,
            };
            match overlay_hit {
                Some(bytes) => bytes,
                None => {
                    self.row_body_at(database_id.as_u64(), tid, collection, &storage_key, cut.at)?
                }
            }
        } else {
            self.row_body_at(database_id.as_u64(), tid, collection, &storage_key, cut.at)?
        };

        let Some(bytes) = raw_bytes else {
            return Ok(None);
        };
        let normalized = crate::data::executor::scan_normalize::sparse_body_to_msgpack(
            &bytes,
            format.as_format_ref(),
        )?
        .into_owned();
        Ok(Some(normalized))
    }
}
