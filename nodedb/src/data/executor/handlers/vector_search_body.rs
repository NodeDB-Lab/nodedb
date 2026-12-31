// SPDX-License-Identifier: BUSL-1.1

//! The row bodies vector and hybrid searches attach to their hits, at the search's cut.

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay::{StagedRead, StagedRows};
use crate::types::{DatabaseId, TenantId};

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
        if let Some(bytes) = self.engine_row_body_at(database_id, tid, collection, &key, at)? {
            let bytes = match self.sparse_body_format(
                DatabaseId::new(database_id),
                TenantId::new(tid),
                collection,
            ) {
                crate::data::executor::sparse_body_format::SparseBodyFormat::VectorSidecar => {
                    match self.vector_primary_field(database_id, tid, collection) {
                        Some(field) => {
                            let vector = self.primary_vector_at(
                                database_id,
                                tid,
                                collection,
                                &field,
                                key.surrogate(),
                                at,
                            )?;
                            crate::data::executor::handlers::vector_row_column::with_vector_column(
                                &bytes, &field, &vector,
                            )?
                        }
                        None => bytes,
                    }
                }
                _ => bytes,
            };
            hit.body = Some(bytes);
        }
        Ok(hit)
    }

    /// The stored body of `key` at `at`, or its current version for `None`.
    /// A current read takes the row at its current version, so a bitemporal
    /// collection attaches.
    pub(in crate::data::executor) fn row_body_at(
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
        if self.is_non_sparse_collection(database_id, tid, collection) {
            return self.attach_body(database_id, tid, collection, true, at, hit);
        }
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

    /// The normalized document body of one fused search hit at `at`, read
    /// from `staged`, the issuing transaction's staged rows, when it wrote
    /// the row.
    ///
    /// Returns `Ok(None)` for a headless hit (no surrogate binding), a row
    /// the transaction removed, or a missing row.
    pub(in crate::data::executor) fn fused_hit_body(
        &self,
        coll_key: &(DatabaseId, TenantId, String),
        staged: Option<&StagedRows<'_>>,
        at: Option<i64>,
        key: &super::hybrid_key::HybridFusionKey,
    ) -> crate::Result<Option<Vec<u8>>> {
        let Some(storage_key) = key.storage_key() else {
            return Ok(None);
        };
        let read = match staged {
            Some(rows) => rows.read_msgpack(&storage_key)?,
            None => StagedRead::Base,
        };
        let (database_id, tid, collection) = coll_key;
        let db = database_id.as_u64();
        let tenant = tid.as_u64();
        let body = match read {
            StagedRead::Row(body) => {
                if let Some(field) = self.vector_primary_field(db, tenant, collection)
                    && let Some(rows) = staged
                    && let Some(staged_entry) =
                        rows.overlay.get(coll_key, storage_key.surrogate().0)?
                    && let super::transaction::overlay::Staged::Put(raw) = staged_entry.as_ref()
                {
                    let vec_data =
                        super::transaction::overlay::StagedVectorRow::from_bytes(raw)?.vector;
                    return Ok(Some(super::vector_row_column::with_vector_column(
                        &body, &field, &vec_data,
                    )?));
                }
                return Ok(Some(body));
            }
            StagedRead::Hidden => return Ok(None),
            StagedRead::Base => {
                match self.engine_row_body_at(db, tenant, collection, &storage_key, at)? {
                    Some(bytes) => bytes,
                    None => return Ok(None),
                }
            }
        };
        let body = match self.sparse_body_format(*database_id, *tid, collection) {
            crate::data::executor::sparse_body_format::SparseBodyFormat::VectorSidecar => {
                match self.vector_primary_field(db, tenant, collection) {
                    Some(field) => {
                        let vector = self.primary_vector_at(
                            db,
                            tenant,
                            collection,
                            &field,
                            storage_key.surrogate(),
                            at,
                        )?;
                        super::vector_row_column::with_vector_column(&body, &field, &vector)?
                    }
                    None => body,
                }
            }
            _ => body,
        };
        Ok(Some(body))
    }
}
