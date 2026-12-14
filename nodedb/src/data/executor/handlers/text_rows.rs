// SPDX-License-Identifier: BUSL-1.1

//! Row sets of a full-text read: the current version of each base row, and
//! the rows the residual WHERE filters and RLS admit before ranking.
//!
//! Hydration, eligibility, and the score scan read rows through the same
//! functions here, so the three can never disagree about which version of a
//! row is current or how a predicate sees it.

use crate::data::executor::handlers::transaction::overlay::staged_vector_sidecar;
use std::ops::ControlFlow;

use nodedb_types::{StorageKey, Surrogate, SurrogateBitmap};

use crate::bridge::envelope::ErrorCode;
use crate::bridge::scan_filter::{ScanFilter, decode_scan_filters};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::deadline::DeadlineCheck;
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::data::executor::row_shape::sparse_row_to_native_doc;
use crate::data::executor::sparse_body_format::SparseBodyFormatRef;
use crate::data::executor::task::ExecutionTask;
use crate::types::TenantId;

/// The row predicates a full-text read applies before ranking: the residual
/// WHERE filters and the RLS filters, with the CRS context their geo
/// functions resolve SRIDs through.
pub(in crate::data::executor) struct TextRowGate<'c> {
    filters: Vec<ScanFilter>,
    rls: Vec<ScanFilter>,
    crs: nodedb_crs::CrsContext<'c>,
}

impl<'c> TextRowGate<'c> {
    /// Decode the serialized `Vec<ScanFilter>` of both predicate sets.
    pub(in crate::data::executor) fn new(
        filters: &[u8],
        rls_filters: &[u8],
        crs: nodedb_crs::CrsContext<'c>,
    ) -> crate::Result<Self> {
        Ok(Self {
            filters: decode_scan_filters(filters, "text search filters")?,
            rls: decode_scan_filters(rls_filters, "text search RLS filters")?,
            crs,
        })
    }

    /// Whether every row passes: no residual filter and no RLS filter.
    pub(in crate::data::executor) fn is_open(&self) -> bool {
        self.filters.is_empty() && self.rls.is_empty()
    }

    /// Whether `rls` admits the row image (fail-closed) and every residual
    /// filter passes. Errors in `rls` collapse to `false`; errors in
    /// residual `filters` propagate on RLS-visible rows.
    pub(in crate::data::executor) fn admits(&self, image: &[u8]) -> crate::Result<bool> {
        Ok(ScanFilter::rls_then_where_binary(
            &self.rls,
            &self.filters,
            image,
            &self.crs,
        )?)
    }
}

/// The msgpack image filters and RLS read for a row: the normalized body
/// with its identity under `identity_column`, the same image the base
/// document scan matches and returns.
pub(in crate::data::executor) fn text_row_image(
    key: &StorageKey,
    body: &[u8],
    format: SparseBodyFormatRef<'_>,
    identity_column: &str,
) -> crate::Result<Vec<u8>> {
    Ok(sparse_row_to_native_doc(key, body, format, identity_column)?.1)
}

impl CoreLoop {
    /// Surrogates of `collection` whose row passes `gate`, judged before
    /// ranking. A read at a cut judges each row's version visible at the
    /// cut. Staged rows of the issuing transaction are judged on their staged
    /// body when the cut merges them. A staged tombstone or TRUNCATE removes
    /// base rows. `None` when the gate is open.
    pub(in crate::data::executor) fn text_eligible_rows(
        &self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
        gate: &TextRowGate,
        cut: super::search_cut::SearchCut,
    ) -> crate::Result<Option<SurrogateBitmap>> {
        if gate.is_open() {
            return Ok(None);
        }
        let database_id = task.request.database_id;
        let tenant = TenantId::new(tid);
        let non_sparse = self.is_non_sparse_collection(database_id.as_u64(), tid, collection);
        let format = self.sparse_body_format(database_id, tenant, collection);
        let body_format = if non_sparse {
            SparseBodyFormatRef::Document
        } else {
            format.as_format_ref()
        };
        let identity_column = self.identity_column(database_id.as_u64(), tid, collection);
        let admits = |key: &StorageKey, bytes: &[u8]| -> crate::Result<bool> {
            gate.admits(&text_row_image(key, bytes, body_format, &identity_column)?)
        };
        let coll_key = (database_id, tenant, collection.to_string());
        let overlay = match task.request.txn_id.filter(|_| cut.merge_overlay) {
            Some(txn_id) => {
                // Read-your-own-writes refreshes the lease (see the reaper).
                self.touch_overlay(txn_id);
                self.txn_overlays.get(&txn_id)
            }
            None => None,
        };

        let deadline = DeadlineCheck::for_task(task);
        let mut eligible = SurrogateBitmap::new();
        if overlay.is_none_or(|o| o.base_visible(&coll_key)) {
            if non_sparse {
                for (surrogate, bytes) in self.engine_rows_with_surrogates_at(
                    database_id.as_u64(),
                    tid,
                    collection,
                    cut.at,
                )? {
                    if deadline.expired() {
                        return Err(crate::Error::DataPlane(ErrorCode::DeadlineExceeded));
                    }
                    let key = StorageKey::for_surrogate(surrogate);
                    if admits(&key, &bytes)? {
                        eligible.insert(surrogate);
                    }
                }
            } else {
                match cut.at {
                    None => {
                        self.for_each_current_row(
                            database_id.as_u64(),
                            tid,
                            collection,
                            |key, bytes| {
                                if deadline.expired() {
                                    return Err(crate::Error::DataPlane(
                                        ErrorCode::DeadlineExceeded,
                                    ));
                                }
                                if admits(key, bytes)? {
                                    eligible.insert(key.surrogate());
                                }
                                Ok(ControlFlow::Continue(()))
                            },
                        )?;
                    }
                    Some(at) => {
                        // The scan's predicate cannot fail, so an evaluation
                        // error is held and returned once the scan ends.
                        let failure: std::cell::RefCell<Option<crate::Error>> =
                            std::cell::RefCell::new(None);
                        let predicate = |key: &StorageKey, bytes: &[u8]| match admits(key, bytes) {
                            Ok(admitted) => admitted,
                            Err(e) => {
                                failure.borrow_mut().get_or_insert(e);
                                false
                            }
                        };
                        let rows = self.sparse.versioned_scan_as_of(
                            crate::engine::sparse::btree_versioned::VersionedScanParams {
                                database_id: database_id.as_u64(),
                                tenant: tid,
                                coll: collection,
                                sys_cutoff: Some(at),
                                valid_at_ms: None,
                                limit: usize::MAX,
                            },
                            &predicate,
                            &|| deadline.expired(),
                        )?;
                        if deadline.tripped() {
                            return Err(crate::Error::DataPlane(ErrorCode::DeadlineExceeded));
                        }
                        if let Some(e) = failure.into_inner() {
                            return Err(e);
                        }
                        for (key, _) in rows {
                            eligible.insert(key.surrogate());
                        }
                    }
                }
            }
        }
        if let Some(overlay) = overlay {
            for item in overlay.iter_for_collection(&coll_key) {
                if deadline.expired() {
                    return Err(crate::Error::DataPlane(ErrorCode::DeadlineExceeded));
                }
                let (surrogate, staged) = item?;
                let surrogate = Surrogate::new(surrogate);
                let keep = match &*staged {
                    // A staged vector-primary put holds its sidecar inside
                    // the staged row.
                    Staged::Put(body)
                        if matches!(body_format, SparseBodyFormatRef::VectorSidecar) =>
                    {
                        admits(
                            &StorageKey::for_surrogate(surrogate),
                            &staged_vector_sidecar(body)?,
                        )?
                    }
                    Staged::Put(body) => admits(&StorageKey::for_surrogate(surrogate), body)?,
                    Staged::Tombstone => false,
                };
                if keep {
                    eligible.insert(surrogate);
                } else {
                    eligible.remove(surrogate);
                }
            }
        }
        Ok(Some(eligible))
    }
}

/// The rows both the plan's prefilter and the gated rows admit.
pub(in crate::data::executor) fn combine_eligible(
    prefilter: Option<&SurrogateBitmap>,
    eligible: Option<SurrogateBitmap>,
) -> Option<SurrogateBitmap> {
    match (prefilter, eligible) {
        (Some(prefilter), Some(eligible)) => Some(prefilter.intersect(&eligible)),
        (Some(prefilter), None) => Some(prefilter.clone()),
        (None, eligible) => eligible,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn msgpack(value: serde_json::Value) -> Vec<u8> {
        nodedb_types::json_to_msgpack_or_empty(&value)
    }

    fn id_filter(id: &str) -> Vec<u8> {
        let filter = ScanFilter {
            field: "id".into(),
            op: crate::bridge::scan_filter::FilterOp::Eq,
            value: nodedb_types::Value::String(id.into()),
            clauses: Vec::new(),
            expr: None,
        };
        zerompk::to_msgpack_vec(&vec![filter]).unwrap()
    }

    /// A row stored without an `id` field matches `id = '<identity>'`: the
    /// image carries the identity the storage key holds.
    #[test]
    fn row_image_carries_the_key_identity() {
        let key = StorageKey::for_surrogate(Surrogate::new(42));
        let body = msgpack(serde_json::json!({ "body": "rust" }));
        let image = text_row_image(&key, &body, SparseBodyFormatRef::Document, "id").unwrap();
        let identity = key.to_identity();
        let gate = TextRowGate::new(
            &id_filter(identity.as_str()),
            &[],
            nodedb_crs::CrsContext::builtin_only(),
        )
        .unwrap();
        assert!(gate.admits(&image).unwrap());
        let other = TextRowGate::new(
            &id_filter("nope"),
            &[],
            nodedb_crs::CrsContext::builtin_only(),
        )
        .unwrap();
        assert!(!other.admits(&image).unwrap());
    }

    /// RLS naming `id` reads the injected identity too.
    #[test]
    fn rls_on_id_reads_the_key_identity() {
        let key = StorageKey::for_surrogate(Surrogate::new(7));
        let body = msgpack(serde_json::json!({ "body": "rust" }));
        let image = text_row_image(&key, &body, SparseBodyFormatRef::Document, "id").unwrap();
        let identity = key.to_identity();
        let gate = TextRowGate::new(
            &[],
            &id_filter(identity.as_str()),
            nodedb_crs::CrsContext::builtin_only(),
        )
        .unwrap();
        assert!(!gate.is_open());
        assert!(gate.admits(&image).unwrap());
    }

    /// A row of a declared-key collection carries no synthesized `id`: a
    /// predicate on `id` finds nothing, and one on the key finds the key.
    #[test]
    fn a_declared_key_row_image_has_no_id() {
        let key = StorageKey::for_surrogate(Surrogate::new(9));
        let body = msgpack(serde_json::json!({ "sku": "p1", "body": "rust" }));
        let image = text_row_image(&key, &body, SparseBodyFormatRef::Document, "sku").unwrap();
        let identity = key.to_identity();
        let on_id = TextRowGate::new(
            &id_filter(identity.as_str()),
            &[],
            nodedb_crs::CrsContext::builtin_only(),
        )
        .unwrap();
        assert!(!on_id.admits(&image).unwrap());
        let sku = ScanFilter {
            field: "sku".into(),
            op: crate::bridge::scan_filter::FilterOp::Eq,
            value: nodedb_types::Value::String("p1".into()),
            clauses: Vec::new(),
            expr: None,
        };
        let on_key = TextRowGate::new(
            &zerompk::to_msgpack_vec(&vec![sku]).unwrap(),
            &[],
            nodedb_crs::CrsContext::builtin_only(),
        )
        .unwrap();
        assert!(on_key.admits(&image).unwrap());
    }
}
