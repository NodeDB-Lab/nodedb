// SPDX-License-Identifier: BUSL-1.1

//! Resolve the rows a vector-primary `DELETE` / `UPDATE` targets.
//!
//! Point keys arrive as surrogates the Control Plane bound from the primary
//! key. A predicate arrives as serialized `ScanFilter`s and is evaluated
//! here against every payload sidecar row, decoded through the vector
//! sidecar format — the same converter `SELECT` on the collection uses, so
//! `WHERE owner = 'x'` matches the same rows on a write as on a read.

use nodedb_physical::physical_plan::VectorWriteTargets;
use nodedb_types::{StorageKey, Surrogate};

use crate::bridge::envelope::ErrorCode;
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::vector_row_column::{
    filters_reference_vector_field, with_vector_column,
};
use crate::data::executor::scan_normalize::sparse_row_to_native_doc;
use crate::data::executor::sparse_body_format::SparseBodyFormatRef;

/// Decode the serialized `ScanFilter`s of a predicate write. A malformed
/// payload is an error, never an empty predicate: a silent decode failure
/// would turn a `WHERE` into a whole-collection write.
pub(in crate::data::executor) fn decode_vector_write_filters(
    collection: &str,
    filter_bytes: &[u8],
) -> Result<Vec<ScanFilter>, ErrorCode> {
    if filter_bytes.is_empty() {
        return Ok(Vec::new());
    }
    zerompk::from_msgpack(filter_bytes).map_err(|e| ErrorCode::Internal {
        detail: format!("vector-primary predicate write on '{collection}': filter decode: {e}"),
    })
}

/// Whether one sidecar row satisfies `filters`, evaluated on the row decoded
/// through the vector sidecar format, the same converter `SELECT` uses. A
/// predicate that divides by zero fails the statement, the same as it fails
/// the equivalent `SELECT`. Empty `filters` match every row.
/// `identity_column` is the column the row's identity renders under.
pub(in crate::data::executor) fn vector_sidecar_matches(
    key: &StorageKey,
    sidecar: &[u8],
    filters: &[ScanFilter],
    identity_column: &str,
    vector_col: Option<(&str, &[f32])>,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<bool, ErrorCode> {
    if filters.is_empty() {
        return Ok(true);
    }
    let (_id, mut mp) = sparse_row_to_native_doc(
        key,
        sidecar,
        SparseBodyFormatRef::VectorSidecar,
        identity_column,
    )
    .map_err(ErrorCode::from)?;
    if let Some((field, vector)) = vector_col {
        mp = with_vector_column(&mp, field, vector).map_err(ErrorCode::from)?;
    }
    ScanFilter::all_match_binary(filters, &mp, crs).map_err(ErrorCode::from)
}

impl CoreLoop {
    /// The surrogates `targets` names, in a deterministic order.
    ///
    /// Point targets keep statement order with duplicates removed. A point
    /// target under `Surrogate::ZERO` names no row and refuses the statement.
    /// Predicate targets come back in sparse-store key order. A malformed
    /// filter payload is an error, never an empty predicate: a silent decode
    /// failure would turn a `WHERE` into a whole-collection write.
    pub(in crate::data::executor) fn resolve_vector_direct_targets(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        targets: &VectorWriteTargets,
    ) -> Result<Vec<Surrogate>, ErrorCode> {
        match targets {
            VectorWriteTargets::Surrogates(surrogates) => {
                if let Some(refusal) = surrogates.iter().find_map(|s| {
                    crate::data::executor::handlers::unbound_surrogate::refuse_unbound(
                        "vector", collection, *s,
                    )
                }) {
                    return Err(refusal);
                }
                let mut seen = std::collections::HashSet::with_capacity(surrogates.len());
                Ok(surrogates
                    .iter()
                    .copied()
                    .filter(|s| seen.insert(*s))
                    .collect())
            }
            VectorWriteTargets::Predicate(filter_bytes) => {
                let filters = decode_vector_write_filters(collection, filter_bytes)?;
                self.scan_vector_sidecar_matches(database_id, tid, collection, &filters)
            }
        }
    }

    /// Every sidecar row of `collection` that `filters` matches, as the
    /// surrogate its storage key carries.
    pub(in crate::data::executor) fn scan_vector_sidecar_matches(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        filters: &[ScanFilter],
    ) -> Result<Vec<Surrogate>, ErrorCode> {
        let deadline = crate::data::executor::deadline::DeadlineCheck::none();
        self.scan_vector_sidecar_matches_with_deadline(
            database_id,
            tid,
            collection,
            filters,
            &deadline,
        )
    }

    /// Like [`Self::scan_vector_sidecar_matches`], aborting with
    /// `deadline.error_code()` when `deadline` trips during the scan.
    pub(in crate::data::executor) fn scan_vector_sidecar_matches_with_deadline(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        filters: &[ScanFilter],
        deadline: &crate::data::executor::deadline::DeadlineCheck,
    ) -> Result<Vec<Surrogate>, ErrorCode> {
        let crs = self.crs_context();
        let identity_column = self.identity_column(database_id, tid, collection);
        let vector_field = self
            .vector_primary_field(database_id, tid, collection)
            .filter(|field| filters_reference_vector_field(&[], filters, field));
        // The filter error is held and returned once the scan ends.
        let mut matched: Result<(), ErrorCode> = Ok(());
        let mut out = Vec::new();
        self.sparse
            .scan_documents_while(database_id, tid, collection, |key, body| {
                if deadline.expired() {
                    matched = Err(deadline.error_code());
                    return Ok(std::ops::ControlFlow::Break(()));
                }
                let vector_storage = match vector_field.as_deref() {
                    Some(field) => match self.committed_primary_vector(
                        database_id,
                        tid,
                        collection,
                        field,
                        key.surrogate(),
                    ) {
                        Ok(vec) => Some((field, vec)),
                        Err(e) => {
                            matched = Err(ErrorCode::from(e));
                            return Ok(std::ops::ControlFlow::Break(()));
                        }
                    },
                    None => None,
                };
                let vector_col = vector_storage
                    .as_ref()
                    .map(|(field, vec)| (*field, vec.as_slice()));
                match vector_sidecar_matches(key, body, filters, &identity_column, vector_col, &crs)
                {
                    Ok(true) => out.push(key.surrogate()),
                    Ok(false) => {}
                    Err(e) => {
                        matched = Err(e);
                        return Ok(std::ops::ControlFlow::Break(()));
                    }
                }
                Ok(std::ops::ControlFlow::Continue(()))
            })
            .map_err(|e| ErrorCode::Internal {
                detail: format!("vector-primary sidecar scan on '{collection}': {e}"),
            })?;
        matched?;
        Ok(out)
    }
}
