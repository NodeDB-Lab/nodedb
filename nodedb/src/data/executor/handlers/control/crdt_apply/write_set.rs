// SPDX-License-Identifier: BUSL-1.1

//! The one-document-per-delta contract.
//!
//! Cross-engine identity assigns exactly one Control-Plane surrogate per delta,
//! so the Data Plane can materialize only the single frame-declared row. A
//! delta whose write-set names any other or additional row must be refused
//! loudly rather than materialized partially — silently dropping the extra rows
//! is the data-loss bug this guard closes.

use crate::data::executor::core_loop::CoreLoop;

/// The constraint name a delta outside its frame target violates.
const ONE_DOCUMENT_PER_DELTA: &str = "one_document_per_delta";

impl CoreLoop {
    /// Enforce the one-document-per-delta contract: every row a validated delta
    /// wrote must be exactly the frame-declared `(collection, document_id)`.
    ///
    /// A client that coalesced N document upserts into one delta, or tagged the
    /// frame with a synthetic id matching no written row, has no surrogate for
    /// the extra rows; materializing just one would silently drop the rest.
    /// The error is a CRDT constraint violation whose detail names the
    /// offending rows, so the caller surfaces it instead of losing data.
    pub(crate) fn single_document_write_set(
        collection: &str,
        document_id: &str,
        write_set: &[(String, String)],
    ) -> crate::Result<()> {
        let foreign: Vec<String> = write_set
            .iter()
            .filter(|(coll, row)| coll != collection || row != document_id)
            .map(|(coll, row)| format!("{coll}/{row}"))
            .collect();
        if foreign.is_empty() {
            return Ok(());
        }
        Err(crate::Error::Crdt(
            nodedb_crdt::CrdtError::ConstraintViolation {
                constraint: ONE_DOCUMENT_PER_DELTA.to_owned(),
                collection: collection.to_owned(),
                detail: format!(
                    "delta for {collection}/{document_id} wrote {} row(s) outside its frame \
                     target: [{}]; a delta must carry exactly one document (cross-engine \
                     identity binds one surrogate per delta)",
                    foreign.len(),
                    foreign.join(", ")
                ),
            },
        ))
    }
}

#[cfg(test)]
#[path = "write_set_tests.rs"]
mod tests;
