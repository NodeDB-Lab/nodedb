// SPDX-License-Identifier: BUSL-1.1

//! ANN tuning shared by the vector search handlers.
//!
//! Resolves the beam width and rerank oversample one search reads, so the
//! search body works in plain numbers.

use nodedb_vector::rerank::{DEFAULT_OVERSAMPLE, SearchBreadth, recall_scale};
use tracing::debug;

/// Resolved ANN tuning for a single search call.
#[derive(Debug)]
pub(super) struct ResolvedAnnOptions {
    /// Beam width and rerank oversample after any explicit override and the
    /// recall target.
    pub breadth: SearchBreadth,
}

/// Distil `VectorAnnOptions` into the breadth the search reads.
///
/// `ef_search` takes the override or `base_ef_search`. `oversample` takes the
/// override or `DEFAULT_OVERSAMPLE`. A `target_recall` above 0.80 widens
/// both through `recall_scale`. A `target_recall` outside `(0.0, 1.0]` is a
/// data exception.
pub(super) fn apply_ann_options(
    core_id: usize,
    collection: &str,
    base_ef_search: usize,
    ann: &nodedb_types::VectorAnnOptions,
) -> crate::Result<ResolvedAnnOptions> {
    if ann.query_dim.is_some() || ann.meta_token_budget.is_some() {
        debug!(
            core = core_id,
            %collection,
            query_dim = ?ann.query_dim,
            meta_token_budget = ?ann.meta_token_budget,
            "ann_options received"
        );
    }
    let ef_search = ann.ef_search_override.unwrap_or(base_ef_search);
    let oversample = ann.oversample.unwrap_or(DEFAULT_OVERSAMPLE).max(1);
    let (ef_search, oversample) = recall_scale(ann.target_recall, ef_search, oversample)
        .map_err(nodedb_vector::error::VectorError::from)?;
    Ok(ResolvedAnnOptions {
        breadth: SearchBreadth {
            ef_search,
            oversample,
        },
    })
}

#[cfg(test)]
#[path = "vector_search_ann_tests.rs"]
mod tests;
