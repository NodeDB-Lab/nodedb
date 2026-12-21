// SPDX-License-Identifier: BUSL-1.1

//! RLS resolution for full-text-search operations.

use nodedb_physical::physical_plan::TextOp;

use super::context::RlsCtx;

/// Exhaustive over [`TextOp`] so a new text operation forces a decision
/// between injecting, refusing, and no-op.
pub(super) fn inject_text(ctx: &RlsCtx<'_>, op: &mut TextOp) -> crate::Result<()> {
    match op {
        // Inject: the policy lands in the RLS slot. The handler folds it into
        // the eligible rows before ranking, so `top_k` counts only rows the
        // policy admits.
        TextOp::Search {
            collection,
            rls_filters,
            ..
        }
        | TextOp::BM25ScoreScan {
            collection,
            rls_filters,
            ..
        }
        | TextOp::PhraseSearch {
            collection,
            rls_filters,
            ..
        }
        | TextOp::HybridSearch {
            collection,
            rls_filters,
            ..
        }
        | TextOp::HybridSearchTriple {
            collection,
            rls_filters,
            ..
        } => ctx.set_post_filters(collection, rls_filters),

        // Refuse: an index write carries the extracted text and a surrogate,
        // not the row body the policy names. Indexing a row the policy hides
        // makes it reachable by search, which is the disclosure the policy
        // exists to prevent, so a policy on the collection refuses the write.
        TextOp::FtsIndexDoc { collection, .. } | TextOp::FtsDeleteDoc { collection, .. } => ctx
            .refuse_if_write_policy(
                collection,
                "an index write carries extracted text and a surrogate rather than the row body \
                 the policy names, so no row image is available for it to be evaluated against",
            ),

        // No-op: the per-collection analyzer binding is configuration, not a
        // user row. A rebuild re-derives the index from rows already stored.
        TextOp::SetTextConfig { .. } | TextOp::RebuildIndex { .. } => Ok(()),
    }
}

#[cfg(test)]
#[path = "text_tests.rs"]
mod tests;
