// SPDX-License-Identifier: BUSL-1.1

//! Permission-tree resolution for full-text-search operations.

use nodedb_physical::physical_plan::TextOp;

use super::context::{PermCtx, PermTreeLevel};

/// Exhaustive over [`TextOp`] so a new text operation forces a decision
/// between filtering, refusing, and no-op.
pub(super) fn apply_text(ctx: &PermCtx<'_>, op: &mut TextOp) -> crate::Result<()> {
    match op {
        // Filter: the subtree lands in the post-score / post-fusion slot the
        // handler applies to every row before returning it. A ranked result
        // may hold fewer than `top_k` rows, which is the intended effect.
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
        } => ctx.filter_into(collection, PermTreeLevel::Read, rls_filters),

        // Filter (write level, blanket): indexing a document names the row it
        // indexes, so there is no predicate to narrow.
        TextOp::FtsIndexDoc { collection, .. } => ctx.authorize(collection, PermTreeLevel::Write),

        // Filter (delete level, blanket): removing a document from the index
        // removes the row's searchable presence.
        TextOp::FtsDeleteDoc { collection, .. } => ctx.authorize(collection, PermTreeLevel::Delete),

        // No-op: per-collection analyzer configuration and an index rebuild
        // are DDL over the index, not operations on rows.
        TextOp::SetTextConfig { .. } | TextOp::RebuildIndex { .. } => Ok(()),
    }
}

#[cfg(test)]
#[path = "text_tests.rs"]
mod tests;
