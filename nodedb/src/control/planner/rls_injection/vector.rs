// SPDX-License-Identifier: BUSL-1.1

//! RLS resolution for vector-engine operations.

use nodedb_physical::physical_plan::VectorOp;

use super::context::RlsCtx;
use super::plan::walk;

/// Exhaustive over [`VectorOp`] so a new vector operation forces a decision
/// between injecting, refusing, and no-op.
pub(super) fn inject_vector(ctx: &RlsCtx<'_>, op: &mut VectorOp) -> crate::Result<()> {
    match op {
        // Inject, then recurse: the policy lands in the post-candidate slot the
        // handler applies after HNSW returns candidates, and the prefilter
        // sub-plan is a full plan in its own right whose rows must be resolved
        // too — the redaction pass walks the same child for the same reason.
        VectorOp::Search {
            collection,
            rls_filters,
            inline_prefilter_plan,
            ..
        } => {
            ctx.set_post_filters(collection, rls_filters)?;
            match inline_prefilter_plan {
                Some(child) => walk(ctx, child),
                None => Ok(()),
            }
        }

        // Inject: the fused per-field results are filtered post-candidate.
        VectorOp::MultiSearch {
            collection,
            rls_filters,
            ..
        } => ctx.set_post_filters(collection, rls_filters),

        // Inject: the sparse hits carry their bodies while a filter applies,
        // and the policy gates candidates strictly before `filters`.
        VectorOp::SparseSearch {
            collection,
            rls_filters,
            ..
        } => ctx.set_post_filters(collection, rls_filters),

        // Refuse: the search returns scored document identities with no
        // filter slot, so the rows a policy hides will still be ranked.
        VectorOp::MultiVectorScoreSearch { collection, .. } => ctx.refuse_if_policy(
            collection,
            "the search returns scored document identities through a response shape that carries \
             no row filter",
        ),

        // Refuse: index statistics count the indexed rows, including the ones
        // the policy hides, and a statistics payload carries no row to filter.
        VectorOp::QueryStats { collection, .. } => ctx.refuse_if_policy(
            collection,
            "index statistics are counts over the indexed rows, which the row filter cannot be \
             evaluated against",
        ),

        // Admit: a vector-primary collection stores the row here and nowhere
        // else — no companion document write will gate it — and this op
        // carries `payload`, the MessagePack image of every non-vector column
        // the statement supplied, so the policy decides that image directly.
        //
        // The image holds what the STATEMENT wrote, not the collection's
        // declared columns: an INSERT that omits the governed column leaves the
        // predicate nothing to test, and the write fails closed. That is the
        // safe direction, and the same one a document insert missing the
        // governed column takes — but worth stating here, because only the
        // fields listed in `payload_indexes` are queryable afterwards, which
        // makes it easy to treat every other column as if it did not travel
        // with the write. It does, and the policy decides it.
        //
        // `payload` is a zerompk `HashMap<String, Value>`, whose values are
        // TAGGED, so it goes through the transcoding admission rather than the
        // raw-image one — see [`RlsCtx::admit_write_value_map_image`].
        VectorOp::DirectInsert {
            collection,
            payload,
            rls_filters,
            ..
        }
        | VectorOp::DirectInsertIfAbsent {
            collection,
            payload,
            rls_filters,
            ..
        } => {
            ctx.admit_write_value_map_image(collection, payload)?;
            // The read filter is independent of that write admission. A
            // `RETURNING` clause on this op ships the stored row back, and that
            // output is a read, so a row a read-only policy hides must not
            // become visible only because the statement wrote it. A collection
            // can carry a `FOR SELECT` policy and no write policy at all, in
            // which case the write is unrestricted and only the returned row
            // set shrinks.
            ctx.set_post_filters(collection, rls_filters)
        }

        // Admit the proposed image here; a conflict patch produces its merged
        // image on the Data Plane, so the predicate ships for that path.
        VectorOp::DirectUpsert {
            collection,
            payload,
            rls_filters,
            on_conflict_updates,
            rls_write_check,
            ..
        } => {
            ctx.admit_write_value_map_image(collection, payload)?;
            if on_conflict_updates.is_empty() {
                *rls_write_check = nodedb_types::RlsWriteCheck::decided_earlier_in_request();
            } else {
                ctx.set_write_check(collection, rls_write_check)?;
            }
            ctx.set_post_filters(collection, rls_filters)
        }

        // Admit each row's proposed image, as a point write of the page's
        // intent admits it. A conflict patch produces its merged image on
        // the Data Plane, so the predicate ships for that path.
        VectorOp::DirectBatchWrite {
            collection,
            rows,
            rls_filters,
            on_conflict_updates,
            rls_write_check,
            ..
        } => {
            for row in rows.iter() {
                ctx.admit_write_value_map_image(collection, &row.payload)?;
            }
            if on_conflict_updates.is_empty() {
                *rls_write_check = nodedb_types::RlsWriteCheck::decided_earlier_in_request();
            } else {
                ctx.set_write_check(collection, rls_write_check)?;
            }
            ctx.set_post_filters(collection, rls_filters)
        }

        // Ship the predicate and gate `RETURNING` as a read: the removed row
        // or the patched post-image exists only where it is persisted, and
        // the rows the clause hands back are bounded by the same read policy a
        // `SELECT` by this principal is. Mirrors `KvOp::{Delete,
        // PredicateUpdate}`.
        VectorOp::DirectDelete {
            collection,
            rls_write_check,
            rls_filters,
            ..
        }
        | VectorOp::DirectUpdate {
            collection,
            rls_write_check,
            rls_filters,
            ..
        } => {
            ctx.set_write_check(collection, rls_write_check)?;
            ctx.set_post_filters(collection, rls_filters)
        }

        // Refuse: these carry an embedding, a surrogate, or an opaque document
        // id — never the row body a policy predicate names — so no image is
        // available for the write policy to be evaluated against. A vector
        // entry is a claim about a row, and admitting it unchecked will let an
        // identity the policy restricts make a hidden row reachable by search.
        //
        // `Insert` is also reachable from the document insert path, where the
        // full row is decided by the document write gate before this op is
        // dispatched; refusing here bounds the case where such a plan arrives
        // on its own, with no row body to decide.
        VectorOp::Insert { collection, .. }
        | VectorOp::BatchInsert { collection, .. }
        | VectorOp::Delete { collection, .. }
        | VectorOp::DeleteBySurrogate { collection, .. }
        | VectorOp::SparseInsert { collection, .. }
        | VectorOp::SparseDelete { collection, .. }
        | VectorOp::MultiVectorInsert { collection, .. }
        | VectorOp::MultiVectorDelete { collection, .. } => ctx.refuse_if_write_policy(
            collection,
            "a vector write carries an embedding and a surrogate rather than the row body the \
             policy names, so no row image is available for it to be evaluated against",
        ),

        // Refuse: removes every row without reading one, so no image
        // exists to evaluate against. Mirrors `KvOp::Truncate`.
        VectorOp::DirectTruncate { collection, .. } => ctx.refuse_if_write_policy(
            collection,
            "a truncate removes every row without reading one, so no row image is available",
        ),

        // No-op: already decided by the resolve pass; re-injecting will
        // replace a verdict with a predicate no applying node can decide.
        VectorOp::ResolvedDirectWrite { .. } => Ok(()),

        // Recurse: the wrapped op is the intercepted write verbatim.
        VectorOp::ResolveDirectWrite(inner) => inject_vector(ctx, inner),

        // No-op: index parameters and index maintenance write no user row.
        VectorOp::SetParams { .. }
        | VectorOp::DropIndex { .. }
        | VectorOp::Seal { .. }
        | VectorOp::CompactIndex { .. }
        | VectorOp::Rebuild { .. } => Ok(()),
    }
}

#[cfg(test)]
#[path = "vector_tests.rs"]
mod tests;
