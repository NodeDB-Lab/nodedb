// SPDX-License-Identifier: BUSL-1.1

//! RLS resolution for relational query operations.

use nodedb_physical::physical_plan::{ExchangeOp, QueryOp};

use super::context::RlsCtx;
use super::plan::walk;

/// Exhaustive over [`QueryOp`] so a new relational operation forces a decision
/// about both halves: where its rows come from, and which sub-plans it holds.
pub(super) fn inject_query(ctx: &RlsCtx<'_>, op: &mut QueryOp) -> crate::Result<()> {
    match op {
        // Recurse: the coordinator wraps any sharded real-collection scan in an
        // Exchange before this pass runs, so the inner scan gets its filter
        // through the child.
        QueryOp::Exchange(ExchangeOp { child, .. }) | QueryOp::UnbudgetedScan(child) => {
            walk(ctx, child)
        }

        // Recurse: the post-processor wraps a subquery body — typically a
        // sharded scan under `Exchange{Gather}` — whose rows are the ones the
        // policy restricts.
        QueryOp::PostProcess { input, .. } => walk(ctx, input),

        // Recurse: every set-operation branch is its own body whose rows the
        // policy restricts.
        QueryOp::SetOp { inputs, .. } => inputs.iter_mut().try_for_each(|input| walk(ctx, input)),

        // Inject or recurse: a catalog aggregate (`input: Some`) sources rows
        // from the embedded sub-plan, so the policy belongs in that input
        // rather than in the aggregate's own filters. A per-shard
        // aggregate (`input: None`) scans the named collection and stores the
        // policy in `rls_filters`, keeping it separate from user WHERE `filters`.
        QueryOp::Aggregate {
            collection,
            input,
            rls_filters,
            ..
        }
        | QueryOp::PartialAggregateState {
            collection,
            input,
            rls_filters,
            ..
        } => match input {
            Some(child) => walk(ctx, child),
            None => ctx.set_post_filters(collection, rls_filters),
        },

        // Inject: the map-side producer scans the named collection directly,
        // so the policy goes into `rls_filters` for fail-closed evaluation
        // before user `filters`.
        QueryOp::PartialAggregate {
            collection,
            rls_filters,
            ..
        } => ctx.set_post_filters(collection, rls_filters),

        // Inject: facet counts are computed over the filtered row set, so
        // placing the policy in `rls_filters` evaluates it fail-closed before
        // user `filters`.
        QueryOp::FacetCounts {
            collection,
            rls_filters,
            ..
        } => ctx.set_post_filters(collection, rls_filters),

        // Inject: the fixed-point iteration evaluates `rls_filters` fail-closed
        // before `base_filters` and before every `recursive_filters` round.
        QueryOp::RecursiveScan {
            collection,
            rls_filters,
            ..
        } => ctx.set_post_filters(collection, rls_filters),

        // Inject and recurse per side, wherever that side's rows come from.
        // A `Some` input is the actual source and receives the policy by
        // recursion; a `None` side is scanned locally by the handler, which
        // applies the per-side slot before building or probing, so an excluded
        // row neither matches a partner nor produces a null-extended outer
        // row. The inline bitmap sub-plans are full plans of their own and are
        // walked like any other child — the redaction pass walks them too.
        QueryOp::HashJoin {
            left_collection,
            right_collection,
            left_input,
            right_input,
            left_bitmap,
            right_bitmap,
            left_rls_filters,
            right_rls_filters,
            ..
        } => {
            match left_input {
                Some(child) => walk(ctx, child)?,
                None => ctx.set_post_filters(left_collection, left_rls_filters)?,
            }
            match right_input {
                Some(child) => walk(ctx, child)?,
                None => ctx.set_post_filters(right_collection, right_rls_filters)?,
            }
            for bitmap in [left_bitmap, right_bitmap].into_iter().flatten() {
                walk(ctx, bitmap)?;
            }
            Ok(())
        }

        // Inject: planning sets neither variant's resolved input. The
        // coordinator sets one inside a transaction, after this pass, and
        // moves the side's policy onto it. Both slots are populated here.
        QueryOp::NestedLoopJoin {
            left_collection,
            right_collection,
            left_rls_filters,
            right_rls_filters,
            ..
        }
        | QueryOp::SortMergeJoin {
            left_collection,
            right_collection,
            left_rls_filters,
            right_rls_filters,
            ..
        } => {
            ctx.set_post_filters(left_collection, left_rls_filters)?;
            ctx.set_post_filters(right_collection, right_rls_filters)
        }

        // Recurse and inject: `outer_plan` is a fully-formed plan producing the
        // driving rows, while `inner_collection` is scanned per outer row, so
        // the inner policy goes into `inner_rls_filters` for fail-closed
        // evaluation before `inner_filters`. Each ON subquery plan reads its
        // own rows, so the policy reaches it too.
        QueryOp::LateralTopK {
            outer_plan,
            inner_collection,
            inner_rls_filters,
            on_subqueries,
            ..
        }
        | QueryOp::LateralLoop {
            outer_plan,
            inner_collection,
            inner_rls_filters,
            on_subqueries,
            ..
        } => {
            walk(ctx, outer_plan)?;
            for on in on_subqueries.iter_mut() {
                walk(ctx, &mut on.plan)?;
            }
            ctx.set_post_filters(inner_collection, inner_rls_filters)
        }

        // A named provider is a relation the coordinator materializes: a
        // catalog table or a continuous aggregate. A read policy keyed on its
        // name goes into `rls_filters` (evaluated fail-closed before user
        // `filters`). A catalog table carries no policy, so this is a no-op
        // there.
        QueryOp::ProviderScan {
            provider: Some(name),
            rls_filters,
            ..
        } => ctx.set_post_filters(
            &nodedb_types::QualifiedCollection::new(ctx.database_id, name),
            rls_filters,
        ),
        // No-op: a constant SELECT names no relation a policy could be keyed
        // on.
        QueryOp::ProviderScan { provider: None, .. } => Ok(()),

        // No-op: pure expression evaluation over its own anchor and step
        // expressions; it reads no stored rows and names no collection.
        QueryOp::RecursiveValue { .. } => Ok(()),

        // No-op: the shuffle consumers merge partial state staged on this node
        // by producer plans, each of which went through this pass on the
        // Control Plane that dispatched it. The staged frame files name no
        // collection to key a second check on.
        QueryOp::ShuffleAggregateConsume { .. } | QueryOp::ShuffleJoinConsume { .. } => Ok(()),
    }
}

#[cfg(test)]
#[path = "query_tests.rs"]
mod tests;
