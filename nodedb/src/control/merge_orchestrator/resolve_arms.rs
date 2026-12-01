// SPDX-License-Identifier: BUSL-1.1

//! Resolved MERGE arms returned by `MetaOp::ClassifyStagedWrite`
//! (`stage_direct: false`) for statement-time point-op expansion in
//! [`super::expand_staged_merge`].

/// The three resolved arms of a MERGE. `updates` / `deletes` carry the existing
/// target row's storage key (`doc_id`) and registered `surrogate`, plus the
/// arm's resolved body (post-image for updates, deleted pre-image for deletes).
/// `inserts` carry `(join_key, body)`.
///
/// An UPDATE arm carries the target row's PRE-image as a fourth element for
/// materialized-sum delta resolution. `ordinals` holds each arm row's place in
/// the join's output order (`RETURNING` order).
#[derive(Default)]
pub(crate) struct ResolvedMergeArms {
    pub(crate) updates: Vec<crate::query::ResolvedUpdateRowWire>,
    pub(crate) deletes: Vec<(String, Option<u32>, Vec<u8>)>,
    pub(crate) inserts: Vec<(String, Vec<u8>)>,
    pub(crate) ordinals: MergeArmOrdinals,
}

/// Each arm row's place in a MERGE join's output order, one per row of the
/// arm, in the arm's order.
#[derive(Default)]
pub(crate) struct MergeArmOrdinals {
    pub(crate) updates: Vec<u64>,
    pub(crate) deletes: Vec<u64>,
    pub(crate) inserts: Vec<u64>,
}
