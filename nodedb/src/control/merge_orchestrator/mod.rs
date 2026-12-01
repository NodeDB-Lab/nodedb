// SPDX-License-Identifier: BUSL-1.1

pub mod expand_staged_merge;
pub mod resolve_arms;
pub(crate) mod stage_paged;

pub(crate) use expand_staged_merge::resolve_and_emit_merge_ops;
pub(crate) use stage_paged::{can_stage_merge_dp, stage_merge_paged};
