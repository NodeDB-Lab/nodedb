// SPDX-License-Identifier: BUSL-1.1

pub mod expand_staged_update_from_join;
pub(crate) mod stage_paged;

pub(crate) use expand_staged_update_from_join::resolve_and_emit_update_from_join_ops;
pub(crate) use stage_paged::{can_stage_update_from_join_dp, stage_update_from_join_paged};
