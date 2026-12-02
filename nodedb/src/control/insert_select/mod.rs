// SPDX-License-Identifier: BUSL-1.1

pub(crate) mod copy_rows;
pub(crate) mod expand_staged;
pub(crate) mod stage_paged;

pub(crate) use expand_staged::resolve_and_emit_insert_select_ops;
pub(crate) use stage_paged::{can_stage_insert_select_dp, stage_insert_select_paged};
