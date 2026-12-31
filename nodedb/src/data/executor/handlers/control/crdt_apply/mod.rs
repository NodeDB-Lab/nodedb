// SPDX-License-Identifier: BUSL-1.1

//! CRDT delta-apply handler: validate + materialize an applied Loro delta,
//! for both the non-sync (SQL / native client) and sync (peer) paths.

mod disposition;
mod entry;
mod frontier;
mod gated;
mod gated_stage;
mod gated_target;
mod interval_only;
mod local;
mod params;
mod write_set;

pub(in crate::data::executor) use params::CrdtApplyParams;
pub(crate) use params::{CRDT_INTERVAL_ONLY_ROW_MISSING, CRDT_PENDING_DEPENDENCIES};
