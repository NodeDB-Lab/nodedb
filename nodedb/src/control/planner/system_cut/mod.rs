// SPDX-License-Identifier: BUSL-1.1

//! The per-statement system-time cut: every `AS OF SYSTEM TIME` of a
//! statement pinned to one ordinal under one read cut.

pub mod pin;
pub mod sites;

pub use pin::{
    CutPinning, holds_unpinned_cut, pin_plan_txn_snapshot, pin_single_plan_cuts,
    pin_statement_cuts, pin_txn_snapshot, plan_holds_unpinned_cut,
};
pub use sites::{for_each_cut_site, for_each_cut_site_ref, plan_scopes};
