// SPDX-License-Identifier: BUSL-1.1

//! KV engine operation handlers for the Data Plane executor.

pub(in crate::data::executor) mod atomic;
mod atomic_spec;
pub(in crate::data::executor) mod batch;
pub(in crate::data::executor) mod batch_plan;
pub(in crate::data::executor) mod batch_put;
mod budget;
pub(in crate::data::executor) mod conflict_merge;
pub(in crate::data::executor) mod crud;
pub(crate) mod declared_body;
mod dispatch;
mod dispatch_atomic;
mod dispatch_scan;
mod dispatch_transfer;
mod due_expiries;
pub(in crate::data::executor) mod field;
pub(in crate::data::executor) mod index;
mod materialize_scan;
pub(in crate::data::executor) mod predicate;
pub(crate) mod raw_body;
pub(in crate::data::executor) mod resolve;
pub(in crate::data::executor) mod rls;
mod scan;
mod scan_read;
pub(in crate::data::executor) mod scan_versioned;
pub(in crate::data::executor) mod search_index;
pub(in crate::data::executor) mod search_remove;
pub(in crate::data::executor) mod sorted;
mod sorted_at;
pub(in crate::data::executor) mod sorted_index_compute;
mod sorted_txn;
pub(in crate::data::executor) mod transfer;
pub(in crate::data::executor) mod ttl;
pub(in crate::data::executor) mod unbound;

pub(in crate::data::executor) mod field_compute;
pub(in crate::data::executor) mod transfer_compute;

#[cfg(test)]
mod read_clock_tests;
#[cfg(test)]
mod ttl_resurrection_tests;

#[cfg(test)]
pub(in crate::data::executor) use scan::KvScanHandlerParams;

pub(in crate::data::executor) use budget::over_budget_refusal;
