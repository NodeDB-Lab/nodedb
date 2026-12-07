// SPDX-License-Identifier: BUSL-1.1

//! Sync write dispatch: authorization, Raft proposal, and the two result
//! shapes (`Response` and raw payload bytes) the sync handlers consume.

pub mod admission_guard;
pub mod authorize;
#[cfg(test)]
mod durability_test_support;
pub mod outcome;
pub mod propose;
pub mod refuse;
pub mod response;
pub mod write;

pub(crate) use authorize::{
    apply_write_policy, authorize_and_dispatch, authorize_and_dispatch_with_auth,
};
pub use authorize::{authorize_sync_collection, authorize_sync_task};
pub use outcome::SyncDispatchOutcome;
pub(crate) use refuse::dispatch_sync_refusal;
pub(crate) use response::dispatch_trusted_internal_sync_response;
pub use response::noop_dispatch_error;
pub use write::dispatch_sync_bytes;
pub(crate) use write::dispatch_write_replicated;
