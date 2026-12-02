// SPDX-License-Identifier: BUSL-1.1

//! Coordinator-mediated data-movement engine.
//!
//! `gather` provides the single fan-out/gather primitive over all Data-Plane
//! cores.  `resolve` provides the per-request plan resolver that materializes
//! catalog providers and resolves `Exchange` nodes before dispatch.
//! `streamable` provides the shared streaming-eligibility predicate used by the
//! lazy query sinks (pgwire fast path, native protocol, HTTP-NDJSON).

pub mod all_cores;
mod cluster_leaf;
pub mod core_outcome;
pub mod full_scan;
pub mod gather;
pub mod gather_outcome;
pub(crate) mod gather_spill;
pub mod owner_dispatch;
pub mod owning_core;
pub mod read_requester;
pub mod read_scope;
pub mod received;
pub mod resolve;
pub mod response;
pub mod streamable;

pub use all_cores::NodeLevelResult;
pub(crate) use all_cores::{
    capture_base_on_local_cores, execute_plan_all_local_cores, snapshot_tenant_on_local_cores,
};
pub use gather::finalize_aggregate;
pub(crate) use gather::gather_all_cores;
pub use gather_outcome::GatherOutcome;
pub(crate) use gather_spill::PlanSpillGuard;
pub use read_requester::ReadRequester;
pub use read_scope::ReadScope;
pub(crate) use received::execute_received_plan;
pub use resolve::{
    DistributedReadCapture, Resolved, resolve_and_materialize, resolve_exchange_in_plan,
};
