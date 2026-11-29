// SPDX-License-Identifier: BUSL-1.1

pub mod ack_registry;
pub mod apply;
pub(crate) mod catalog_register;
pub mod catchup;
pub mod gc_task;
pub mod inbound;
pub mod inbound_advisory;
pub mod inbound_batch;
pub mod inbound_propose;
pub mod lag_recovery;
pub mod op_log;
pub mod outbound;
pub mod raft_apply;
pub mod reject;
pub mod schema_registry;
pub mod scope;
pub mod snapshot_assembly;
pub mod snapshot_store;

pub use ack_registry::ArrayAckRegistry;
pub use apply::OriginApplyEngine;
pub use catchup::OriginCatchupServer;
pub use gc_task::spawn as spawn_gc_task;
pub use inbound::{InboundOutcome, OriginArrayInbound};
pub use lag_recovery::{ArrayLagRecovery, ArrayRecovery, LagCollection};
pub use op_log::OriginOpLog;
pub use outbound::{
    ArrayApplyObserver, ArrayDeliveryRegistry, ArrayFanout, MergerRegistry, MultiShardMerger,
    SubscriberMap, SubscriberStore,
};
pub use reject::build_reject;
pub use schema_registry::OriginSchemaRegistry;
pub use scope::{ArrayOpTarget, ArrayScopeKey, ArrayServerScope, ArraySnapshotHlcs};
pub use snapshot_store::OriginSnapshotStore;
