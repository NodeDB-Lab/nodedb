// SPDX-License-Identifier: BUSL-1.1

//! Request scope threaded through plan resolution and every gather it runs.

use crate::types::{DatabaseId, TenantId, TraceId, TxnId};

use super::read_requester::ReadRequester;

/// Who a distributed read runs for, and what it must observe.
#[derive(Debug, Clone, Copy)]
pub struct ReadScope<'r> {
    pub database_id: DatabaseId,
    pub tenant_id: TenantId,
    pub trace_id: TraceId,
    /// The session transaction the read runs in, for its staging overlay.
    /// `None` for autocommit and internal reads.
    pub txn_id: Option<TxnId>,
    /// Every leg observes all writes committed before the read began: the
    /// node serving each leg confirms the leg's group first (see
    /// `control::cluster::linearizable_read`).
    pub linearizable: bool,
    /// The requester's session state. A set-operation branch evaluates its
    /// Control-Plane computed columns against it. `None` for a read that
    /// runs for no requester, such as an internal read.
    pub requester: Option<&'r ReadRequester>,
    /// True when the resolved plan runs on this node so large `HashJoin`
    /// inputs can spill to `join-spill/coord-*.frames`. False when resolving a
    /// plan before shipping it to a remote node.
    pub allow_local_spill: bool,
}
