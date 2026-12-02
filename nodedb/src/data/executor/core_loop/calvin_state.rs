// SPDX-License-Identifier: BUSL-1.1

//! The Calvin transaction state a core holds.

use std::collections::HashMap;
use std::path::PathBuf;

use super::commit_pending::PendingCommit;
use crate::data::executor::handlers::control::calvin_reply::CalvinStaging;
use crate::data::executor::handlers::join::SpillPartitionWriter;
use crate::data::executor::handlers::spill::SpillLease;
use crate::types::TenantId;

/// In-progress streamed Calvin staging session across `CalvinStagePart` calls
/// before `CalvinStageFinish` finalizes and publishes `PendingCommit`.
pub(in crate::data::executor) struct CalvinStageSession {
    pub tenant_id: TenantId,
    pub epoch_system_ms: i64,
    pub staging: CalvinStaging,
    pub plans_writer: Option<SpillPartitionWriter>,
    pub plans_path: PathBuf,
    pub spilled_any: bool,
    pub plans_lease: SpillLease,
}

/// Staged Calvin transactions this core holds.
pub(in crate::data::executor) struct CalvinCoreState {
    /// Staged Calvin transactions awaiting the global verdict, keyed by
    /// `(epoch, position, vshard)`. `CalvinExecuteStatic` validates a
    /// transaction, stages its plans into the synthetic overlay, and inserts
    /// its entry here without mutating base. The install of the slice's
    /// stamped redo entry consumes the entry, and `CalvinDrop` discards it.
    /// Nothing staged here is observable in the base engines until the
    /// install.
    ///
    /// The vShard is part of the key because vShards round-robin onto cores.
    /// Several vShard slices of one multi-participant transaction share the
    /// same `(epoch, position)` and can land on the same core. Each slice
    /// stages and installs on its own.
    pub(in crate::data::executor) commit_pending: HashMap<(u64, u32, u32), PendingCommit>,
    /// Active part-streaming stage sessions before `CalvinStageFinish`.
    pub(in crate::data::executor) stage_sessions: HashMap<(u64, u32, u32), CalvinStageSession>,
}

impl CalvinCoreState {
    pub(in crate::data::executor) fn new() -> Self {
        Self {
            commit_pending: HashMap::new(),
            stage_sessions: HashMap::new(),
        }
    }
}
