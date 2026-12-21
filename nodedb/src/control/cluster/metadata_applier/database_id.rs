// SPDX-License-Identifier: BUSL-1.1

//! `DatabaseIdReserve` host-side effect.

use tracing::debug;

use super::types::MetadataCommitApplier;

impl MetadataCommitApplier {
    /// Carve the next database id at `raft_index` and persist the new hwm
    /// with the index before the watermark advances.
    ///
    /// Every node runs this in log order against the same hwm and the
    /// entry's id space, so every node issues the same id. A persist error
    /// returns `Err`: the watermark stays on this entry and Raft re-delivers it.
    pub(super) fn apply_database_id_reserve(
        &self,
        node_id: u64,
        request_id: u64,
        id_space: u64,
        raft_index: u64,
    ) -> Result<(), crate::Error> {
        let shared = self.shared_state()?;
        let registry = &shared.database_registry;
        let Some(id) =
            registry.reserve_at_index(raft_index, id_space, self.credentials.catalog())?
        else {
            debug!(raft_index, "database_id_reserve: already folded into hwm");
            return Ok(());
        };
        if node_id == shared.node_id {
            registry.complete_request(request_id, id);
        }
        debug!(
            node_id,
            request_id,
            raft_index,
            database_id = id.as_u64(),
            "database id reserved via raft"
        );
        Ok(())
    }
}

#[cfg(test)]
#[path = "database_id_tests.rs"]
mod tests;
