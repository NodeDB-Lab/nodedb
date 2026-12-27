// SPDX-License-Identifier: BUSL-1.1

//! Procedure post-apply side effects: the block-cache invalidation of a
//! function, and the message to the connected Lite sessions.

use std::sync::Arc;

use crate::control::security::catalog::procedure_types::StoredProcedure;
use crate::control::server::sync::definition_message::{
    DefinitionKind, send_delete, send_procedure,
};
use crate::control::state::SharedState;

pub fn put(proc: StoredProcedure, shared: Arc<SharedState>) {
    shared.block_cache.clear();
    super::owner::install_from_parent(
        "procedure",
        proc.database_id.as_u64(),
        proc.tenant_id,
        &proc.name,
        &proc.owner,
        &shared,
    );
    send_procedure(&shared, &proc);
}

pub fn delete(
    database_id: crate::types::DatabaseId,
    tenant_id: u64,
    name: String,
    shared: Arc<SharedState>,
) {
    shared.block_cache.clear();
    shared.permissions.install_replicated_remove_owner(
        "procedure",
        database_id.as_u64(),
        tenant_id,
        &name,
    );
    send_delete(
        &shared,
        DefinitionKind::Procedure,
        database_id,
        tenant_id,
        &name,
    );
}
