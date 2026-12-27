// SPDX-License-Identifier: BUSL-1.1

//! Function post-apply side effects: clear the parsed block cache so the next
//! call re-parses the new body, and tell the connected Lite sessions.

use crate::control::security::catalog::function_types::StoredFunction;
use crate::control::server::sync::definition_message::{
    DefinitionKind, send_delete, send_function,
};
use crate::control::state::SharedState;

pub fn put(func: StoredFunction, shared: &SharedState) {
    // The block cache is keyed by body-SQL hash, not (tenant,
    // name), so point invalidation isn't possible. Clearing the
    // whole cache mirrors PostgreSQL's "any DDL invalidates
    // prepared plans" behavior — cache is small, reparse is cheap.
    shared.block_cache.clear();
    super::owner::install_from_parent(
        "function",
        func.database_id.as_u64(),
        func.tenant_id,
        &func.name,
        &func.owner,
        shared,
    );
    send_function(shared, &func);
}

pub fn delete(
    database_id: crate::types::DatabaseId,
    tenant_id: u64,
    name: String,
    shared: &SharedState,
) {
    shared.block_cache.clear();
    shared.permissions.install_replicated_remove_owner(
        "function",
        database_id.as_u64(),
        tenant_id,
        &name,
    );
    send_delete(
        shared,
        DefinitionKind::Function,
        database_id,
        tenant_id,
        &name,
    );
}

#[cfg(test)]
#[path = "function_tests.rs"]
mod tests;
