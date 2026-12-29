// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `DROP CONSUMER GROUP` DDL handler.
//!
//! The removal is replicated: the row, the `GroupRegistry` entry, and the
//! node-local committed offsets are dropped on every node. The registry is the
//! existence authority, and it is rebuilt from the catalog at boot.
//!
//! Syntax: `DROP CONSUMER GROUP <name> ON <stream>`

use crate::control::catalog_entry::incarnation::RowKey;
use crate::control::catalog_overlay::exists_in_block;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{require_tenant_admin, status};
use super::identity::canonical_stream_name;

/// Handle `DROP CONSUMER GROUP [IF EXISTS] <name> ON <stream>` using the
/// already-parsed identifiers.
pub async fn drop_consumer_group(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    group_name: &str,
    requested_stream: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "drop consumer groups")?;

    let tenant_id = identity.tenant_id.as_u64();
    let mut stream_name = canonical_stream_name(state, database_id, tenant_id, requested_stream);
    let topic_lock = stream_name.strip_prefix("topic:").map(|topic| {
        state
            .ep_topic_registry
            .lifecycle_lock(database_id, tenant_id, topic)
    });
    let _topic_guard = match topic_lock {
        Some(lock) => Some(lock.lock_owned().await),
        None => None,
    };
    stream_name = canonical_stream_name(state, database_id, tenant_id, requested_stream);
    let lifecycle_lock =
        state
            .group_registry
            .lifecycle_lock(database_id, tenant_id, &stream_name, group_name);
    let _group_guard = lifecycle_lock.lock().await;

    if !exists_in_block(
        &RowKey::ConsumerGroup(database_id.as_u64(), tenant_id, &stream_name, group_name),
        state
            .group_registry
            .get(database_id, tenant_id, &stream_name, group_name)
            .is_some(),
    ) {
        return Err(DdlError::new(
            "42704",
            format!("consumer group '{group_name}' does not exist on stream '{stream_name}'"),
        ));
    }

    // The entry carries the registry teardown and the committed-offset delete
    // to every node; the offset store is node-local and no entry can hold it.
    super::replicate::propose_delete(state, database_id, tenant_id, &stream_name, group_name)
        .await?;

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("DROP CONSUMER GROUP {group_name} ON {stream_name}"),
    );

    Ok(status("DROP CONSUMER GROUP"))
}
