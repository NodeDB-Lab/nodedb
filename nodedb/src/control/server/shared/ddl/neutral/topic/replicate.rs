// SPDX-License-Identifier: BUSL-1.1

//! Replicated writes for the durable-topic DDL handlers.
//!
//! Every mutation of `_system.topics_ep` proposes a `CatalogEntry`, so each
//! node writes the row and installs it in its own `EpTopicRegistry`. A topic
//! created on one node is publishable on all.

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::DdlError;
use super::super::replicate::propose_and_apply_async;

/// Propose removal of the topic row, its retained messages, and every attached
/// consumer group on every node.
///
/// The caller clears the durable offsets first: they live in a separate
/// database this entry cannot carry.
pub(super) async fn propose_delete(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
) -> Result<(), DdlError> {
    let database_id = database_id.as_u64();
    let entry = CatalogEntry::DeleteTopicWithConsumerGroups {
        database_id,
        tenant_id,
        name: name.to_string(),
        // Frozen by the proposer's stamp.
        target_hlc: nodedb_types::Hlc::ZERO,
    };
    propose_and_apply_async(state, &entry).await
}
