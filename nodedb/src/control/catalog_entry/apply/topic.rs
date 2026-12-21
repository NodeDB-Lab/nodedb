// SPDX-License-Identifier: BUSL-1.1

//! Apply durable-topic catalog entries to `SystemCatalog` redb.
//!
//! Writes only. The leader checks the topic name and the duplicate before
//! proposing, so apply runs the unvalidated catalog path: a rejection here
//! leaves followers without a topic the leader already accepted.

use crate::control::security::catalog::{SystemCatalog, catalog_err};
use crate::event::topic::TopicDef;
use crate::types::DatabaseId;

/// Apply a `CreateTopicIfAbsent` entry.
///
/// An existing definition is kept, so a re-delivered entry cannot rewind the
/// topic's durable sequence or LSN high-water marks.
pub fn create_if_absent(def: &TopicDef, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog
        .create_ep_topic_unchecked(def)
        .map_err(|e| catalog_err(&format!("create_ep_topic '{}'", def.name), e))
        .map(|_| ())
}

/// Apply a `DeleteTopicWithConsumerGroups` entry.
///
/// A missing topic is not an error: the entry is idempotent under replay.
pub fn delete_with_consumer_groups(
    database_id: u64,
    tenant_id: u64,
    name: &str,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog
        .delete_ep_topic_with_consumer_groups_unchecked(
            DatabaseId::new(database_id),
            tenant_id,
            name,
        )
        .map_err(|e| catalog_err(&format!("delete_ep_topic '{name}'"), e))
        .map(|_| ())
}

#[cfg(test)]
#[path = "topic_tests.rs"]
mod tests;
