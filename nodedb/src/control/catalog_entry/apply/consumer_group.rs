// SPDX-License-Identifier: BUSL-1.1

//! Apply consumer-group catalog entries to `SystemCatalog` redb.
//!
//! Writes only. The leader resolves the canonical stream name and reports a
//! duplicate before proposing, so apply carries no policy of its own.

use crate::control::security::catalog::{SystemCatalog, catalog_err};
use crate::event::cdc::consumer_group::ConsumerGroupDef;
use crate::types::DatabaseId;

/// Apply a `PutConsumerGroupIfAbsent` entry. An existing row is kept, so a
/// re-delivered entry cannot overwrite a group's owner or creation time.
pub fn put_if_absent(def: &ConsumerGroupDef, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog
        .put_consumer_group_if_absent(def)
        .map_err(|e| {
            catalog_err(
                &format!(
                    "put_consumer_group '{}' on stream '{}'",
                    def.name, def.stream_name
                ),
                e,
            )
        })
        .map(|_| ())
}

/// Apply a `DeleteConsumerGroup` entry. A missing row is not an error.
pub fn delete(
    database_id: u64,
    tenant_id: u64,
    stream_name: &str,
    name: &str,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog
        .delete_consumer_group(DatabaseId::new(database_id), tenant_id, stream_name, name)
        .map_err(|e| {
            catalog_err(
                &format!("delete_consumer_group '{name}' on stream '{stream_name}'"),
                e,
            )
        })
        .map(|_| ())
}

#[cfg(test)]
#[path = "consumer_group_tests.rs"]
mod tests;
