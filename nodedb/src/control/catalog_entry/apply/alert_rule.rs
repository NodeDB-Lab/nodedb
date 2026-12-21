// SPDX-License-Identifier: BUSL-1.1

//! Apply alert rule catalog entries to `SystemCatalog` redb.
//!
//! Writes only. The leader parses the condition, the window, and the notify
//! targets, and checks the collection and the duplicate name before proposing.
//! A rejection here would leave followers without a row the leader accepted.

use crate::control::security::catalog::{SystemCatalog, catalog_err};
use crate::event::alert::types::AlertDef;

/// Apply a `PutAlertRule` entry. CREATE and ALTER both land here.
pub fn put(def: &AlertDef, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog
        .put_alert_rule(def)
        .map_err(|e| catalog_err(&format!("put_alert_rule '{}'", def.name), e))
}

/// Apply a `DeleteAlertRule` entry. A missing row is not an error: the entry
/// is idempotent under replay.
pub fn delete(
    database_id: u64,
    tenant_id: u64,
    name: &str,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog
        .delete_alert_rule(database_id, tenant_id, name)
        .map_err(|e| catalog_err(&format!("delete_alert_rule '{name}'"), e))
        .map(|_| ())
}

#[cfg(test)]
#[path = "alert_rule_tests.rs"]
mod tests;
