// SPDX-License-Identifier: BUSL-1.1

//! Apply retention policy catalog entries to `SystemCatalog` redb.
//!
//! Writes only. The leader parses the policy body and checks the collection,
//! the duplicate name, and the per-collection uniqueness before proposing, so
//! apply carries no policy: a rejection here would leave followers without a
//! row the leader accepted.

use crate::control::security::catalog::{SystemCatalog, catalog_err};
use crate::engine::timeseries::retention_policy::RetentionPolicyDef;

/// Apply a `PutRetentionPolicy` entry. CREATE and ALTER both land here.
pub fn put(def: &RetentionPolicyDef, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog
        .put_retention_policy(def)
        .map_err(|e| catalog_err(&format!("put_retention_policy '{}'", def.name), e))
}

/// Apply a `DeleteRetentionPolicy` entry. A missing row is not an error: the
/// entry is idempotent under replay.
pub fn delete(
    database_id: u64,
    tenant_id: u64,
    name: &str,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog
        .delete_retention_policy(database_id, tenant_id, name)
        .map_err(|e| catalog_err(&format!("delete_retention_policy '{name}'"), e))
        .map(|_| ())
}

#[cfg(test)]
#[path = "retention_policy_tests.rs"]
mod tests;
