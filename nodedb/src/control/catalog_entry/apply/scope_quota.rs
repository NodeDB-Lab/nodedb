// SPDX-License-Identifier: BUSL-1.1

//! Apply per-scope token quota catalog entries to `SystemCatalog` redb.
//!
//! Writes only. The leader parses the enforcement mode and range-checks the
//! warning threshold before proposing, so apply carries no policy: a
//! rejection here would leave followers without a row the leader accepted.

use crate::control::security::catalog::auth_types::StoredScopeQuota;
use crate::control::security::catalog::{SystemCatalog, catalog_err};

/// Apply a `PutScopeQuota` entry.
pub fn put(stored: &StoredScopeQuota, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog
        .put_scope_quota(stored)
        .map_err(|e| catalog_err(&format!("put_scope_quota '{}'", stored.scope_name), e))
}

/// Apply a `DeleteScopeQuota` entry. A missing row is not an error: the
/// entry is idempotent under replay.
pub fn delete(scope_name: &str, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog
        .delete_scope_quota(scope_name)
        .map_err(|e| catalog_err(&format!("delete_scope_quota '{scope_name}'"), e))
        .map(|_| ())
}

#[cfg(test)]
#[path = "scope_quota_tests.rs"]
mod tests;
