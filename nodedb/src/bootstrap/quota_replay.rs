// SPDX-License-Identifier: BUSL-1.1

//! Boot-time replay of persisted quota records into live enforcement.
//!
//! Quota rows are durable catalog state, but the components that enforce
//! them — the admission registry, the memory governor, the maintenance CPU
//! budget — are rebuilt empty on every start. Without this pass a restarted
//! node reports caps through `SHOW QUOTA` that nothing applies, until an
//! operator re-runs the DDL. Replay pushes every row back through the same
//! install path the DDL apply uses.

use std::sync::Arc;

use nodedb_mem::EngineId;
use nodedb_types::{CollectionType, DocumentMode, QuotaRecord};
use tracing::{error, info, warn};

use crate::control::catalog_entry::post_apply::quota;
use crate::control::security::catalog::StoredCollection;
use crate::control::state::SharedState;
use crate::diag::{DATABASE_SCOPE, TENANT_SCOPE};

/// Resolve the document memory engine attributed to a catalog collection.
pub fn document_engine_for_collection(coll: &StoredCollection) -> EngineId {
    match &coll.collection_type {
        CollectionType::Document(DocumentMode::Strict(_)) => EngineId::DocumentStrict,
        _ => EngineId::DocumentSchemaless,
    }
}

/// Install every persisted quota record into live enforcement.
///
/// Never fails the boot: a row that cannot be applied is logged and skipped.
pub fn replay_quotas(shared: &Arc<SharedState>) {
    let catalog = shared.credentials.catalog();

    let mut databases = 0usize;
    let mut skipped = 0usize;
    match catalog.list_database_quotas_lossy() {
        Ok((rows, bad_keys)) => {
            for key in bad_keys {
                warn!(database = key, "quota row skipped: value did not decode");
                crate::diag::quota_row_undecodable(DATABASE_SCOPE, key, None);
                skipped += 1;
            }
            for (db_id, record) in rows {
                if !usable(&record, DATABASE_SCOPE, db_id.as_u64(), None) {
                    skipped += 1;
                    continue;
                }
                quota::put_database(db_id, &record, shared);
                databases += 1;
            }
        }
        Err(e) => {
            error!(error = %e, "database quota replay skipped: catalog read failed");
            crate::diag::quota_scope_replay_aborted(&e, DATABASE_SCOPE);
        }
    }

    let mut tenants = 0usize;
    match catalog.list_all_tenant_quotas_lossy() {
        Ok((rows, bad_keys)) => {
            for (db, tenant) in bad_keys {
                warn!(
                    database = db,
                    tenant, "quota row skipped: value did not decode"
                );
                crate::diag::quota_row_undecodable(TENANT_SCOPE, db, Some(tenant));
                skipped += 1;
            }
            for (db_id, tenant_id, record) in rows {
                if !usable(
                    &record,
                    TENANT_SCOPE,
                    db_id.as_u64(),
                    Some(tenant_id.as_u64()),
                ) {
                    skipped += 1;
                    continue;
                }
                quota::put_tenant(db_id, tenant_id, &record, shared);
                tenants += 1;
            }
        }
        Err(e) => {
            error!(error = %e, "tenant quota replay skipped: catalog read failed");
            crate::diag::quota_scope_replay_aborted(&e, TENANT_SCOPE);
        }
    }

    info!(
        databases,
        tenants, skipped, "quota replay installed persisted caps"
    );
}

/// Report whether a record holds its invariants, recording the scope if not.
fn usable(
    record: &QuotaRecord,
    scope: &'static str,
    database_id: u64,
    tenant_id: Option<u64>,
) -> bool {
    match record.validate() {
        Ok(()) => true,
        Err(e) => {
            warn!(
                scope,
                database_id,
                tenant_id = ?tenant_id,
                error = %e,
                "quota row skipped: invalid record"
            );
            crate::diag::quota_row_invalid(&e, scope, database_id, tenant_id);
            false
        }
    }
}

#[cfg(test)]
#[path = "quota_replay_tests.rs"]
mod tests;
