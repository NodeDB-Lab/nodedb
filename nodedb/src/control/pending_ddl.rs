// SPDX-License-Identifier: BUSL-1.1

//! Node-local table of in-flight `DdlPendingPropose` records.
//!
//! A record is inserted on `DdlPendingPropose` apply and removed on the
//! matching `DdlPendingFinalize` / `DdlPendingCancel` apply (see
//! `control::cluster::metadata_applier::pending_ddl`). Each apply writes its
//! `SystemCatalog` row first, and boot seeds this table from those rows.

use std::collections::HashMap;
use std::sync::Mutex;

use nodedb_cluster::PendingDdlObject;
use nodedb_types::Hlc;

/// One in-flight pending DDL propose.
#[derive(Debug, Clone)]
pub struct PendingDdlRecord {
    pub objects: Vec<PendingDdlObject>,
    pub proposed_at: Hlc,
}

/// Node-local table of pending DDL records, keyed by fencing token.
#[derive(Default)]
pub struct PendingDdlTable {
    records: Mutex<HashMap<u64, PendingDdlRecord>>,
}

impl PendingDdlTable {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert (or replace) the pending record for `token`.
    pub fn insert(&self, token: u64, objects: Vec<PendingDdlObject>, proposed_at: Hlc) {
        self.records
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(
                token,
                PendingDdlRecord {
                    objects,
                    proposed_at,
                },
            );
    }

    /// Clone the pending record for `token`, if any, without removing it.
    /// Finalize peeks via this before replaying host-side effects, so a
    /// mid-replay failure leaves the record in place for retry.
    pub fn get(&self, token: u64) -> Option<PendingDdlRecord> {
        self.records
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&token)
            .cloned()
    }

    /// Remove and return the pending record for `token`, if any.
    pub fn take(&self, token: u64) -> Option<PendingDdlRecord> {
        self.records
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&token)
    }

    /// Drop every record. A metadata snapshot install calls this before
    /// loading the persisted records.
    pub fn clear(&self) {
        self.records
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
    }

    /// True when a pending record exists for `token`.
    pub fn contains(&self, token: u64) -> bool {
        self.records
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains_key(&token)
    }
}

#[cfg(test)]
#[path = "pending_ddl_tests.rs"]
mod tests;
