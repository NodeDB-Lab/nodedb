// SPDX-License-Identifier: BUSL-1.1

//! Plain columnar profile history purge.
//!
//! Every plain-columnar and spatial collection keeps row versions: a row an
//! overwrite or a delete ended records `sys_to`, the ending write's
//! ordinal. A purge at horizon `H` removes every version with
//! `sys_to <= H`: a later version or a delete replaced it at or below the
//! horizon, so no read at or above the horizon sees it. The newest version
//! at or below the horizon stays, so `AS OF` reads at or after the horizon
//! still resolve each key. A key whose last version ended at or below the
//! horizon loses its whole history, the bitemporal tombstone included.
//! Versions above the horizon are never touched.
//!
//! The bitemporal `audit_retain_ms` retention runs the same rule. Its
//! millisecond cutoff converts to the last ordinal of that millisecond
//! (`ms_to_ordinal_upper`), as the document and edge purges convert it.

use nodedb_types::{DatabaseId, TenantId};

use crate::data::executor::core_loop::CoreLoop;

impl CoreLoop {
    /// Remove every version of the columnar collection `collection` whose
    /// `sys_to` is at or below the ordinal `horizon`. Returns the number of
    /// rows purged. A collection with no engine on this core purges nothing.
    ///
    /// The purge reads and rewrites stamps only, never a segment. No WAL
    /// record is appended here: the caller owns the audit record that
    /// covers the batch.
    pub(in crate::data::executor) fn purge_columnar_versions_below(
        &mut self,
        database_id: DatabaseId,
        tid: TenantId,
        collection: &str,
        horizon: i64,
    ) -> usize {
        let key = (database_id, tid, collection.to_string());
        let Some(engine) = self.columnar_engines.get_mut(&key) else {
            return 0;
        };
        let purged = engine.purge_versions_below(horizon);
        if purged > 0 {
            self.checkpoint_coordinator.mark_dirty("columnar", purged);
            // The removed versions leave the collection's history charge.
            self.recharge_columnar_history(&key);
        }
        purged
    }

    /// The `audit_retain_ms` retention of a bitemporal plain-columnar
    /// collection: [`Self::purge_columnar_versions_below`] at the last
    /// ordinal of millisecond `cutoff_system_ms`. A collection that is not
    /// bitemporal has no audit retention and purges nothing here.
    pub(super) fn plain_columnar_purge(
        &mut self,
        database_id: DatabaseId,
        tid: TenantId,
        collection: &str,
        cutoff_system_ms: i64,
    ) -> usize {
        let key = (database_id, tid, collection.to_string());
        let bitemporal = self
            .columnar_engines
            .get(&key)
            .is_some_and(|engine| engine.schema().is_bitemporal());
        if !bitemporal {
            return 0;
        }
        self.purge_columnar_versions_below(
            database_id,
            tid,
            collection,
            nodedb_types::ms_to_ordinal_upper(cutoff_system_ms),
        )
    }
}

#[cfg(test)]
#[path = "columnar_plain_tests.rs"]
mod tests;
