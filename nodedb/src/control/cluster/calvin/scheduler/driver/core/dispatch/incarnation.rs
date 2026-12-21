// SPDX-License-Identifier: BUSL-1.1

//! The incarnation check a Calvin transaction passes when the leader stages
//! it.
//!
//! The coordinator stamps the incarnation of every collection the transaction
//! names. The leader checks all of them, not only its own slice's, against
//! its committed catalog under the collections' gates, held shared until the
//! transaction leaves `pending`. A mismatch makes the leader's vote an abort,
//! and the sequencer's global verdict then aborts every participant alike: no
//! part of the transaction applies.
//!
//! A halt releases every gate, so a purge never waits on a halted
//! scheduler. A txn whose gates a halt released checks again, and takes them
//! back, before it proposes its redo.

use std::collections::BTreeSet;

use nodedb_cluster::calvin::types::{IncarnationKind, TxClass};
use nodedb_types::{CollectionKey, Hlc};
use tracing::error;

use super::super::scheduler::Scheduler;
use crate::control::array_catalog::named_incarnation::{
    array_gate_key, array_holds_incarnation, read_mirror,
};
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::control::write_gate::{self, GateKey, SharedGate};

impl Scheduler {
    /// Hold the gate of every collection and array `tx_class` names, and
    /// report whether one no longer holds its planned incarnation on this
    /// replica. A collection holds its collection gate. An array holds its
    /// own incarnation's gate, never a same-name collection's.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn check_incarnations(
        &self,
        tx_class: &TxClass,
    ) -> (bool, Vec<SharedGate>) {
        let tenant_id = tx_class.tenant_id.as_u64();
        let database_id = tx_class.database_id;
        let mirror = read_mirror(&self.shared.array_catalog);
        let mut superseded = false;
        let mut keys: BTreeSet<GateKey> = BTreeSet::new();
        for named in &tx_class.incarnations {
            match named.kind {
                IncarnationKind::Collection => {
                    match CollectionKey::from_qualified_str(database_id, &named.collection) {
                        Ok(key) => {
                            keys.insert(GateKey::Collection {
                                database_id: key.database_id().as_u64(),
                                tenant_id,
                                name: key.name().to_string(),
                            });
                        }
                        Err(e) => {
                            self.vote_abort_on_bad_name(&named.collection, &e);
                            superseded = true;
                        }
                    }
                }
                IncarnationKind::Array => match array_gate_key(
                    &mirror,
                    tx_class.tenant_id,
                    database_id,
                    &named.collection,
                    named.incarnation,
                ) {
                    Ok(Some(key)) => {
                        keys.insert(key);
                    }
                    // An unstamped write of an array this replica does not
                    // hold has nothing to write into.
                    Ok(None) => superseded = true,
                    Err(e) => {
                        self.vote_abort_on_bad_name(&named.collection, &e);
                        superseded = true;
                    }
                },
            }
        }
        let mut gates = Vec::with_capacity(keys.len());
        for key in keys {
            // A reclaim holds a gate exclusive only after the catalog dropped
            // the collection's row, so its incarnation is gone.
            match write_gate::try_shared(key) {
                Some(gate) => gates.push(gate),
                None => superseded = true,
            }
        }
        let catalog = self.shared.credentials.catalog();
        for named in &tx_class.incarnations {
            let holds = match named.kind {
                IncarnationKind::Array => array_holds_incarnation(
                    &mirror,
                    tx_class.tenant_id,
                    database_id,
                    &named.collection,
                    named.incarnation,
                )
                .map_err(crate::Error::from),
                IncarnationKind::Collection if named.incarnation == Hlc::ZERO => Ok(true),
                IncarnationKind::Collection => catalog.holds_incarnation(
                    database_id,
                    tenant_id,
                    &named.collection,
                    named.incarnation,
                ),
            };
            match holds {
                Ok(true) => {}
                Ok(false) => superseded = true,
                Err(e) => {
                    error!(
                        vshard_id = self.vshard_id,
                        collection = %named.collection,
                        error = %e,
                        "calvin scheduler: incarnation check could not read the catalog; \
                         voting abort"
                    );
                    superseded = true;
                }
            }
        }
        (superseded, gates)
    }

    /// Log a collection name in a txn that is not this database's stored form.
    /// The caller votes abort.
    fn vote_abort_on_bad_name(&self, collection: &str, error: &nodedb_types::CollectionKeyError) {
        error!(
            vshard_id = self.vshard_id,
            collection = %collection,
            error = %error,
            "calvin scheduler: incarnation names a collection in a malformed form; voting abort"
        );
    }

    /// Release every gate the pending txns hold, so a purge never waits on
    /// this halted scheduler.
    ///
    /// No write of a txn is in the Data Plane's hands under these gates: a
    /// committed slice installs from the data-group log, and the apply loop
    /// checks the incarnations its entry carries.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn release_gates_on_halt(
        &mut self,
    ) {
        for pending in self.pending.values_mut() {
            if !pending.ungated {
                pending.gates.clear();
                pending.ungated = true;
            }
        }
    }

    /// Take back the gates of `txn_id` before it proposes its redo, when a
    /// halt released them. Fails when a collection the txn names no longer
    /// holds its planned incarnation: the redo cannot commit into it.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn regate(
        &mut self,
        txn_id: TxnId,
    ) -> crate::Result<()> {
        let Some(tx_class) = self
            .pending
            .get(&txn_id)
            .filter(|pending| pending.ungated)
            .map(|pending| pending.txn.tx_class.clone())
        else {
            return Ok(());
        };
        let (superseded, gates) = self.check_incarnations(&tx_class);
        if superseded {
            return Err(crate::Error::Internal {
                detail: format!(
                    "calvin txn ({}, {}) committed, but a collection it writes was purged \
                     after the halt released its gates",
                    txn_id.epoch, txn_id.position
                ),
            });
        }
        if let Some(pending) = self.pending.get_mut(&txn_id) {
            pending.gates = gates;
            pending.ungated = false;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "incarnation_tests.rs"]
mod tests;
