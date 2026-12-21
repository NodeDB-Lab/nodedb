// SPDX-License-Identifier: BUSL-1.1

use loro::LoroValue;

use crate::engine::crdt::tenant_state::TenantCrdtEngine;

/// CRDT-backed Document Engine.
///
/// Documents in CRDT-enabled collections are stored as Loro documents instead
/// of raw MessagePack. This enables offline-first editing, conflict-free merging,
/// and full version history at the cost of higher storage overhead.
///
/// Standard documents use simple last-writer-wins semantics (see `DocumentEngine`).
/// This variant uses Loro CRDTs for collaborative workloads.
pub struct CrdtDocumentEngine<'a> {
    crdt: &'a mut TenantCrdtEngine,
}

impl<'a> CrdtDocumentEngine<'a> {
    pub fn new(crdt: &'a mut TenantCrdtEngine) -> Self {
        Self { crdt }
    }

    /// Read a CRDT-backed document as JSON.
    ///
    /// Returns the current converged state by reading the row's deep value
    /// from the Loro document and converting it to `serde_json::Value`.
    /// `Ok(None)` when the row is absent.
    pub fn get(&self, collection: &str, doc_id: &str) -> crate::Result<Option<serde_json::Value>> {
        self.crdt
            .read_row(collection, doc_id)
            .map(|loro_val| loro_value_to_json(&loro_val))
            .transpose()
    }

    /// Check if a document exists in the CRDT store.
    pub fn exists(&self, collection: &str, doc_id: &str) -> bool {
        self.crdt.row_exists(collection, doc_id)
    }
}

/// Convert a `LoroValue` to `serde_json::Value`.
///
/// Each value decodes through `nodedb_crdt::loro_value` first, so a typed
/// value renders as its JSON form (a Decimal as its exact text), never as
/// the bytes Loro stores it in. A binary that is not a tagged value is an
/// error.
pub fn loro_value_to_json(val: &LoroValue) -> crate::Result<serde_json::Value> {
    nodedb_crdt::loro_value::loro_to_value(val)
        .map(serde_json::Value::from)
        .map_err(crate::Error::Crdt)
}

#[cfg(test)]
#[path = "crdt_store_tests.rs"]
mod tests;
