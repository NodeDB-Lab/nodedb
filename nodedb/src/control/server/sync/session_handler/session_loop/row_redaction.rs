// SPDX-License-Identifier: BUSL-1.1

//! Column redaction for the CRDT row pushes a session delivers.
//!
//! A `RowPush` carries a row post-image — the stored MessagePack map — straight
//! to a device, which persists it in its local replica. Like the shape
//! snapshot beside it, that payload never reaches the SELECT-path shaping core
//! where a query's rows are redacted, so the subscriber's rules are applied to
//! the stored bytes here through the one shared hook.
//!
//! The roles a policy is keyed on belong to the session, and the rules are
//! keyed per collection. The push gate resolves one [`RowPushRedaction`] per
//! collection per drain and reuses it for every delta of that collection.

use crate::control::security::redaction::RedactionStore;
use crate::control::server::response_shape::redaction::{
    QueryRedaction, redact_document_row_bytes,
};
use crate::types::{DatabaseId, TenantId};

/// The subscriber's redaction inputs for the row pushes of one collection.
pub(super) struct RowPushRedaction {
    query: QueryRedaction,
}

impl RowPushRedaction {
    /// The redaction a principal holding `roles` gets on `collection` in
    /// `database_id`.
    ///
    /// Policies are stored under the database-qualified name, the same key
    /// the snapshot path's `QueryRedaction::for_plan` resolves, so the bare
    /// name is qualified here. Outside the default database a bare key
    /// matches no policy.
    pub(super) fn new(
        tenant_id: TenantId,
        roles: Vec<String>,
        database_id: DatabaseId,
        collection: &str,
    ) -> Self {
        let qualified = nodedb_types::QualifiedCollection::new(database_id, collection);
        Self {
            query: QueryRedaction::new(
                tenant_id,
                roles,
                vec![(String::new(), qualified.as_str().to_string())],
            ),
        }
    }

    /// Redact one row image in place, reporting whether it can be sent.
    ///
    /// `false` means a rule covers the collection but the payload does not
    /// rewrite; the caller must drop the push rather than deliver it.
    pub(super) fn redact(&self, store: &RedactionStore, payload: &mut Vec<u8>) -> bool {
        redact_document_row_bytes(Some(&self.query), store, payload)
    }

    /// The first field of a shape predicate a redaction rule covers, if any.
    ///
    /// A shape predicate tests stored values, so a predicate on a redacted
    /// column discloses the column through which rows arrive. The push gate
    /// lets such a shape match nothing, as the snapshot path refuses it.
    pub(super) fn predicate_redacted_field(
        &self,
        store: &RedactionStore,
        predicate_bytes: &[u8],
    ) -> Option<String> {
        crate::control::server::sync::async_dispatch::predicate_redacted_field(
            predicate_bytes,
            &self.query,
            store,
        )
    }
}

#[cfg(test)]
#[path = "row_redaction_tests.rs"]
mod tests;
