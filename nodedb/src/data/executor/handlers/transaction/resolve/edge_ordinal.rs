// SPDX-License-Identifier: BUSL-1.1

//! The stamp each staged edge version of a resolve takes.
//!
//! A version is applied at the transaction's frozen ordinal, always: a
//! TRUNCATE's cut compares against it. It takes the same ordinal as its
//! `system_from`, unless an earlier write stored a version of the edge at or
//! above it (a restored version from a clock that ran ahead). The version
//! then takes a `system_from` one above that one, so it sorts after every
//! earlier write, and its applied ordinal stays the transaction's.
//!
//! The raise reads only the versions other writes stored. One core can hold
//! both homes of a cross-shard edge and store this transaction's version on
//! the other home before this home resolves. Counting that version
//! raises this home's version one above it, a second version no replica with
//! the homes on two cores holds. Every earlier writer of the edge flushed on
//! both homes before this transaction resolves on either, since each holds
//! the edge's lock on both. So every home and replica raises alike.

use crate::engine::graph::edge_store::temporal::keys::EdgeRef;
use crate::engine::graph::edge_store::{EdgeStore, VersionStamp};
use crate::types::{DatabaseId, TenantId};

/// The edge store a resolve reads, and the scope its edges live in.
pub(super) struct StoredEdges<'a> {
    pub store: &'a EdgeStore,
    pub database_id: DatabaseId,
    pub tenant_id: TenantId,
}

/// The stamps of one resolve's edge versions.
pub(super) struct EdgeOrdinals<'a> {
    txn: i64,
    stored: Option<StoredEdges<'a>>,
}

impl<'a> EdgeOrdinals<'a> {
    /// Every version is stamped and applied at `txn`.
    #[cfg(test)]
    pub(super) const fn fixed(txn: i64) -> Self {
        Self { txn, stored: None }
    }

    /// Every version is applied at `txn`, and stamped at `txn` raised above
    /// the newest version another write stored of its edge in `stored`.
    pub(super) const fn above_stored(txn: i64, stored: StoredEdges<'a>) -> Self {
        Self {
            txn,
            stored: Some(stored),
        }
    }

    /// The stamp of the version of `(collection, src, label, dst, edge_id)`.
    pub(super) fn for_edge(
        &self,
        collection: &str,
        src: &str,
        label: &str,
        dst: &str,
        edge_id: &str,
    ) -> crate::Result<VersionStamp> {
        let Some(stored) = &self.stored else {
            return Ok(VersionStamp::at(self.txn));
        };
        let newest = stored.store.latest_version_ordinal_of_other_writes(
            EdgeRef::new(
                stored.database_id,
                stored.tenant_id,
                collection,
                src,
                label,
                dst,
            )
            .with_id(edge_id),
            self.txn,
        )?;
        let system_from = match newest {
            Some(newest) if newest >= self.txn => newest.saturating_add(1),
            _ => self.txn,
        };
        Ok(VersionStamp {
            system_from,
            applied: self.txn,
        })
    }
}

#[cfg(test)]
#[path = "edge_ordinal_tests.rs"]
mod tests;
