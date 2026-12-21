// SPDX-License-Identifier: BUSL-1.1

//! Ceiling resolver — reverse range scan with optional valid-time filter.

use std::ops::ControlFlow;

use super::keys::{EdgeRef, is_gdpr_erasure, is_tombstone};
use super::payload::EdgeValuePayload;
use super::visibility::{
    ReadVisibility, StoreKey, for_each_edge_version_rev, read_visibility, visible_version,
};
use crate::engine::graph::edge_store::store::{EDGES, EdgeStore, redb_err};
use redb::{ReadOnlyTable, ReadableDatabase};

/// Current-state edge properties under one read transaction, for many
/// lookups. A traversal hop opens one and reads every crossed edge through it.
pub struct EdgePropertyReader {
    edges: ReadOnlyTable<StoreKey, &'static [u8]>,
    visibility: ReadVisibility,
}

impl EdgeStore {
    /// Open a reader that resolves current-state properties for many edges.
    pub fn property_reader(&self) -> crate::Result<EdgePropertyReader> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| redb_err("begin_read", e))?;
        let edges = txn
            .open_table(EDGES)
            .map_err(|e| redb_err("open edges", e))?;
        let visibility = read_visibility(&txn)?;
        Ok(EdgePropertyReader { edges, visibility })
    }
}

impl EdgePropertyReader {
    /// The properties of `edge`'s current version, or `None` when it has no
    /// live version. A TRUNCATE-hidden version is skipped. Valid time is
    /// not consulted.
    pub fn current(&mut self, edge: EdgeRef<'_>) -> crate::Result<Option<Vec<u8>>> {
        match visible_version(&self.edges, &mut self.visibility, &edge, i64::MAX)? {
            Some((_, bytes)) if !is_tombstone(&bytes) && !is_gdpr_erasure(&bytes) => {
                Ok(Some(EdgeValuePayload::decode(&bytes)?.properties))
            }
            _ => Ok(None),
        }
    }
}

impl EdgeStore {
    /// Resolve the Ceiling: the latest version of
    /// `(collection, src, label, dst, edge_id)` whose `system_from ≤ system_as_of`.
    ///
    /// Returns `Ok(None)` if no version exists at or before the cutoff, or if
    /// the latest qualifying version is a tombstone/GDPR erasure.
    ///
    /// When `valid_at_ms` is supplied, the resolved version must also satisfy
    /// `valid_from_ms ≤ valid_at_ms < valid_until_ms`; otherwise the method
    /// continues scanning to earlier system-time versions.
    pub fn ceiling_resolve_edge(
        &self,
        edge: EdgeRef<'_>,
        system_as_of: i64,
        valid_at_ms: Option<i64>,
    ) -> crate::Result<Option<Vec<u8>>> {
        if system_as_of < 0 {
            return Err(crate::Error::BadRequest {
                detail: format!("ceiling_resolve_edge: negative system_as_of={system_as_of}"),
            });
        }
        let d = edge.db.as_u64();
        let t = edge.tid.as_u64();

        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| redb_err("begin_read", e))?;
        let table = read_txn
            .open_table(EDGES)
            .map_err(|e| redb_err("open edges", e))?;
        let mut visibility = read_visibility(&read_txn)?;

        let resolved =
            for_each_edge_version_rev(&table, &edge, system_as_of, |composite, sys, bytes| {
                // A version a TRUNCATE hides is skipped: the edge resolves to its
                // newest version the cut leaves visible.
                if visibility.hidden(d, t, edge.collection, composite, sys, system_as_of)? {
                    return Ok(ControlFlow::Continue(()));
                }
                if is_tombstone(bytes) || is_gdpr_erasure(bytes) {
                    return Ok(ControlFlow::Break(None));
                }
                let payload = EdgeValuePayload::decode(bytes)?;
                match valid_at_ms {
                    Some(vt) if !(payload.valid_from_ms <= vt && vt < payload.valid_until_ms) => {
                        // This system-time version didn't assert the fact at `vt` —
                        // scan older versions.
                        Ok(ControlFlow::Continue(()))
                    }
                    _ => Ok(ControlFlow::Break(Some(payload.properties))),
                }
            })?;
        Ok(resolved.flatten())
    }

    /// The `system_from` of the newest stored version of
    /// `(collection, src, label, dst, edge_id)`, tombstones included, or `None` when
    /// the edge has no version.
    pub fn latest_version_ordinal(&self, edge: EdgeRef<'_>) -> crate::Result<Option<i64>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| redb_err("begin_read", e))?;
        let table = read_txn
            .open_table(EDGES)
            .map_err(|e| redb_err("open edges", e))?;
        for_each_edge_version_rev(&table, &edge, i64::MAX, |_composite, sys, _bytes| {
            Ok(ControlFlow::Break(sys))
        })
    }

    /// The `system_from` of the newest stored version of
    /// `(collection, src, label, dst, edge_id)` that another write applied: a version
    /// applied at `applied` is skipped, tombstones included. `None` when no
    /// other write stored a version.
    ///
    /// A Calvin transaction writes an edge on both endpoint homes. When one
    /// core holds both, the other home's version of the same transaction can
    /// be stored before this home resolves. Skipping it makes the answer the
    /// same on every home and replica: the versions of every earlier writer.
    pub fn latest_version_ordinal_of_other_writes(
        &self,
        edge: EdgeRef<'_>,
        applied: i64,
    ) -> crate::Result<Option<i64>> {
        let d = edge.db.as_u64();
        let t = edge.tid.as_u64();
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| redb_err("begin_read", e))?;
        let table = read_txn
            .open_table(EDGES)
            .map_err(|e| redb_err("open edges", e))?;
        let visibility = read_visibility(&read_txn)?;
        for_each_edge_version_rev(&table, &edge, i64::MAX, |composite, sys, _bytes| {
            if visibility.applied_at(d, t, composite, sys)? != applied {
                return Ok(ControlFlow::Break(sys));
            }
            Ok(ControlFlow::Continue(()))
        })
    }
}

#[cfg(test)]
#[path = "read_tests.rs"]
mod tests;
