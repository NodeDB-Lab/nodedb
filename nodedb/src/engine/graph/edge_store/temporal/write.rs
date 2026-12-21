// SPDX-License-Identifier: BUSL-1.1

//! Bitemporal write paths on `EdgeStore`:
//! `put_edge_versioned`, `soft_delete_edge`, `gdpr_erase_edge`.

use std::ops::ControlFlow;

use redb::{ReadableDatabase, ReadableTable, WriteTransaction};

use super::keys::{
    EdgeRef, GDPR_ERASURE_SENTINEL, TOMBSTONE_SENTINEL, is_sentinel, versioned_edge_key_with_id,
};
use super::payload::EdgeValuePayload;
use super::revert::{EdgeCountChange, EdgeVersionWrite};
use super::visibility::{
    for_each_edge_version_rev, read_visibility, visible_version, write_visibility,
};
use crate::engine::graph::edge_store::home_bytes::EdgeStorageDelta;
use crate::engine::graph::edge_store::stats::table::{GRAPH_STATS, SummaryRow, summary_key};
use crate::engine::graph::edge_store::stats::update::{
    EdgeStatsKey, decrement_counts, increment_counts,
};
use crate::engine::graph::edge_store::storage_bytes::{
    EDGE_COUNTER, insert_applied_row, insert_edge_row, remove_applied_row, replace_edge_row,
    take_edge_row,
};
use crate::engine::graph::edge_store::store::{
    EDGES, EdgeStore, NODE_SURROGATES, REVERSE_EDGES, redb_err,
};

/// The system time one edge version is stamped at, and the ordinal it is
/// applied at: its Calvin transaction's ordinal. A restored version keeps
/// its historical `system_from`. A version raised above a stored version of
/// the same edge takes a `system_from` above its ordinal. Every other version
/// is stamped at its applied ordinal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VersionStamp {
    pub system_from: i64,
    pub applied: i64,
}

impl VersionStamp {
    /// A version applied at its own system time.
    pub const fn at(system_from: i64) -> Self {
        Self {
            system_from,
            applied: system_from,
        }
    }

    /// A version stamped at `system_from` and applied at `applied`, when the
    /// record carries an applied ordinal. An ordinal is never negative, so a
    /// negative one is refused.
    pub fn applied_at(system_from: i64, applied: Option<i64>) -> crate::Result<Self> {
        match applied {
            None => Ok(Self::at(system_from)),
            Some(applied) if applied >= 0 => Ok(Self {
                system_from,
                applied,
            }),
            Some(applied) => Err(crate::Error::BadRequest {
                detail: format!(
                    "edge version at system time {system_from} carries negative applied \
                     ordinal {applied}"
                ),
            }),
        }
    }
}

impl EdgeStore {
    /// Write a new version of an edge at `system_from`. Maintains
    /// the reverse index with the same suffix so inbound traversal can
    /// version-scan symmetrically.
    ///
    /// Does NOT close prior versions' `system_until` — Ceiling infers the
    /// closed-open interval at read time from the next-newer version's
    /// `system_from`.
    pub fn put_edge_versioned(
        &self,
        edge: EdgeRef<'_>,
        properties: &[u8],
        system_from: i64,
        valid_from_ms: i64,
        valid_until_ms: i64,
    ) -> crate::Result<()> {
        self.put_edge_versioned_with_stats(
            edge,
            properties,
            system_from,
            valid_from_ms,
            valid_until_ms,
            true,
        )
    }

    /// Write a version while allowing a dual-home replica to skip logical
    /// cardinality accounting. Cross-vShard graph writes persist the same edge
    /// on both endpoint homes for OUT and IN traversal, but only the source home
    /// owns the logical edge for global statistics.
    pub fn put_edge_versioned_with_stats(
        &self,
        edge: EdgeRef<'_>,
        properties: &[u8],
        system_from: i64,
        valid_from_ms: i64,
        valid_until_ms: i64,
        account_stats: bool,
    ) -> crate::Result<()> {
        self.put_edge_version_recorded(
            edge,
            properties,
            VersionStamp::at(system_from),
            valid_from_ms,
            valid_until_ms,
            account_stats,
        )
        .map(drop)
    }

    /// Write a version like [`Self::put_edge_versioned_with_stats`], at the
    /// system time and applied ordinal of `stamp`, and return what it
    /// changed, so [`Self::remove_edge_version`] can remove it.
    pub fn put_edge_version_recorded(
        &self,
        edge: EdgeRef<'_>,
        properties: &[u8],
        stamp: VersionStamp,
        valid_from_ms: i64,
        valid_until_ms: i64,
        account_stats: bool,
    ) -> crate::Result<EdgeVersionWrite> {
        let payload = EdgeValuePayload::new(valid_from_ms, valid_until_ms, properties.to_vec())
            .with_surrogates(edge.src_surrogate, edge.dst_surrogate);
        self.write_payload_recorded(edge, &payload, stamp, account_stats)
    }

    /// Write `payload` as a version of `edge` at `stamp`, bind the
    /// endpoints' identities `edge` carries, and return what it changed.
    fn write_payload_recorded(
        &self,
        edge: EdgeRef<'_>,
        payload: &EdgeValuePayload,
        stamp: VersionStamp,
        account_stats: bool,
    ) -> crate::Result<EdgeVersionWrite> {
        let payload = payload.encode()?;
        let d = edge.db.as_u64();
        let t = edge.tid.as_u64();

        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("begin_write", e))?;
        let mut written = write_version_in(&write_txn, edge, stamp, &payload, account_stats)?;
        {
            if !account_stats {
                // Suppress the lazy edge-scan rebuild on a destination-only
                // replica: absence of a summary means "stats not built yet",
                // while an explicit zero summary means "this shard owns no
                // logical edges for this collection". Preserve an existing
                // nonzero summary because this core may canonically own other
                // source-homed edges in the same collection.
                let key = summary_key(edge.collection);
                let mut stats = write_txn
                    .open_table(GRAPH_STATS)
                    .map_err(|e| redb_err("open graph_stats", e))?;
                if stats
                    .get((d, t, key.as_str()))
                    .map_err(|e| redb_err("read graph summary", e))?
                    .is_none()
                {
                    let zero = SummaryRow::zero().encode()?;
                    stats
                        .insert((d, t, key.as_str()), zero.as_slice())
                        .map_err(|e| redb_err("insert zero graph summary", e))?;
                    written.summary_created = true;
                }
            }

            // Endpoint identities commit with the edge, not after it: a crash
            // between two transactions would leave an edge whose nodes have no
            // global identity, which is exactly the post-restart state this
            // table exists to prevent.
            let mut surrogates = write_txn
                .open_table(NODE_SURROGATES)
                .map_err(|e| redb_err("open node_surrogates", e))?;
            for (node, surrogate) in [
                (edge.src, edge.src_surrogate),
                (edge.dst, edge.dst_surrogate),
            ] {
                let Some(surrogate) = surrogate else {
                    continue;
                };
                let raw = surrogate.as_u32();
                let prior = surrogates
                    .insert((d, t, edge.collection, node), raw)
                    .map_err(|e| redb_err("insert node surrogate", e))?
                    .map(|prior| prior.value());
                // A self-loop binds one node twice. Its first prior is the
                // one the node held before this write.
                if !written.prior_bindings.iter().any(|(seen, _)| seen == node) {
                    written.prior_bindings.push((node.to_string(), prior));
                }
            }
        }
        write_txn.commit().map_err(|e| redb_err("commit", e))?;
        Ok(written)
    }

    /// BiTemporalFK enforcement: close a referrer edge by appending a new
    /// version that copies the latest live version's properties and
    /// `valid_from_ms`, but bounds `valid_until_ms` to `now`. Preserves
    /// historical truth — the edge existed in valid time `[valid_from, now)`.
    ///
    /// Returns `Ok(false)` when no live version exists (already closed,
    /// tombstoned, GDPR-erased, or never written) — the caller may treat
    /// this as a no-op.
    pub fn close_referrer_edge(
        &self,
        edge: EdgeRef<'_>,
        system_from: i64,
        now_valid_ms: i64,
    ) -> crate::Result<bool> {
        let d = edge.db.as_u64();
        let t = edge.tid.as_u64();

        let prior = {
            let read_txn = self
                .db
                .begin_read()
                .map_err(|e| redb_err("begin_read", e))?;
            let table = read_txn
                .open_table(EDGES)
                .map_err(|e| redb_err("open edges", e))?;
            let mut visibility = read_visibility(&read_txn)?;
            let found =
                for_each_edge_version_rev(&table, &edge, system_from, |composite, sys, bytes| {
                    if visibility.hidden(d, t, edge.collection, composite, sys, system_from)? {
                        return Ok(ControlFlow::Continue(()));
                    }
                    if is_sentinel(bytes) {
                        return Ok(ControlFlow::Break(None));
                    }
                    let payload = EdgeValuePayload::decode(bytes)?;
                    if payload.valid_from_ms <= now_valid_ms
                        && now_valid_ms < payload.valid_until_ms
                    {
                        Ok(ControlFlow::Break(Some(payload)))
                    } else {
                        Ok(ControlFlow::Continue(()))
                    }
                })?;
            match found.flatten() {
                Some(p) => p,
                None => return Ok(false),
            }
        };

        // The closing version keeps the identities the prior version
        // recorded.
        let closing = EdgeValuePayload {
            valid_until_ms: now_valid_ms,
            ..prior
        };
        self.write_payload_recorded(edge, &closing, VersionStamp::at(system_from), true)?;
        Ok(true)
    }

    /// Append a tombstone version at `system_from`.
    pub fn soft_delete_edge(&self, edge: EdgeRef<'_>, system_from: i64) -> crate::Result<()> {
        self.write_sentinel(
            edge,
            VersionStamp::at(system_from),
            TOMBSTONE_SENTINEL,
            true,
        )
        .map(drop)
    }

    /// Append a tombstone without double-decrementing global statistics on the
    /// destination-home replica of a dual-homed edge.
    pub fn soft_delete_edge_with_stats(
        &self,
        edge: EdgeRef<'_>,
        system_from: i64,
        account_stats: bool,
    ) -> crate::Result<()> {
        self.soft_delete_edge_recorded(edge, VersionStamp::at(system_from), account_stats)
            .map(drop)
    }

    /// Append a tombstone like [`Self::soft_delete_edge_with_stats`], at the
    /// system time and applied ordinal of `stamp`, and return what it
    /// changed, so [`Self::remove_edge_version`] can remove it.
    pub fn soft_delete_edge_recorded(
        &self,
        edge: EdgeRef<'_>,
        stamp: VersionStamp,
        account_stats: bool,
    ) -> crate::Result<EdgeVersionWrite> {
        self.write_sentinel(edge, stamp, TOMBSTONE_SENTINEL, account_stats)
    }

    /// Append a GDPR-erasure version — distinct from a soft-delete so audits
    /// can distinguish user-visible removal from regulatory erasure.
    pub fn gdpr_erase_edge(&self, edge: EdgeRef<'_>, system_from: i64) -> crate::Result<()> {
        self.write_sentinel(
            edge,
            VersionStamp::at(system_from),
            GDPR_ERASURE_SENTINEL,
            true,
        )
        .map(drop)
    }

    fn write_sentinel(
        &self,
        edge: EdgeRef<'_>,
        stamp: VersionStamp,
        sentinel: &[u8],
        account_stats: bool,
    ) -> crate::Result<EdgeVersionWrite> {
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("begin_write", e))?;
        let written = write_version_in(&write_txn, edge, stamp, sentinel, account_stats)?;
        write_txn
            .commit()
            .map_err(|e| redb_err("commit sentinel", e))?;
        Ok(written)
    }
}

/// The properties a resolved version carries, `None` when there is no
/// version or it is a sentinel: the edge is not live.
pub(in crate::engine::graph::edge_store) fn live_properties(
    version: Option<(i64, Vec<u8>)>,
) -> crate::Result<Option<Vec<u8>>> {
    match version {
        Some((_, bytes)) if !is_sentinel(&bytes) => {
            Ok(Some(EdgeValuePayload::decode(&bytes)?.properties))
        }
        _ => Ok(None),
    }
}

/// Append the version `stamp` names, holding `value` (a payload or a
/// sentinel), inside `write_txn`, and return what it changed. The caller
/// commits.
///
/// The version key records the applied ordinal when it differs from the
/// system time. When `account_stats`, the counters follow the edge's current
/// state: a write that makes the edge live counts one more edge, and one that
/// ends it counts one fewer. A version below the newest one, or one a
/// TRUNCATE hides, changes neither the current state nor the counters. The
/// stored-bytes counter moves inside `write_txn`.
pub(in crate::engine::graph::edge_store) fn write_version_in(
    write_txn: &WriteTransaction,
    edge: EdgeRef<'_>,
    stamp: VersionStamp,
    value: &[u8],
    account_stats: bool,
) -> crate::Result<EdgeVersionWrite> {
    let system_from = stamp.system_from;
    let mut written = EdgeVersionWrite::at(system_from);
    let fwd = versioned_edge_key_with_id(
        edge.collection,
        edge.src,
        edge.label,
        edge.dst,
        edge.edge_id,
        system_from,
    )?;
    let rev = versioned_edge_key_with_id(
        edge.collection,
        edge.dst,
        edge.label,
        edge.src,
        edge.edge_id,
        system_from,
    )?;
    let reverse: &[u8] = if is_sentinel(value) { value } else { &[] };
    let d = edge.db.as_u64();
    let t = edge.tid.as_u64();
    let mut delta = EdgeStorageDelta::default();

    let was_live = {
        let mut edges = write_txn
            .open_table(EDGES)
            .map_err(|e| redb_err("open edges", e))?;
        let mut visibility = write_visibility(write_txn)?;
        // The state before this version leaves its own key out. A key that
        // already holds the version is a second apply of it: a cross-shard
        // edge's other home on this core, or a replay. The home that accounts
        // the edge can apply second, and it must still see the change.
        written.prior_forward = take_edge_row(
            &mut edges,
            (d, t, fwd.as_str()),
            &mut delta,
            "take edge version",
        )?;
        let was_live =
            live_properties(visible_version(&edges, &mut visibility, &edge, i64::MAX)?)?.is_some();
        insert_edge_row(
            &mut edges,
            (d, t, fwd.as_str()),
            value,
            &mut delta,
            "insert edge version",
        )?;
        let applied_key = (d, t, fwd.as_str());
        let what = "write edge applied ordinal";
        written.prior_applied = if stamp.applied == system_from {
            remove_applied_row(&mut visibility.applied, applied_key, &mut delta, what)?
        } else {
            let applied = &mut visibility.applied;
            insert_applied_row(applied, applied_key, stamp.applied, &mut delta, what)?
        };
        written.current =
            live_properties(visible_version(&edges, &mut visibility, &edge, i64::MAX)?)?;
        written.was_live = was_live;
        was_live
    };

    let mut rev_t = write_txn
        .open_table(REVERSE_EDGES)
        .map_err(|e| redb_err("open reverse", e))?;
    written.prior_reverse = replace_edge_row(
        &mut rev_t,
        (d, t, rev.as_str()),
        reverse,
        &mut delta,
        "insert reverse edge version",
    )?;
    drop(rev_t);
    delta.apply(write_txn, EDGE_COUNTER)?;

    if account_stats {
        let key = EdgeStatsKey {
            db: d,
            tid: t,
            collection: edge.collection,
            label: edge.label,
            src: edge.src,
            dst: edge.dst,
        };
        written.counted = match (was_live, written.current.is_some()) {
            (false, true) => {
                increment_counts(write_txn, key)?;
                Some(EdgeCountChange::Added)
            }
            (true, false) => {
                decrement_counts(write_txn, key)?;
                Some(EdgeCountChange::Removed)
            }
            _ => None,
        };
    }
    Ok(written)
}

#[cfg(test)]
#[path = "write_tests.rs"]
mod tests;
