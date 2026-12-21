// SPDX-License-Identifier: BUSL-1.1

//! Removal of one versioned edge write, for a rollback.
//!
//! A write adds a version at its `system_from`. A rollback removes that
//! version, so no read at any system time sees it. It also restores what the
//! write changed beside the version: the edge counters, the zero summary row
//! and the endpoint identity bindings.

use crate::engine::graph::edge_store::home_bytes::EdgeStorageDelta;
use crate::engine::graph::edge_store::stats::table::{GRAPH_STATS, summary_key};
use crate::engine::graph::edge_store::stats::update::{
    EdgeStatsKey, decrement_counts, increment_counts,
};
use crate::engine::graph::edge_store::storage_bytes::{
    EDGE_COUNTER, insert_applied_row, insert_edge_row, remove_applied_row, remove_edge_row,
};
use crate::engine::graph::edge_store::store::{
    EDGES, EdgeStore, NODE_SURROGATES, REVERSE_EDGES, redb_err,
};

use super::keys::{EdgeRef, versioned_edge_key_with_id};
use super::visibility::EDGE_APPLIED;

/// How one write changed the edge counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
#[msgpack(c_enum)]
pub enum EdgeCountChange {
    /// The write made the edge live: it counted one more edge.
    Added,
    /// The write ended a live edge: it counted one edge fewer.
    Removed,
}

/// What one versioned edge write changed.
#[derive(Debug, Clone, PartialEq, Eq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub struct EdgeVersionWrite {
    /// The system-time key of the version the write added.
    pub system_from: i64,
    /// The forward value the key held before the write, `None` when absent.
    pub prior_forward: Option<Vec<u8>>,
    /// The reverse value the key held before the write, `None` when absent.
    pub prior_reverse: Option<Vec<u8>>,
    /// The applied ordinal the key recorded before the write, `None` when it
    /// recorded none.
    pub prior_applied: Option<i64>,
    /// The counter change the write made, `None` when it made none.
    pub counted: Option<EdgeCountChange>,
    /// Whether the write created the collection's zero summary row.
    pub summary_created: bool,
    /// Every endpoint binding the write set, with the binding it held before.
    pub prior_bindings: Vec<(String, Option<u32>)>,
    /// The properties the edge resolves to after the write, `None` when it
    /// is not live. The CSR mirrors it: a version below the newest one, or
    /// one a TRUNCATE hides, leaves the edge as it was.
    pub current: Option<Vec<u8>>,
    /// Whether the edge was live before the write, judged without the
    /// written version's own key.
    pub was_live: bool,
}

impl EdgeVersionWrite {
    /// A write at `system_from` that changed nothing yet.
    pub(super) fn at(system_from: i64) -> Self {
        Self {
            system_from,
            prior_forward: None,
            prior_reverse: None,
            prior_applied: None,
            counted: None,
            summary_created: false,
            prior_bindings: Vec::new(),
            current: None,
            was_live: false,
        }
    }

    /// Whether the write ended a live edge.
    pub fn ended_live_edge(&self) -> bool {
        self.was_live && self.current.is_none()
    }
}

impl EdgeStore {
    /// Remove the version `written` describes and restore what the write
    /// changed beside it, in one transaction.
    ///
    /// The caller removes later writes to the same edge first. Rollback runs
    /// in reverse write order, so it does.
    pub fn remove_edge_version(
        &self,
        edge: EdgeRef<'_>,
        written: &EdgeVersionWrite,
    ) -> crate::Result<()> {
        let sys = written.system_from;
        let fwd = versioned_edge_key_with_id(
            edge.collection,
            edge.src,
            edge.label,
            edge.dst,
            edge.edge_id,
            sys,
        )?;
        let rev = versioned_edge_key_with_id(
            edge.collection,
            edge.dst,
            edge.label,
            edge.src,
            edge.edge_id,
            sys,
        )?;
        let d = edge.db.as_u64();
        let t = edge.tid.as_u64();

        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("begin_write", e))?;
        let mut delta = EdgeStorageDelta::default();
        {
            let mut edges = write_txn
                .open_table(EDGES)
                .map_err(|e| redb_err("open edges", e))?;
            let key = (d, t, fwd.as_str());
            let what = "remove edge version";
            match &written.prior_forward {
                Some(prior) => insert_edge_row(&mut edges, key, prior, &mut delta, what)?,
                None => remove_edge_row(&mut edges, key, &mut delta, what)?,
            };
            drop(edges);

            let mut reverse = write_txn
                .open_table(REVERSE_EDGES)
                .map_err(|e| redb_err("open reverse", e))?;
            let key = (d, t, rev.as_str());
            let what = "remove reverse edge version";
            match &written.prior_reverse {
                Some(prior) => insert_edge_row(&mut reverse, key, prior, &mut delta, what)?,
                None => remove_edge_row(&mut reverse, key, &mut delta, what)?,
            };
            drop(reverse);

            let mut applied = write_txn
                .open_table(EDGE_APPLIED)
                .map_err(|e| redb_err("open edge_applied", e))?;
            let key = (d, t, fwd.as_str());
            let what = "restore edge applied ordinal";
            match written.prior_applied {
                Some(prior) => insert_applied_row(&mut applied, key, prior, &mut delta, what)?,
                None => remove_applied_row(&mut applied, key, &mut delta, what)?,
            };
            drop(applied);
            delta.apply(&write_txn, EDGE_COUNTER)?;

            let key = EdgeStatsKey {
                db: d,
                tid: t,
                collection: edge.collection,
                label: edge.label,
                src: edge.src,
                dst: edge.dst,
            };
            match written.counted {
                Some(EdgeCountChange::Added) => decrement_counts(&write_txn, key)?,
                Some(EdgeCountChange::Removed) => increment_counts(&write_txn, key)?,
                None => {}
            }
            if written.summary_created {
                let summary = summary_key(edge.collection);
                let mut stats = write_txn
                    .open_table(GRAPH_STATS)
                    .map_err(|e| redb_err("open graph_stats", e))?;
                stats
                    .remove((d, t, summary.as_str()))
                    .map_err(|e| redb_err("remove zero graph summary", e))?;
            }

            let mut surrogates = write_txn
                .open_table(NODE_SURROGATES)
                .map_err(|e| redb_err("open node_surrogates", e))?;
            for (node, prior) in &written.prior_bindings {
                let restored = match prior {
                    Some(raw) => surrogates
                        .insert((d, t, edge.collection, node.as_str()), *raw)
                        .map(drop),
                    None => surrogates
                        .remove((d, t, edge.collection, node.as_str()))
                        .map(drop),
                };
                restored.map_err(|e| redb_err("restore node surrogate", e))?;
            }
        }
        write_txn
            .commit()
            .map_err(|e| redb_err("commit edge version removal", e))?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "revert_tests.rs"]
mod tests;
