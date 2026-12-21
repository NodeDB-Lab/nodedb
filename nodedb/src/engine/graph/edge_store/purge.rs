// SPDX-License-Identifier: BUSL-1.1

//! Tenant- and collection-scoped edge purge.
//!
//! Structural range deletes on both `EDGES` and `REVERSE_EDGES`. No
//! lexical-prefix scans at the tenant boundary — tenant is the first
//! tuple component. Collection purge uses the `"{collection}\x00"`
//! prefix on the composite string, exploiting the
//! `collection\x00src\x00label\x00dst` layout of the composite key.

use std::collections::HashSet;

use nodedb_types::TenantId;
use redb::KeyRange;

use super::home_bytes::EdgeStorageDelta;
use super::node_labels::{NODE_LABEL_VERSIONS, parse_version_key};
use super::stats::table::{GRAPH_STATS, collection_stat_prefix};
use super::storage_bytes::{EDGE_COUNTER, EdgeKey, drain_counted, every_row, retire_edge_bytes};
use super::store::{EDGES, EdgeStore, NODE_SURROGATES, REVERSE_EDGES, redb_err};
use super::temporal::parse_versioned_edge_key;
use super::temporal::visibility::{EDGE_APPLIED, EDGE_CUTS};
use crate::engine::storage_bytes::DroppedScope;
use crate::types::{HomedRecord, RecordHomes};

/// Remove every entry of `table` inside `range`, returning how many went.
///
/// One pass over the range: `extract_from_if` yields each entry and removes it
/// as it is read, so nothing is materialized and no key is descended to twice.
///
/// `what` names the drained table in the error of a purge that fails partway.
fn drain_range<K, V>(
    table: &mut redb::Table<'_, K, V>,
    range: impl KeyRange<K>,
    what: &'static str,
) -> crate::Result<usize>
where
    K: redb::Key + 'static,
    V: redb::Value + 'static,
{
    let mut removed = 0usize;
    let drained = table
        .extract_from_if(range, |_, _| true)
        .map_err(|e| redb_err(what, e))?;
    for entry in drained {
        entry.map_err(|e| redb_err(what, e))?;
        removed += 1;
    }
    Ok(removed)
}

/// Whether `removes` accepts the endpoint homes `key`'s versioned edge key
/// names. The forward and the reverse key name the same two endpoints, so
/// one test serves every table keyed by either. A key that does not parse
/// names no home and stays.
fn homed_by(key: EdgeKey<'_>, removes: &impl Fn(RecordHomes) -> bool) -> bool {
    parse_versioned_edge_key(key.2).is_some_and(|(_, src, _, dst, _, _)| {
        removes(RecordHomes::of(HomedRecord::Edge { src, dst }))
    })
}

impl EdgeStore {
    /// Purge every edge version, in every database, tenant and collection,
    /// with an endpoint home in `vshards`: its forward and reverse keys and
    /// its applied ordinal. Returns the number of forward versions removed.
    ///
    /// A data-group snapshot carries exactly these edges, so its install
    /// replaces them and nothing else. An edge lives on its endpoints'
    /// vShards, which need not be in the group that homes its collection.
    /// TRUNCATE cuts are collection facts every replica applies, so they
    /// stay. The `GRAPH_STATS` counters are not split by vShard and stay.
    pub fn purge_homed(&self, vshards: &HashSet<u32>) -> crate::Result<usize> {
        if vshards.is_empty() {
            return Ok(0);
        }
        self.purge_by_homes(&|homes: RecordHomes| homes.intersects(vshards))
    }

    /// Purge every edge version with an endpoint home in `departed` and none
    /// in `resident`: the edges of vShards this node left that no vShard it
    /// still hosts holds. An edge with one endpoint on a vShard this node
    /// still hosts stays, since that vShard serves it here. Returns the
    /// number of forward versions removed. Cuts and `GRAPH_STATS` stay, as
    /// in [`Self::purge_homed`].
    pub fn purge_departed(
        &self,
        departed: &HashSet<u32>,
        resident: &HashSet<u32>,
    ) -> crate::Result<usize> {
        if departed.is_empty() {
            return Ok(0);
        }
        self.purge_by_homes(&|homes: RecordHomes| {
            homes.intersects(departed) && !homes.intersects(resident)
        })
    }

    /// Remove every label version, in every database and tenant, of a node
    /// whose labels home on one of `vshards`. Returns how many went.
    pub fn purge_homed_node_labels(&self, vshards: &HashSet<u32>) -> crate::Result<usize> {
        if vshards.is_empty() {
            return Ok(0);
        }
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("begin_write", e))?;
        let mut removed = 0usize;
        {
            let mut table = write_txn
                .open_table(NODE_LABEL_VERSIONS)
                .map_err(|e| redb_err("open node_label_versions", e))?;
            let drained = table
                .extract_from_if((0u64, 0u64, "").., |key, _| {
                    parse_version_key(key.2).is_some_and(|(node, _)| {
                        RecordHomes::of(HomedRecord::NodeLabels { node }).owned_by(vshards)
                    })
                })
                .map_err(|e| redb_err("homed node label purge", e))?;
            for entry in drained {
                entry.map_err(|e| redb_err("homed node label purge", e))?;
                removed += 1;
            }
        }
        write_txn
            .commit()
            .map_err(|e| redb_err("commit homed node label purge", e))?;
        Ok(removed)
    }

    /// Remove, in one transaction, the forward key, reverse key and applied
    /// ordinal of every edge version whose endpoint homes `removes` accepts.
    /// Returns the number of forward versions removed.
    fn purge_by_homes(&self, removes: &impl Fn(RecordHomes) -> bool) -> crate::Result<usize> {
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("begin_write", e))?;
        let removed;
        let mut delta = EdgeStorageDelta::default();
        let all = (0u64, 0u64, "")..;
        {
            let mut edges = write_txn
                .open_table(EDGES)
                .map_err(|e| redb_err("open edges", e))?;
            let what = "edge purge by home";
            removed = drain_counted(
                &mut edges,
                all.clone(),
                |k| homed_by(k, removes),
                &mut delta,
                what,
            )?;
            let mut rev_t = write_txn
                .open_table(REVERSE_EDGES)
                .map_err(|e| redb_err("open reverse", e))?;
            let what = "reverse edge purge by home";
            drain_counted(
                &mut rev_t,
                all.clone(),
                |k| homed_by(k, removes),
                &mut delta,
                what,
            )?;
            let mut applied = write_txn
                .open_table(EDGE_APPLIED)
                .map_err(|e| redb_err("open edge_applied", e))?;
            let what = "edge applied purge by home";
            drain_counted(
                &mut applied,
                all,
                |k| homed_by(k, removes),
                &mut delta,
                what,
            )?;
        }
        delta.apply(&write_txn, EDGE_COUNTER)?;
        write_txn
            .commit()
            .map_err(|e| redb_err("commit edge purge by home", e))?;
        Ok(removed)
    }

    /// Purge every edge version of `(db, tid)` with an endpoint home in
    /// `vshards`, and the tenant's `GRAPH_STATS` counters. Returns the number
    /// of forward versions removed.
    ///
    /// The counters hold no vShard split, so each group's purge clears them.
    /// TRUNCATE cuts stay, as in [`Self::purge_homed`]: an edge another group
    /// still holds must stay hidden.
    pub fn purge_tenant_homed(
        &self,
        db: u64,
        tid: TenantId,
        vshards: &HashSet<u32>,
    ) -> crate::Result<usize> {
        if vshards.is_empty() {
            return Ok(0);
        }
        let removes = |homes: RecordHomes| homes.intersects(vshards);
        let t = tid.as_u64();
        let range = (db, t, "")..(db, t + 1, "");
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("begin_write", e))?;
        let removed;
        let mut delta = EdgeStorageDelta::default();
        {
            let mut edges = write_txn
                .open_table(EDGES)
                .map_err(|e| redb_err("open edges", e))?;
            removed = drain_counted(
                &mut edges,
                range.clone(),
                |k| homed_by(k, &removes),
                &mut delta,
                "tenant edge purge by home",
            )?;
            let mut reverse = write_txn
                .open_table(REVERSE_EDGES)
                .map_err(|e| redb_err("open reverse", e))?;
            drain_counted(
                &mut reverse,
                range.clone(),
                |k| homed_by(k, &removes),
                &mut delta,
                "tenant reverse edge purge by home",
            )?;
            let mut applied = write_txn
                .open_table(EDGE_APPLIED)
                .map_err(|e| redb_err("open edge_applied", e))?;
            drain_counted(
                &mut applied,
                range.clone(),
                |k| homed_by(k, &removes),
                &mut delta,
                "tenant edge applied purge by home",
            )?;
            let mut stats = write_txn
                .open_table(GRAPH_STATS)
                .map_err(|e| redb_err("open graph_stats", e))?;
            drain_range(&mut stats, range, "tenant graph stats purge")?;
        }
        delta.apply(&write_txn, EDGE_COUNTER)?;
        write_txn
            .commit()
            .map_err(|e| redb_err("commit tenant edge purge by home", e))?;
        Ok(removed)
    }

    /// Remove every label version of `(db, tid)` of a node whose labels home on
    /// one of `vshards`. Returns how many went.
    pub fn purge_tenant_homed_node_labels(
        &self,
        db: u64,
        tid: TenantId,
        vshards: &HashSet<u32>,
    ) -> crate::Result<usize> {
        if vshards.is_empty() {
            return Ok(0);
        }
        let t = tid.as_u64();
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("begin_write", e))?;
        let mut removed = 0usize;
        {
            let mut table = write_txn
                .open_table(NODE_LABEL_VERSIONS)
                .map_err(|e| redb_err("open node_label_versions", e))?;
            let drained = table
                .extract_from_if((db, t, "")..(db, t + 1, ""), |key, _| {
                    parse_version_key(key.2).is_some_and(|(node, _)| {
                        RecordHomes::of(HomedRecord::NodeLabels { node }).owned_by(vshards)
                    })
                })
                .map_err(|e| redb_err("tenant node label purge by home", e))?;
            for entry in drained {
                entry.map_err(|e| redb_err("tenant node label purge by home", e))?;
                removed += 1;
            }
        }
        write_txn
            .commit()
            .map_err(|e| redb_err("commit tenant node label purge by home", e))?;
        Ok(removed)
    }

    /// Purge all edges belonging to a specific collection within a
    /// `(database, tenant)`. Returns the number of forward edges removed.
    pub fn purge_collection(
        &self,
        db: u64,
        tid: TenantId,
        collection: &str,
    ) -> crate::Result<usize> {
        let t = tid.as_u64();
        let prefix = format!("{collection}\x00");
        let prefix_end = format!("{collection}\x01");

        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("begin_write", e))?;
        let mut removed = 0;
        let mut delta = EdgeStorageDelta::default();
        let range = (db, t, prefix.as_str())..(db, t, prefix_end.as_str());

        {
            let mut edges = write_txn
                .open_table(EDGES)
                .map_err(|e| redb_err("open edges", e))?;
            removed += drain_counted(
                &mut edges,
                range.clone(),
                every_row,
                &mut delta,
                "edge purge",
            )?;
        }

        {
            let mut rev_t = write_txn
                .open_table(REVERSE_EDGES)
                .map_err(|e| redb_err("open reverse", e))?;
            let what = "reverse edge purge";
            drain_counted(&mut rev_t, range.clone(), every_row, &mut delta, what)?;
        }

        // Clear the GRAPH_STATS summary + per-label rows for this collection
        // too — otherwise a hard purge removes the edges but the persistent
        // stats counters (read by `SHOW GRAPH STATS`) survive, since stats
        // are a separate summary table, not derived on the fly from EDGES.
        {
            let stats_prefix = collection_stat_prefix(collection);
            let stats_prefix_end = format!("{collection}\x01");
            let mut stats_t = write_txn
                .open_table(GRAPH_STATS)
                .map_err(|e| redb_err("open graph_stats", e))?;
            drain_range(
                &mut stats_t,
                (db, t, stats_prefix.as_str())..(db, t, stats_prefix_end.as_str()),
                "graph stats purge",
            )?;
            // Cut keys and applied keys both lead with `{collection}\x00`.
            let mut cuts = write_txn
                .open_table(EDGE_CUTS)
                .map_err(|e| redb_err("open edge_cuts", e))?;
            drain_range(
                &mut cuts,
                (db, t, prefix.as_str())..(db, t, prefix_end.as_str()),
                "edge cut purge",
            )?;
            let mut applied = write_txn
                .open_table(EDGE_APPLIED)
                .map_err(|e| redb_err("open edge_applied", e))?;
            drain_counted(
                &mut applied,
                range,
                every_row,
                &mut delta,
                "edge applied purge",
            )?;
            let mut surrogates = write_txn
                .open_table(NODE_SURROGATES)
                .map_err(|e| redb_err("open node_surrogates", e))?;
            drain_range(
                &mut surrogates,
                (db, t, collection, "")..(db, t, prefix.as_str(), ""),
                "node surrogates purge",
            )?;
        }
        delta.apply(&write_txn, EDGE_COUNTER)?;
        let dropped = DroppedScope::Collection {
            database_id: db,
            tenant_id: t,
            collection,
        };
        retire_edge_bytes(&write_txn, dropped)?;

        write_txn
            .commit()
            .map_err(|e| redb_err("commit collection purge", e))?;
        Ok(removed)
    }
}

#[cfg(test)]
#[path = "purge_tests.rs"]
mod tests;
