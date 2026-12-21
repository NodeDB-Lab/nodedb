// SPDX-License-Identifier: BUSL-1.1

//! Install and remove a TRUNCATE's cut of an edge collection.
//!
//! A cut writes no edge version. It records the TRUNCATE's ordinal, and
//! every read then hides the versions of the collection applied below it
//! (see [`super::visibility`]). The install reports each edge whose current
//! state the cut changed, so the caller brings the CSR along.
//!
//! The persistent counters cannot follow a cut edge by edge: a store holds
//! both homes' copies of an edge, and only the source home's copy was
//! counted. A cut that changes any edge therefore marks the collection's
//! summary for an exact scan, as a store without ownership-aware counters
//! is read.

use std::collections::BTreeMap;

use nodedb_types::{DatabaseId, TenantId};
use redb::{ReadableTable, WriteTransaction};

use super::keys::parse_versioned_edge_key;
use super::visibility::{WriteVisibility, cut_key, write_visibility};
use super::write::live_properties;
use crate::engine::graph::edge_store::stats::table::{GRAPH_STATS, SummaryRow, summary_key};
use crate::engine::graph::edge_store::store::{EDGES, EdgeStore, redb_err};

/// One edge whose current state a cut changed.
#[derive(Debug, Clone, PartialEq, Eq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub struct EdgeFlip {
    pub src: String,
    pub label: String,
    pub dst: String,
    pub edge_id: String,
    /// The properties the edge resolved to before the cut, `None` when it
    /// was not live.
    pub before: Option<Vec<u8>>,
    /// The properties the edge resolved to after the cut, `None` when it is
    /// not live.
    pub after: Option<Vec<u8>>,
}

/// What one cut install changed.
#[derive(Debug, Clone, PartialEq, Eq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub struct EdgeCutInstall {
    pub collection: String,
    pub cut: i64,
    /// Whether this install recorded the cut. Installing a recorded cut
    /// again changes nothing.
    pub inserted: bool,
    /// The summary row the install replaced, `None` when it replaced none.
    pub prior_summary: Option<Vec<u8>>,
    /// Every edge whose current state the cut changed.
    pub flips: Vec<EdgeFlip>,
}

/// The versions of one edge, ascending, as `(system_from, applied, bytes)`.
type Versions = Vec<(i64, i64, Vec<u8>)>;

impl EdgeStore {
    /// Record the cut of `collection` at `cut`, the ordinal of the TRUNCATE's
    /// Calvin transaction, in one transaction.
    ///
    /// Every share of one TRUNCATE on this store records the same cut, so an
    /// install of a cut already recorded changes nothing.
    pub fn install_edge_cut(
        &self,
        db: DatabaseId,
        tid: TenantId,
        collection: &str,
        cut: i64,
    ) -> crate::Result<EdgeCutInstall> {
        let key = cut_key(collection, cut)?;
        let d = db.as_u64();
        let t = tid.as_u64();
        let mut install = EdgeCutInstall {
            collection: collection.to_string(),
            cut,
            inserted: false,
            prior_summary: None,
            flips: Vec::new(),
        };
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("begin_write", e))?;
        {
            let mut visibility = write_visibility(&write_txn)?;
            let recorded = visibility
                .cuts
                .get((d, t, key.as_str()))
                .map_err(|e| redb_err("read edge cut", e))?
                .is_some();
            if !recorded {
                let newest = visibility.cut_at(d, t, collection, i64::MAX)?;
                // A newer cut already hides everything this one hides, so
                // only a cut above every recorded one changes the current
                // state.
                if newest.is_none_or(|newest| newest < cut) {
                    install.flips =
                        cut_flips(&write_txn, &visibility, db, tid, collection, newest, cut)?;
                }
                visibility
                    .cuts
                    .insert((d, t, key.as_str()), ())
                    .map_err(|e| redb_err("insert edge cut", e))?;
                install.inserted = true;
            }
        }
        if !install.inserted {
            write_txn
                .abort()
                .map_err(|e| redb_err("abort edge cut", e))?;
            return Ok(install);
        }
        if !install.flips.is_empty() {
            install.prior_summary = mark_summary_for_scan(&write_txn, d, t, collection)?;
        }
        write_txn
            .commit()
            .map_err(|e| redb_err("commit edge cut", e))?;
        Ok(install)
    }

    /// Remove what `install` recorded, for a rollback: the cut, and the
    /// summary row it replaced.
    pub fn remove_edge_cut(
        &self,
        db: DatabaseId,
        tid: TenantId,
        install: &EdgeCutInstall,
    ) -> crate::Result<()> {
        if !install.inserted {
            return Ok(());
        }
        let key = cut_key(&install.collection, install.cut)?;
        let d = db.as_u64();
        let t = tid.as_u64();
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("begin_write", e))?;
        {
            let mut visibility = write_visibility(&write_txn)?;
            visibility
                .cuts
                .remove((d, t, key.as_str()))
                .map_err(|e| redb_err("remove edge cut", e))?;
            if let Some(prior) = &install.prior_summary {
                let summary = summary_key(&install.collection);
                let mut stats = write_txn
                    .open_table(GRAPH_STATS)
                    .map_err(|e| redb_err("open graph_stats", e))?;
                stats
                    .insert((d, t, summary.as_str()), prior.as_slice())
                    .map_err(|e| redb_err("restore graph summary", e))?;
            }
        }
        write_txn
            .commit()
            .map_err(|e| redb_err("commit edge cut removal", e))
    }
}

/// The edges of `collection` whose current state changes when the newest
/// cut moves from `newest` to `cut`.
fn cut_flips(
    write_txn: &WriteTransaction,
    visibility: &WriteVisibility<'_>,
    db: DatabaseId,
    tid: TenantId,
    collection: &str,
    newest: Option<i64>,
    cut: i64,
) -> crate::Result<Vec<EdgeFlip>> {
    let d = db.as_u64();
    let t = tid.as_u64();
    let prefix = format!("{collection}\x00");
    let edges = write_txn
        .open_table(EDGES)
        .map_err(|e| redb_err("open edges", e))?;
    let range = edges
        .range((d, t, prefix.as_str())..)
        .map_err(|e| redb_err("edge cut range", e))?;
    let mut bases: BTreeMap<(String, String, String, String), Versions> = BTreeMap::new();
    for entry in range {
        let (key, value) = entry.map_err(|e| redb_err("edge cut iter", e))?;
        let (kd, kt, composite) = key.value();
        if kd != d || kt != t || !composite.starts_with(&prefix) {
            break;
        }
        let Some((_, src, label, dst, edge_id, system_from)) = parse_versioned_edge_key(composite)
        else {
            continue;
        };
        let applied = visibility.applied_at(d, t, composite, system_from)?;
        bases
            .entry((
                src.to_string(),
                label.to_string(),
                dst.to_string(),
                edge_id.to_string(),
            ))
            .or_default()
            .push((system_from, applied, value.value().to_vec()));
    }

    let visible_under = |versions: &Versions, cut: Option<i64>| {
        versions
            .iter()
            .rev()
            .find(|(_, applied, _)| cut.is_none_or(|cut| *applied >= cut))
            .map(|(system_from, _, bytes)| (*system_from, bytes.clone()))
    };
    let mut flips = Vec::new();
    for ((src, label, dst, edge_id), mut versions) in bases {
        versions.sort_by_key(|(sys, _, _)| *sys);
        let before = live_properties(visible_under(&versions, newest))?;
        let after = live_properties(visible_under(&versions, Some(cut)))?;
        if before != after {
            flips.push(EdgeFlip {
                src,
                label,
                dst,
                edge_id,
                before,
                after,
            });
        }
    }
    Ok(flips)
}

/// Mark the summary row of `collection` for an exact scan, and return the
/// row it replaced. A collection with no summary row is scanned already.
fn mark_summary_for_scan(
    write_txn: &WriteTransaction,
    db: u64,
    tid: u64,
    collection: &str,
) -> crate::Result<Option<Vec<u8>>> {
    let key = summary_key(collection);
    let mut stats = write_txn
        .open_table(GRAPH_STATS)
        .map_err(|e| redb_err("open graph_stats", e))?;
    let prior = stats
        .get((db, tid, key.as_str()))
        .map_err(|e| redb_err("read graph summary", e))?
        .map(|row| row.value().to_vec());
    let Some(prior) = prior else {
        return Ok(None);
    };
    let mut summary = SummaryRow::decode(&prior)?;
    if summary.ownership_version == 0 {
        return Ok(None);
    }
    summary.ownership_version = 0;
    stats
        .insert((db, tid, key.as_str()), summary.encode()?.as_slice())
        .map_err(|e| redb_err("mark graph summary for scan", e))?;
    Ok(Some(prior))
}

#[cfg(test)]
#[path = "cut_tests.rs"]
mod tests;
