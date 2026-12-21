// SPDX-License-Identifier: BUSL-1.1

//! Counter maintenance helpers: `increment_counts` and `decrement_counts`.
//!
//! Both functions accept a `&redb::WriteTransaction` opened by the caller and
//! operate fully within that transaction — no second transaction is opened.
//! Atomicity is preserved: either the EDGES write and the GRAPH_STATS update
//! both commit, or neither does.
//!
//! The version writer calls them when a write flips the edge's current
//! state, which it resolves inside the same write transaction.

use redb::{ReadableTable, WriteTransaction};

use crate::engine::graph::edge_store::store::redb_err;

use super::table::{GRAPH_STATS, LabelRow, NodeRow, SummaryRow, label_key, node_key, summary_key};

/// Identity of a base edge `(tid, collection, src, label, dst)` under a
/// database, used to probe/maintain the GRAPH_STATS counters for it.
#[derive(Debug, Clone, Copy)]
pub struct EdgeStatsKey<'a> {
    pub db: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub label: &'a str,
    pub src: &'a str,
    pub dst: &'a str,
}

// ── Insert path ───────────────────────────────────────────────────────────────

/// Count one more live edge for `key`: `summary.edge_count`,
/// `label[label].count` (creating the row and bumping
/// `summary.distinct_label_count` if new), and `node[src].refcount` +
/// `node[dst].refcount` (bumping `summary.distinct_node_count` per new node).
pub fn increment_counts(write_txn: &WriteTransaction, key: EdgeStatsKey<'_>) -> crate::Result<()> {
    let EdgeStatsKey {
        db,
        tid,
        collection,
        label,
        src,
        dst,
    } = key;
    let mut stats = write_txn
        .open_table(GRAPH_STATS)
        .map_err(|e| redb_err("open graph_stats (increment)", e))?;

    // --- summary row ---
    let skey = summary_key(collection);
    let mut summary = read_summary(&stats, db, tid, &skey)?;

    summary.edge_count = summary.edge_count.saturating_add(1);

    // --- label row ---
    let lkey = label_key(collection, label);
    let lrow = read_label_opt(&stats, db, tid, &lkey)?;
    let new_label_count = match lrow {
        None => {
            summary.distinct_label_count = summary.distinct_label_count.saturating_add(1);
            1u64
        }
        Some(r) => r.count.saturating_add(1),
    };
    stats
        .insert(
            (db, tid, lkey.as_str()),
            LabelRow {
                count: new_label_count,
            }
            .encode()?
            .as_slice(),
        )
        .map_err(|e| redb_err("insert label row", e))?;

    // --- node rows (src and dst; handle self-loop: only one row) ---
    increment_node(&mut stats, db, tid, collection, src, &mut summary)?;
    if src != dst {
        increment_node(&mut stats, db, tid, collection, dst, &mut summary)?;
    }

    // Write summary last so all increments are already done.
    stats
        .insert((db, tid, skey.as_str()), summary.encode()?.as_slice())
        .map_err(|e| redb_err("insert summary row", e))?;

    Ok(())
}

// ── Delete path ───────────────────────────────────────────────────────────────

/// Count one live edge fewer for `key`: `summary.edge_count`,
/// `label[label].count` (deleting the row and decrementing
/// `summary.distinct_label_count` when count reaches zero), and
/// `node[src].refcount` + `node[dst].refcount` (deleting the node row and
/// decrementing `summary.distinct_node_count` when refcount reaches zero).
/// The exact inverse of [`increment_counts`].
pub fn decrement_counts(write_txn: &WriteTransaction, key: EdgeStatsKey<'_>) -> crate::Result<()> {
    let EdgeStatsKey {
        db,
        tid,
        collection,
        label,
        src,
        dst,
    } = key;
    let mut stats = write_txn
        .open_table(GRAPH_STATS)
        .map_err(|e| redb_err("open graph_stats (decrement)", e))?;

    let skey = summary_key(collection);
    let mut summary = read_summary(&stats, db, tid, &skey)?;

    summary.edge_count = summary.edge_count.saturating_sub(1);

    // --- label row ---
    let lkey = label_key(collection, label);
    let lrow = read_label_opt(&stats, db, tid, &lkey)?;
    if let Some(r) = lrow {
        let new_count = r.count.saturating_sub(1);
        if new_count == 0 {
            stats
                .remove((db, tid, lkey.as_str()))
                .map_err(|e| redb_err("remove label row", e))?;
            summary.distinct_label_count = summary.distinct_label_count.saturating_sub(1);
        } else {
            stats
                .insert(
                    (db, tid, lkey.as_str()),
                    LabelRow { count: new_count }.encode()?.as_slice(),
                )
                .map_err(|e| redb_err("update label row", e))?;
        }
    }

    // --- node rows ---
    decrement_node(&mut stats, db, tid, collection, src, &mut summary)?;
    if src != dst {
        decrement_node(&mut stats, db, tid, collection, dst, &mut summary)?;
    }

    stats
        .insert((db, tid, skey.as_str()), summary.encode()?.as_slice())
        .map_err(|e| redb_err("update summary row", e))?;

    Ok(())
}

// ── Internal helpers ──────────────────────────────────────────────────────────

fn read_summary(
    stats: &redb::Table<'_, (u64, u64, &str), &[u8]>,
    db: u64,
    tid: u64,
    skey: &str,
) -> crate::Result<SummaryRow> {
    match stats
        .get((db, tid, skey))
        .map_err(|e| redb_err("read summary row", e))?
    {
        Some(g) => SummaryRow::decode(g.value()),
        None => Ok(SummaryRow::zero()),
    }
}

fn read_label_opt(
    stats: &redb::Table<'_, (u64, u64, &str), &[u8]>,
    db: u64,
    tid: u64,
    lkey: &str,
) -> crate::Result<Option<LabelRow>> {
    match stats
        .get((db, tid, lkey))
        .map_err(|e| redb_err("read label row", e))?
    {
        Some(g) => Ok(Some(LabelRow::decode(g.value())?)),
        None => Ok(None),
    }
}

fn increment_node(
    stats: &mut redb::Table<'_, (u64, u64, &str), &[u8]>,
    db: u64,
    tid: u64,
    collection: &str,
    node_id: &str,
    summary: &mut SummaryRow,
) -> crate::Result<()> {
    let nkey = node_key(collection, node_id);
    let existing_bytes: Option<Vec<u8>> = {
        let guard = stats
            .get((db, tid, nkey.as_str()))
            .map_err(|e| redb_err("read node row", e))?;
        guard.map(|g| g.value().to_vec())
    };
    let new_refcount = match existing_bytes {
        None => {
            summary.distinct_node_count = summary.distinct_node_count.saturating_add(1);
            1u32
        }
        Some(b) => NodeRow::decode(&b)?.refcount.saturating_add(1),
    };
    stats
        .insert(
            (db, tid, nkey.as_str()),
            NodeRow {
                refcount: new_refcount,
            }
            .encode()?
            .as_slice(),
        )
        .map_err(|e| redb_err("insert node row", e))?;
    Ok(())
}

fn decrement_node(
    stats: &mut redb::Table<'_, (u64, u64, &str), &[u8]>,
    db: u64,
    tid: u64,
    collection: &str,
    node_id: &str,
    summary: &mut SummaryRow,
) -> crate::Result<()> {
    let nkey = node_key(collection, node_id);
    let existing_bytes: Option<Vec<u8>> = {
        let guard = stats
            .get((db, tid, nkey.as_str()))
            .map_err(|e| redb_err("read node row", e))?;
        guard.map(|g| g.value().to_vec())
    };
    if let Some(b) = existing_bytes {
        let current = NodeRow::decode(&b)?.refcount;
        if current <= 1 {
            stats
                .remove((db, tid, nkey.as_str()))
                .map_err(|e| redb_err("remove node row", e))?;
            summary.distinct_node_count = summary.distinct_node_count.saturating_sub(1);
        } else {
            stats
                .insert(
                    (db, tid, nkey.as_str()),
                    NodeRow {
                        refcount: current - 1,
                    }
                    .encode()?
                    .as_slice(),
                )
                .map_err(|e| redb_err("update node row", e))?;
        }
    }
    Ok(())
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
#[path = "update_tests.rs"]
mod tests;
