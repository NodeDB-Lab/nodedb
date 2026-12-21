// SPDX-License-Identifier: BUSL-1.1

//! Current-state scan + Ceiling-backed lookups and raw insert (snapshot restore).

use std::collections::HashMap;

use nodedb_types::{DatabaseId, TenantId};
use redb::{ReadableDatabase, ReadableTable};

use super::home_bytes::EdgeStorageDelta;
use super::storage_bytes::{EDGE_COUNTER, insert_applied_row, insert_edge_row};
use super::store::{
    BaseKey, EDGES, Edge, EdgeRecord, EdgeStore, REVERSE_EDGES, TenantBaseKey, redb_err,
};
use super::temporal::keys::{is_legacy_versioned_edge_key, legacy_versioned_edge_key};
use super::temporal::visibility::{
    EDGE_APPLIED, EDGE_CUTS, cut_key, parse_cut_key, read_visibility,
};
use super::temporal::{
    EdgeRef, EdgeValuePayload, is_sentinel, parse_versioned_edge_key, versioned_edge_key_with_id,
};

/// A tenant's edge records in one database, as a snapshot captures them.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct TenantEdgeScan {
    /// Every forward version no TRUNCATE hides from a current read, as
    /// `(versioned key, raw value)`. A backup carries these alone.
    pub visible: Vec<(String, Vec<u8>)>,
    /// Every forward version a TRUNCATE hides from a current read. A read
    /// as of an earlier system time can still reach one, so a Raft snapshot
    /// carries them with the cuts and applied ordinals.
    pub hidden: Vec<(String, Vec<u8>)>,
    /// Every cut, as `(collection, ordinal)`.
    pub cuts: Vec<(String, i64)>,
    /// Every applied ordinal, under its version's forward versioned key.
    pub applied: Vec<(String, i64)>,
}

impl EdgeStore {
    /// Scan every forward record, cut and applied ordinal belonging to a
    /// tenant. Used by snapshot export.
    pub fn scan_edges_for_tenant(&self, db: u64, tid: TenantId) -> crate::Result<TenantEdgeScan> {
        let t = tid.as_u64();
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| redb_err("begin_read", e))?;
        let table = read_txn
            .open_table(EDGES)
            .map_err(|e| redb_err("open edges", e))?;
        let mut visibility = read_visibility(&read_txn)?;

        let mut scan = TenantEdgeScan::default();
        let range = table
            .range((db, t, "")..(db, t + 1, ""))
            .map_err(|e| redb_err("edge range", e))?;
        for entry in range {
            let (key, value) = entry.map_err(|e| redb_err("edge entry", e))?;
            let composite = key.value().2;
            let record = (composite.to_string(), value.value().to_vec());
            let hidden = match parse_versioned_edge_key(composite) {
                Some((coll, _, _, _, _, sys)) => {
                    visibility.hidden(db, t, coll, composite, sys, i64::MAX)?
                }
                None => false,
            };
            if hidden {
                scan.hidden.push(record);
            } else {
                scan.visible.push(record);
            }
        }
        for entry in visibility
            .cuts
            .range((db, t, "")..(db, t + 1, ""))
            .map_err(|e| redb_err("edge cut range", e))?
        {
            let (key, _) = entry.map_err(|e| redb_err("edge cut entry", e))?;
            if let Some((collection, cut)) = parse_cut_key(key.value().2) {
                scan.cuts.push((collection.to_string(), cut));
            }
        }
        for entry in visibility
            .applied
            .range((db, t, "")..(db, t + 1, ""))
            .map_err(|e| redb_err("edge applied range", e))?
        {
            let (key, applied) = entry.map_err(|e| redb_err("edge applied entry", e))?;
            scan.applied
                .push((key.value().2.to_string(), applied.value()));
        }
        Ok(scan)
    }

    /// Scan every forward edge across all tenants in current-state,
    /// yielding `(DatabaseId, TenantId, collection, src, label, dst, edge_id, properties)`.
    /// Tombstoned and erased versions are skipped; only the Ceiling resolution
    /// at `system_as_of` is returned per base. `None` means "current state"
    /// (ordinal = `i64::MAX`).
    pub fn scan_all_edges_decoded(
        &self,
        system_as_of: Option<i64>,
    ) -> crate::Result<Vec<EdgeRecord>> {
        let cutoff = system_as_of.unwrap_or(i64::MAX);
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| redb_err("begin_read", e))?;
        let table = read_txn
            .open_table(EDGES)
            .map_err(|e| redb_err("open edges", e))?;
        let mut visibility = read_visibility(&read_txn)?;

        let mut latest: HashMap<TenantBaseKey, (i64, Vec<u8>)> = HashMap::new();
        for entry in table.iter().map_err(|e| redb_err("iter", e))? {
            let (k, v) = entry.map_err(|e| redb_err("iter entry", e))?;
            let (db, t, composite) = k.value();
            let Some((coll, src, label, dst, edge_id, sys)) = parse_versioned_edge_key(composite)
            else {
                continue;
            };
            if !visibility.visible_at(db, t, coll, composite, sys, cutoff)? {
                continue;
            }
            let base: TenantBaseKey = (
                db,
                t,
                coll.to_string(),
                src.to_string(),
                label.to_string(),
                dst.to_string(),
                edge_id.to_string(),
            );
            let bytes = v.value().to_vec();
            latest
                .entry(base)
                .and_modify(|(cur_sys, cur_val)| {
                    if sys > *cur_sys {
                        *cur_sys = sys;
                        *cur_val = bytes.clone();
                    }
                })
                .or_insert((sys, bytes));
        }

        let mut out = Vec::with_capacity(latest.len());
        for ((db, t, coll, src, label, dst, edge_id), (_sys, bytes)) in latest {
            if is_sentinel(&bytes) {
                continue;
            }
            out.push((
                DatabaseId::new(db),
                TenantId::new(t),
                coll,
                src,
                label,
                dst,
                edge_id,
                EdgeValuePayload::decode(&bytes)?.properties,
            ));
        }
        Ok(out)
    }

    /// Insert a raw edge record (for snapshot restore). Takes the tenant +
    /// versioned composite key + raw value bytes (payload or sentinel).
    ///
    /// The composite key must already include the `{system_from:020}` suffix.
    /// Reverse-index mirror is maintained with matching 5-vs-6 part shape.
    pub fn put_edge_raw(
        &self,
        db: u64,
        tid: TenantId,
        composite_key: &str,
        value: &[u8],
    ) -> crate::Result<()> {
        let t = tid.as_u64();
        let (collection, src, label, dst, edge_id, sys) =
            parse_versioned_edge_key(composite_key).ok_or_else(|| crate::Error::BadRequest {
                detail: format!("put_edge_raw: malformed versioned key {composite_key:?}"),
            })?;
        let rev_key = if is_legacy_versioned_edge_key(composite_key) {
            legacy_versioned_edge_key(collection, dst, label, src, sys)?
        } else {
            versioned_edge_key_with_id(collection, dst, label, src, edge_id, sys)?
        };
        let rev_value: &[u8] = if is_sentinel(value) { value } else { &[] };

        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("begin_write", e))?;
        let mut delta = EdgeStorageDelta::default();
        {
            let mut edges = write_txn
                .open_table(EDGES)
                .map_err(|e| redb_err("open edges", e))?;
            insert_edge_row(
                &mut edges,
                (db, t, composite_key),
                value,
                &mut delta,
                "insert edge",
            )?;
            let mut rev_t = write_txn
                .open_table(REVERSE_EDGES)
                .map_err(|e| redb_err("open reverse", e))?;
            insert_edge_row(
                &mut rev_t,
                (db, t, rev_key.as_str()),
                rev_value,
                &mut delta,
                "insert reverse",
            )?;
        }
        delta.apply(&write_txn, EDGE_COUNTER)?;
        write_txn.commit().map_err(|e| redb_err("commit edge", e))?;
        Ok(())
    }

    /// Insert a raw cut of `collection` at `cut` (for snapshot restore). The
    /// snapshot's versions install with [`Self::put_edge_raw`], and the cuts
    /// and applied ordinals with them, so every read resolves as it did on
    /// the snapshot's source.
    pub fn put_edge_cut_raw(
        &self,
        db: u64,
        tid: TenantId,
        collection: &str,
        cut: i64,
    ) -> crate::Result<()> {
        let key = cut_key(collection, cut)?;
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("begin_write", e))?;
        {
            let mut cuts = write_txn
                .open_table(EDGE_CUTS)
                .map_err(|e| redb_err("open edge_cuts", e))?;
            cuts.insert((db, tid.as_u64(), key.as_str()), ())
                .map_err(|e| redb_err("insert edge cut", e))?;
        }
        write_txn
            .commit()
            .map_err(|e| redb_err("commit edge cut", e))
    }

    /// Insert a raw applied ordinal for the version under `composite_key`
    /// (for snapshot restore). See [`Self::put_edge_cut_raw`].
    pub fn put_edge_applied_raw(
        &self,
        db: u64,
        tid: TenantId,
        composite_key: &str,
        applied: i64,
    ) -> crate::Result<()> {
        if parse_versioned_edge_key(composite_key).is_none() {
            return Err(crate::Error::BadRequest {
                detail: format!("put_edge_applied_raw: malformed versioned key {composite_key:?}"),
            });
        }
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("begin_write", e))?;
        let mut delta = EdgeStorageDelta::default();
        {
            let mut table = write_txn
                .open_table(EDGE_APPLIED)
                .map_err(|e| redb_err("open edge_applied", e))?;
            insert_applied_row(
                &mut table,
                (db, tid.as_u64(), composite_key),
                applied,
                &mut delta,
                "insert edge applied ordinal",
            )?;
        }
        delta.apply(&write_txn, EDGE_COUNTER)?;
        write_txn
            .commit()
            .map_err(|e| redb_err("commit edge applied ordinal", e))
    }

    /// Get a simple edge's (`edge_id = ""`) current-state properties. `None` if no live version.
    pub fn get_edge(
        &self,
        db: u64,
        tid: TenantId,
        collection: &str,
        src: &str,
        label: &str,
        dst: &str,
    ) -> crate::Result<Option<Vec<u8>>> {
        self.get_edge_with_id(db, tid, collection, src, label, dst, "")
    }

    /// Get a specific edge's (`(src, label, dst, edge_id)`) current-state properties.
    #[allow(clippy::too_many_arguments)]
    pub fn get_edge_with_id(
        &self,
        db: u64,
        tid: TenantId,
        collection: &str,
        src: &str,
        label: &str,
        dst: &str,
        edge_id: &str,
    ) -> crate::Result<Option<Vec<u8>>> {
        self.ceiling_resolve_edge(
            EdgeRef::new(DatabaseId::new(db), tid, collection, src, label, dst).with_id(edge_id),
            i64::MAX,
            None,
        )
    }

    /// Scan forward edges under a tenant with a base-key prefix, applying
    /// current-state semantics: yields exactly one `Edge` per base that has
    /// a live latest version. Used by `neighbors_out` and friends.
    pub(super) fn scan_edges_with_prefix<F>(
        &self,
        db: u64,
        tid: TenantId,
        prefix: &str,
        mut make_edge: F,
    ) -> crate::Result<Vec<Edge>>
    where
        F: FnMut(&str, &str, &str, &str, &str) -> Edge,
    {
        let t = tid.as_u64();
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| redb_err("begin_read", e))?;
        let table = read_txn
            .open_table(EDGES)
            .map_err(|e| redb_err("open edges", e))?;
        let mut visibility = read_visibility(&read_txn)?;

        let mut latest: HashMap<BaseKey, (i64, Vec<u8>)> = HashMap::new();

        let range = table
            .range((db, t, prefix)..)
            .map_err(|e| redb_err("range", e))?;

        for entry in range {
            let (key, val) = entry.map_err(|e| redb_err("iter", e))?;
            let (kd, kt, composite) = key.value();
            if kd != db || kt != t || !composite.starts_with(prefix) {
                break;
            }
            let Some((coll, src, label, dst, edge_id, sys)) = parse_versioned_edge_key(composite)
            else {
                continue;
            };
            if !visibility.visible_at(db, t, coll, composite, sys, i64::MAX)? {
                continue;
            }
            let base = (
                coll.to_string(),
                src.to_string(),
                label.to_string(),
                dst.to_string(),
                edge_id.to_string(),
            );
            let bytes = val.value().to_vec();
            latest
                .entry(base)
                .and_modify(|(cur_sys, cur_val)| {
                    if sys > *cur_sys {
                        *cur_sys = sys;
                        *cur_val = bytes.clone();
                    }
                })
                .or_insert((sys, bytes));
        }

        let mut edges = Vec::with_capacity(latest.len());
        for ((coll, src, label, dst, edge_id), (_sys, bytes)) in latest {
            if is_sentinel(&bytes) {
                continue;
            }
            let mut edge = make_edge(&coll, &src, &label, &dst, &edge_id);
            edge.properties = EdgeValuePayload::decode(&bytes)?.properties;
            edges.push(edge);
        }
        Ok(edges)
    }
}

#[cfg(test)]
#[path = "scan_tests.rs"]
mod tests;
