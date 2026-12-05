// SPDX-License-Identifier: BUSL-1.1

//! Edges at a bitemporal cut, read by a range scan over one collection's
//! key prefix, or over every collection of a tenant.

use std::collections::BTreeMap;

use redb::{ReadableDatabase, ReadableTable};

use nodedb_types::{Surrogate, TenantId};

use super::keys::{is_gdpr_erasure, is_tombstone, parse_versioned_edge_key};
use super::payload::EdgeValuePayload;
use super::visibility::read_visibility;
use crate::engine::graph::edge_store::store::{EDGES, EdgeStore, redb_err};

/// One edge of a collection at a cut: the version it resolves to there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CutEdge {
    /// The collection the edge belongs to.
    pub collection: String,
    pub src: String,
    pub label: String,
    pub dst: String,
    /// Optional parallel edge identifier (`""` for default simple edges).
    pub edge_id: String,
    pub properties: Vec<u8>,
    /// The source endpoint's identity the version recorded.
    pub src_surrogate: Option<Surrogate>,
    /// The destination endpoint's identity the version recorded.
    pub dst_surrogate: Option<Surrogate>,
}

type BaseKey5 = (String, String, String, String, String);

struct StoredCutVersion {
    system_from: i64,
    bytes: Vec<u8>,
}

impl EdgeStore {
    /// The edges of `collection` live at `cutoff_ordinal`, optionally one
    /// label only, in key order. Each carries the endpoint identities its
    /// resolved version recorded.
    ///
    /// Each base edge resolves as [`EdgeStore::ceiling_resolve_edge`] does:
    /// the newest version at or below the cutoff that no TRUNCATE hides. A
    /// tombstone or GDPR erasure leaves the edge out. With `valid_at_ms`, a
    /// payload whose valid time does not contain it is passed over for the
    /// next older version.
    pub fn scan_collection_as_of(
        &self,
        db: u64,
        tid: TenantId,
        collection: &str,
        label: Option<&str>,
        cutoff_ordinal: i64,
        valid_at_ms: Option<i64>,
    ) -> crate::Result<Vec<CutEdge>> {
        self.scan_as_of(
            db,
            tid,
            Some(collection),
            label,
            cutoff_ordinal,
            valid_at_ms,
        )
    }

    /// The edges of every collection of `(db, tid)` live at
    /// `cutoff_ordinal`, in key order. Each base edge resolves as
    /// [`EdgeStore::scan_collection_as_of`] resolves it.
    pub fn scan_tenant_as_of(
        &self,
        db: u64,
        tid: TenantId,
        cutoff_ordinal: i64,
        valid_at_ms: Option<i64>,
    ) -> crate::Result<Vec<CutEdge>> {
        self.scan_as_of(db, tid, None, None, cutoff_ordinal, valid_at_ms)
    }

    /// The edges of `collection`, or of every collection when `None`, live
    /// at `cutoff_ordinal`.
    fn scan_as_of(
        &self,
        db: u64,
        tid: TenantId,
        collection: Option<&str>,
        label: Option<&str>,
        cutoff_ordinal: i64,
        valid_at_ms: Option<i64>,
    ) -> crate::Result<Vec<CutEdge>> {
        if cutoff_ordinal < 0 {
            return Err(crate::Error::BadRequest {
                detail: format!("edge scan at a cut: negative system-time cutoff {cutoff_ordinal}"),
            });
        }
        let t = tid.as_u64();
        let prefix = collection.map_or_else(String::new, |c| format!("{c}\x00"));
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| redb_err("begin_read", e))?;
        let table = read_txn
            .open_table(EDGES)
            .map_err(|e| redb_err("open edges", e))?;
        let mut visibility = read_visibility(&read_txn)?;

        // Group by 5-tuple so interleaved legacy 5-part and 6-part keys stay grouped by edge.
        let mut groups: BTreeMap<BaseKey5, Vec<StoredCutVersion>> = BTreeMap::new();
        let range = table
            .range((db, t, prefix.as_str())..)
            .map_err(|e| redb_err("collection edge range", e))?;
        for entry in range {
            let (key, value) = entry.map_err(|e| redb_err("collection edge entry", e))?;
            let (kd, kt, composite) = key.value();
            if kd != db || kt != t || !composite.starts_with(&prefix) {
                break;
            }
            let Some((coll, src, edge_label, dst, edge_id, sys)) =
                parse_versioned_edge_key(composite)
            else {
                continue;
            };
            if label.is_some_and(|wanted| wanted != edge_label) {
                continue;
            }
            if !visibility.visible_at(db, t, coll, composite, sys, cutoff_ordinal)? {
                continue;
            }
            groups
                .entry((
                    coll.to_string(),
                    src.to_string(),
                    edge_label.to_string(),
                    dst.to_string(),
                    edge_id.to_string(),
                ))
                .or_default()
                .push(StoredCutVersion {
                    system_from: sys,
                    bytes: value.value().to_vec(),
                });
        }

        let mut out = Vec::new();
        for ((coll, src, edge_label, dst, edge_id), mut versions) in groups {
            versions.sort_by_key(|v| v.system_from);
            let mut resolved: Option<EdgeValuePayload> = None;
            for version in versions {
                if is_tombstone(&version.bytes) || is_gdpr_erasure(&version.bytes) {
                    resolved = None;
                    continue;
                }
                let payload = EdgeValuePayload::decode(&version.bytes)?;
                let valid = valid_at_ms
                    .is_none_or(|vt| payload.valid_from_ms <= vt && vt < payload.valid_until_ms);
                if valid {
                    resolved = Some(payload);
                }
            }
            if let Some(payload) = resolved {
                out.push(CutEdge {
                    collection: coll,
                    src_surrogate: payload.src(),
                    dst_surrogate: payload.dst(),
                    src,
                    label: edge_label,
                    dst,
                    edge_id,
                    properties: payload.properties,
                });
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::super::keys::EdgeRef;
    use super::*;
    use nodedb_types::DatabaseId;

    const T: TenantId = TenantId::new(1);
    const DB: DatabaseId = DatabaseId::DEFAULT;
    const D: u64 = 0;

    fn make_store() -> (EdgeStore, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = EdgeStore::open(&dir.path().join("graph.redb")).expect("open store");
        (store, dir)
    }

    fn put(store: &EdgeStore, coll: &str, src: &str, dst: &str, ord: i64, valid: (i64, i64)) {
        store
            .put_edge_versioned(
                EdgeRef::new(DB, T, coll, src, "L", dst),
                b"p",
                ord,
                valid.0,
                valid.1,
            )
            .expect("put edge");
    }

    fn pairs(records: &[CutEdge]) -> Vec<(String, String)> {
        records
            .iter()
            .map(|r| (r.src.clone(), r.dst.clone()))
            .collect()
    }

    #[test]
    fn a_cutoff_reads_the_versions_live_at_it() {
        let (store, _dir) = make_store();
        put(&store, "g", "a", "b", 100, (0, i64::MAX));
        put(&store, "g", "a", "c", 200, (0, i64::MAX));
        store
            .soft_delete_edge(EdgeRef::new(DB, T, "g", "a", "L", "b"), 300)
            .expect("delete");
        let at = |cut| {
            pairs(
                &store
                    .scan_collection_as_of(D, T, "g", None, cut, None)
                    .expect("scan"),
            )
        };
        assert_eq!(at(150), vec![("a".into(), "b".into())]);
        assert_eq!(
            at(250),
            vec![("a".into(), "b".into()), ("a".into(), "c".into())]
        );
        assert_eq!(at(350), vec![("a".into(), "c".into())]);
    }

    #[test]
    fn only_the_named_collection_and_tenant_are_read() {
        let (store, _dir) = make_store();
        put(&store, "g", "a", "b", 100, (0, i64::MAX));
        put(&store, "g2", "x", "y", 100, (0, i64::MAX));
        put(&store, "h", "p", "q", 100, (0, i64::MAX));
        store
            .put_edge_versioned(
                EdgeRef::new(DB, TenantId::new(2), "g", "m", "L", "n"),
                b"p",
                100,
                0,
                i64::MAX,
            )
            .expect("put other tenant");
        let records = store
            .scan_collection_as_of(D, T, "g", None, i64::MAX, None)
            .expect("scan");
        assert_eq!(pairs(&records), vec![("a".into(), "b".into())]);
    }

    #[test]
    fn a_cut_carries_the_identities_its_version_recorded() {
        let (store, _dir) = make_store();
        store
            .put_edge_versioned(
                EdgeRef::new(DB, T, "g", "a", "L", "b")
                    .with_surrogates(Surrogate::new(10), Surrogate::new(20)),
                b"p",
                100,
                0,
                i64::MAX,
            )
            .expect("put edge");
        store
            .soft_delete_edge(EdgeRef::new(DB, T, "g", "a", "L", "b"), 200)
            .expect("delete");
        let records = store
            .scan_collection_as_of(D, T, "g", None, 150, None)
            .expect("scan");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].src_surrogate, Some(Surrogate::new(10)));
        assert_eq!(records[0].dst_surrogate, Some(Surrogate::new(20)));
        assert!(
            store
                .scan_collection_as_of(D, T, "g", None, 250, None)
                .expect("scan")
                .is_empty()
        );
    }

    #[test]
    fn valid_time_passes_over_versions_that_do_not_contain_it() {
        let (store, _dir) = make_store();
        put(&store, "g", "a", "b", 100, (10, 20));
        put(&store, "g", "a", "b", 200, (30, 40));
        put(&store, "g", "a", "c", 100, (10, 20));
        let at = |vt| {
            pairs(
                &store
                    .scan_collection_as_of(D, T, "g", None, i64::MAX, Some(vt))
                    .expect("scan"),
            )
        };
        assert_eq!(
            at(15),
            vec![("a".into(), "b".into()), ("a".into(), "c".into())]
        );
        assert_eq!(at(35), vec![("a".into(), "b".into())]);
        assert!(at(25).is_empty());
    }

    #[test]
    fn a_label_filter_keeps_only_that_label() {
        let (store, _dir) = make_store();
        put(&store, "g", "a", "b", 100, (0, i64::MAX));
        store
            .put_edge_versioned(
                EdgeRef::new(DB, T, "g", "a", "M", "c"),
                b"p",
                100,
                0,
                i64::MAX,
            )
            .expect("put");
        let records = store
            .scan_collection_as_of(D, T, "g", Some("M"), i64::MAX, None)
            .expect("scan");
        assert_eq!(pairs(&records), vec![("a".into(), "c".into())]);
    }

    #[test]
    fn a_negative_cutoff_is_refused() {
        let (store, _dir) = make_store();
        assert!(
            store
                .scan_collection_as_of(D, T, "g", None, -1, None)
                .is_err()
        );
    }
}
