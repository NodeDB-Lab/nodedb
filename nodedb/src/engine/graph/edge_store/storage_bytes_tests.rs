use std::collections::{BTreeMap, HashSet};
use std::path::Path;

use nodedb_types::id::VShardId;
use nodedb_types::{DatabaseId, TenantId};
use redb::{ReadableDatabase, ReadableTable};

use super::*;
use crate::engine::graph::edge_store::store::{EDGES, REVERSE_EDGES};
use crate::engine::graph::edge_store::temporal::visibility::EDGE_APPLIED;
use crate::engine::graph::edge_store::temporal::{EdgeRef, VersionStamp, versioned_edge_key};

/// Stored bytes per `(database, tenant, collection, low home, high home)`.
type Totals = BTreeMap<(u64, u64, String, u32, u32), u64>;

/// The scan's own home rule: a forward or applied key names `src` then
/// `dst`, a reverse key `dst` then `src`.
fn add(totals: &mut Totals, (d, t, composite): EdgeKey<'_>, value_len: usize) {
    let parts: Vec<&str> = composite.split('\x00').collect();
    let home = |node: &str| VShardId::from_key(node.as_bytes()).as_u32();
    let (a, b) = (home(parts[1]), home(parts[3]));
    let key = (d, t, parts[0].to_owned(), a.min(b), a.max(b));
    *totals.entry(key).or_default() += (16 + composite.len() + value_len) as u64;
}

/// Totals summed over home pairs, per `(database, tenant, collection)`.
fn per_collection(totals: &Totals) -> BTreeMap<(u64, u64, String), u64> {
    let mut out = BTreeMap::new();
    for ((d, t, c, _, _), bytes) in totals {
        *out.entry((*d, *t, c.clone())).or_default() += bytes;
    }
    out
}

/// The stored bytes of every counted table, by a full scan.
fn scan(store: &EdgeStore) -> Totals {
    let txn = store.db().begin_read().unwrap();
    let mut totals = Totals::new();
    for def in [EDGES, REVERSE_EDGES] {
        for entry in txn.open_table(def).unwrap().iter().unwrap() {
            let (k, v) = entry.unwrap();
            add(&mut totals, k.value(), v.value().len());
        }
    }
    for entry in txn.open_table(EDGE_APPLIED).unwrap().iter().unwrap() {
        let (k, _) = entry.unwrap();
        add(&mut totals, k.value(), 8);
    }
    totals
}

fn counted(store: &EdgeStore) -> Totals {
    store
        .storage_bytes_snapshot()
        .unwrap()
        .into_iter()
        .map(|row| {
            let key = (
                row.database_id.as_u64(),
                row.tenant_id.as_u64(),
                row.collection,
                row.homes.low,
                row.homes.high,
            );
            (key, row.bytes)
        })
        .collect()
}

fn assert_exact(store: &EdgeStore) {
    assert_eq!(counted(store), scan(store));
}

fn open(dir: &Path) -> EdgeStore {
    EdgeStore::open(&dir.join("graph.redb")).unwrap()
}

fn edge<'a>(db: u64, tid: u64, coll: &'a str, src: &'a str, dst: &'a str) -> EdgeRef<'a> {
    EdgeRef::new(DatabaseId::new(db), TenantId::new(tid), coll, src, "L", dst)
}

#[test]
fn a_key_names_its_collection_and_endpoint_homes() {
    let home = |node: &str| VShardId::from_key(node.as_bytes()).as_u32();
    let expected = EdgeHomes::of(home("a"), home("b"));
    assert_eq!(
        edge_scope_of("follows\x00a\x00L\x00b\x0001").unwrap(),
        ("follows", expected)
    );
    // A reverse key names the endpoints the other way round.
    assert_eq!(
        edge_scope_of("follows\x00b\x00L\x00a\x0001").unwrap(),
        ("follows", expected)
    );
    assert!(edge_scope_of("follows").is_err());
    assert!(edge_scope_of("follows\x00a\x00L").is_err());
}

/// An edge counts under its two endpoint homes, never under its
/// collection's home.
#[test]
fn an_edge_counts_under_its_endpoint_homes() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let (src, dst) = two_homes();
    store
        .put_edge_versioned(edge(0, 1, "follows", &src, &dst), b"p", 10, 0, i64::MAX)
        .unwrap();
    let home = |node: &str| VShardId::from_key(node.as_bytes()).as_u32();
    let homes = EdgeHomes::of(home(&src), home(&dst));
    let rows = store.storage_bytes_snapshot().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].homes, homes);
    assert_eq!(rows[0].homes.iter().count(), 2);
    assert_exact(&store);
}

/// Two node names whose key vShards differ.
fn two_homes() -> (String, String) {
    let home = |node: &str| VShardId::from_key(node.as_bytes());
    let src = "n0".to_owned();
    let dst = (1..)
        .map(|i| format!("n{i}"))
        .find(|n| home(n) != home(&src))
        .unwrap();
    (src, dst)
}

#[test]
fn edge_writes_and_purges_match_a_scan() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let e = edge(0, 1, "follows", "a", "b");
    store
        .put_edge_versioned(e, b"props", 10, 0, i64::MAX)
        .unwrap();
    assert_exact(&store);
    assert!(per_collection(&counted(&store))[&(0, 1, "follows".to_owned())] > 0);
    // A second apply of one version overwrites its key.
    store
        .put_edge_versioned(e, b"longer props", 10, 0, i64::MAX)
        .unwrap();
    assert_exact(&store);
    store.soft_delete_edge(e, 20).unwrap();
    assert_exact(&store);
    store.gdpr_erase_edge(e, 30).unwrap();
    assert_exact(&store);

    // A version applied at another ordinal stores an applied row.
    let stamp = VersionStamp {
        system_from: 40,
        applied: 35,
    };
    let written = store
        .put_edge_version_recorded(e, b"p", stamp, 0, i64::MAX, true)
        .unwrap();
    assert_exact(&store);
    store.remove_edge_version(e, &written).unwrap();
    assert_exact(&store);

    store
        .purge_edge_versions_below(0, TenantId::new(1), "follows", 25)
        .unwrap();
    assert_exact(&store);
    store
        .purge_collection(0, TenantId::new(1), "follows")
        .unwrap();
    assert_exact(&store);
    assert!(counted(&store).is_empty());
}

#[test]
fn raw_restores_and_homed_purges_match_a_scan() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let tid = TenantId::new(1);
    let key = versioned_edge_key("g", "a", "L", "b", 5).unwrap();
    store.put_edge_raw(0, tid, &key, b"raw").unwrap();
    store.put_edge_applied_raw(0, tid, &key, 3).unwrap();
    store.put_edge_applied_raw(0, tid, &key, 4).unwrap();
    assert_exact(&store);
    let every: HashSet<u32> = (0..VShardId::COUNT).collect();
    store.purge_homed(&every).unwrap();
    assert_exact(&store);
    assert!(counted(&store).is_empty());
}

#[test]
fn the_counter_survives_reopening_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let before = {
        let store = open(dir.path());
        store
            .put_edge_versioned(edge(0, 1, "follows", "a", "b"), b"p", 10, 0, i64::MAX)
            .unwrap();
        counted(&store)
    };
    assert!(!before.is_empty());
    let store = open(dir.path());
    assert_eq!(counted(&store), before);
    assert_exact(&store);
}

#[test]
fn tenants_databases_and_collections_stay_separate() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    for (d, t, c) in [(0, 1, "x"), (0, 2, "x"), (1, 1, "x"), (0, 1, "y")] {
        store
            .put_edge_versioned(edge(d, t, c, "a", "b"), b"p", 10, 0, i64::MAX)
            .unwrap();
    }
    let rows = per_collection(&counted(&store));
    assert_eq!(rows.len(), 4);
    assert_exact(&store);
    for collection in ["x", "y"] {
        store
            .purge_collection(0, TenantId::new(1), collection)
            .unwrap();
    }
    let after = per_collection(&counted(&store));
    assert_eq!(after.len(), 2);
    assert_eq!(
        after[&(0, 2, "x".to_owned())],
        rows[&(0, 2, "x".to_owned())]
    );
    assert_eq!(
        after[&(1, 1, "x".to_owned())],
        rows[&(1, 1, "x".to_owned())]
    );
    assert_exact(&store);
}

/// A small deterministic generator, so a failing sequence replays.
struct Lcg(u64);

impl Lcg {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

#[test]
fn a_random_sequence_keeps_the_counter_equal_to_a_scan() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let nodes = ["a", "b", "c"];
    let mut rng = Lcg(0xed6e);
    let mut sys = 1i64;
    for _ in 0..300 {
        sys += 1;
        let tenant = 1 + rng.below(2);
        let coll = ["x", "y"][rng.below(2) as usize];
        let src = nodes[rng.below(3) as usize];
        let dst = nodes[rng.below(3) as usize];
        let e = edge(0, tenant, coll, src, dst);
        match rng.below(6) {
            0 | 1 => {
                let props = vec![b'p'; rng.below(30) as usize];
                store
                    .put_edge_versioned(e, &props, sys, 0, i64::MAX)
                    .unwrap();
            }
            2 => store.soft_delete_edge(e, sys).unwrap(),
            3 => {
                let stamp = VersionStamp {
                    system_from: sys,
                    applied: sys - 1,
                };
                let written = store
                    .put_edge_version_recorded(e, b"p", stamp, 0, i64::MAX, true)
                    .unwrap();
                if rng.below(2) == 0 {
                    store.remove_edge_version(e, &written).unwrap();
                }
            }
            4 => {
                store
                    .purge_edge_versions_below(0, TenantId::new(tenant), coll, sys / 2)
                    .unwrap();
            }
            _ => {
                if rng.below(4) == 0 {
                    store
                        .purge_collection(0, TenantId::new(tenant), coll)
                        .unwrap();
                } else {
                    store.gdpr_erase_edge(e, sys).unwrap();
                }
            }
        }
        assert_exact(&store);
    }
}
