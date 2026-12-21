use nodedb_types::Surrogate;

use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{
    make_core_with_dir, make_default_task, point_put, task_with_vshard,
};
use crate::data::executor::handlers::graph::EdgePutParams;
use crate::engine::kv::KvPutParams;
use crate::types::RecordHomes;

const OTHER_DB: DatabaseId = DatabaseId::new(1024);

fn home(database_id: DatabaseId, stored: &str) -> u32 {
    CollectionKey::from_qualified_str(database_id, stored)
        .unwrap()
        .vshard()
        .as_u32()
}

fn key_home(node: &str) -> u32 {
    VShardId::from_key(node.as_bytes()).as_u32()
}

/// Two node names whose key vShards differ.
fn two_homes() -> (String, String) {
    let src = "n0".to_owned();
    let dst = (1..)
        .map(|i| format!("n{i}"))
        .find(|n| key_home(n) != key_home(&src))
        .unwrap();
    (src, dst)
}

fn put_edge(core: &mut CoreLoop, tid: u64, src: &str, dst: &str) {
    let edge = core.execute_edge_put(
        &task_with_vshard(RecordHomes::edge_owner(src)),
        EdgePutParams {
            tid,
            collection: "follows",
            src_id: src,
            label: "F",
            dst_id: dst,
            edge_id: "",
            properties: &[],
            src_surrogate: Surrogate::new(7),
            dst_surrogate: Surrogate::new(8),
            valid_from_ms: None,
            valid_until_ms: None,
        },
    );
    assert_eq!(edge.status, Status::Ok);
}

fn edge_counter_bytes(core: &CoreLoop) -> u64 {
    core.edge_store
        .storage_bytes_snapshot()
        .unwrap()
        .iter()
        .map(|row| row.bytes)
        .sum()
}

fn every_vshard() -> Vec<u32> {
    (0..VShardId::COUNT).collect()
}

fn total(rows: &[TenantBytesRow], database_id: DatabaseId, tenant_id: u64) -> u64 {
    rows.iter()
        .filter(|(_, d, t, _)| *d == database_id.as_u64() && *t == tenant_id)
        .map(|(_, _, _, bytes)| *bytes)
        .sum()
}

/// The vShards the rows of `(database_id, tenant_id)` count under.
fn vshards(rows: &[TenantBytesRow], database_id: DatabaseId, tenant_id: u64) -> Vec<u32> {
    rows.iter()
        .filter(|(_, d, t, _)| *d == database_id.as_u64() && *t == tenant_id)
        .map(|(vshard, _, _, _)| *vshard)
        .collect()
}

/// Writes into documents, edges, KV and columnar segments of two
/// databases and two tenants. A led set without one collection's home
/// drops exactly that collection's bytes.
#[test]
fn sums_per_tenant_and_skips_unled_collections() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());

    // Default database, tenant 1: a document and an edge.
    let put = point_put(&mut core, &make_default_task(), "users", "u1", 1, "alice");
    assert_eq!(put.status, Status::Ok);
    let edge = core.execute_edge_put(
        &task_with_vshard(RecordHomes::edge_owner("a")),
        EdgePutParams {
            tid: 1,
            collection: "knows",
            src_id: "a",
            label: "KNOWS",
            dst_id: "b",
            edge_id: "",
            properties: &[],
            src_surrogate: Surrogate::new(2),
            dst_surrogate: Surrogate::new(3),
            valid_from_ms: None,
            valid_until_ms: None,
        },
    );
    assert_eq!(edge.status, Status::Ok);

    // Another database, tenant 2: a KV row and a flushed columnar segment.
    core.kv_engine
        .put(KvPutParams {
            database_id: OTHER_DB.as_u64(),
            tenant_id: 2,
            collection: "1024/cache",
            key: b"k1",
            value: b"value-bytes",
            ttl_ms: 0,
            now_ms: 1,
            surrogate: Surrogate::new(4),
        })
        .unwrap();
    core.columnar_flushed_segments.insert(
        (OTHER_DB, TenantId::new(2), "1024/metrics".into()),
        vec![vec![0u8; 300]],
    );

    // Default database, tenant 1: a segment whose home the led set omits.
    core.columnar_flushed_segments.insert(
        (DatabaseId::DEFAULT, TenantId::new(1), "hidden".into()),
        vec![vec![0u8; 500]],
    );
    let hidden = home(DatabaseId::DEFAULT, "hidden");
    for (database_id, stored) in [
        (DatabaseId::DEFAULT, "users"),
        (OTHER_DB, "1024/cache"),
        (OTHER_DB, "1024/metrics"),
    ] {
        assert_ne!(home(database_id, stored), hidden, "{stored} shares a home");
    }
    for node in ["a", "b"] {
        assert_ne!(key_home(node), hidden, "edge endpoint {node} shares a home");
    }

    let all = core.led_storage_bytes(&every_vshard()).unwrap();
    let led: Vec<u32> = every_vshard()
        .into_iter()
        .filter(|v| *v != hidden)
        .collect();
    let partial = core.led_storage_bytes(&led).unwrap();

    let default_all = total(&all, DatabaseId::DEFAULT, 1);
    let default_led = total(&partial, DatabaseId::DEFAULT, 1);
    assert_eq!(default_all - default_led, 500, "{all:?} vs {partial:?}");
    assert!(default_led > 0, "documents and edges count: {partial:?}");

    let kv = core
        .kv_engine
        .collection_mem_usage(OTHER_DB.as_u64(), 2, "1024/cache");
    assert!(kv > 0);
    assert_eq!(total(&partial, OTHER_DB, 2), kv + 300);
    assert_eq!(total(&all, OTHER_DB, 2), kv + 300);
    let pairs: HashSet<(u64, u64)> = partial.iter().map(|(_, d, t, _)| (*d, *t)).collect();
    assert_eq!(pairs.len(), 2, "two databases and tenants: {partial:?}");

    // Each row counts under the home vShard of its collection.
    let mut other = vshards(&partial, OTHER_DB, 2);
    other.sort_unstable();
    let mut expected = vec![home(OTHER_DB, "1024/cache"), home(OTHER_DB, "1024/metrics")];
    expected.sort_unstable();
    expected.dedup();
    assert_eq!(other, expected, "{partial:?}");
    assert!(!vshards(&all, DatabaseId::DEFAULT, 1).is_empty());
    assert!(vshards(&all, DatabaseId::DEFAULT, 1).contains(&hidden));
    assert!(!vshards(&partial, DatabaseId::DEFAULT, 1).contains(&hidden));

    assert!(core.led_storage_bytes(&[]).unwrap().is_empty());
}

/// With several cores, a collection counts only on the core its home
/// routes to.
#[test]
fn a_collection_counts_only_on_its_home_core() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    let num_cores = 4;
    core.set_num_cores(num_cores);
    let names = ["c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7"];
    for name in names {
        core.columnar_flushed_segments.insert(
            (DatabaseId::DEFAULT, TenantId::new(1), name.into()),
            vec![vec![0u8; 10]],
        );
    }
    let here = names
        .iter()
        .filter(|name| {
            core_for_vshard(VShardId::new(home(DatabaseId::DEFAULT, name)), num_cores) == 0
        })
        .count() as u64;
    let rows = core.led_storage_bytes(&every_vshard()).unwrap();
    assert_eq!(total(&rows, DatabaseId::DEFAULT, 1), here * 10);
}

/// The handler answers the rows as one msgpack array.
#[test]
fn the_answer_decodes_as_rows() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    core.columnar_flushed_segments.insert(
        (DatabaseId::DEFAULT, TenantId::new(3), "events".into()),
        vec![vec![0u8; 42]],
    );
    let response = core.execute_query_storage_bytes(&make_default_task(), &every_vshard());
    assert_eq!(response.status, Status::Ok);
    let rows: Vec<TenantBytesRow> = zerompk::from_msgpack(response.payload.as_bytes()).unwrap();
    assert_eq!(rows, vec![(home(DatabaseId::DEFAULT, "events"), 0, 3, 42)]);
}

/// One core counts its copy of an edge once, under the lowest of the
/// edge's homes that route to it, and only when that home is led.
#[test]
fn an_edge_copy_counts_once_under_its_led_home() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    let (src, dst) = two_homes();
    put_edge(&mut core, 5, &src, &dst);
    let counted = edge_counter_bytes(&core);
    assert!(counted > 0);
    let (low, high) = {
        let (a, b) = (key_home(&src), key_home(&dst));
        (a.min(b), a.max(b))
    };

    // One core holds both homes: the copy counts once, under the low home.
    let rows = core.led_storage_bytes(&every_vshard()).unwrap();
    assert_eq!(total(&rows, DatabaseId::DEFAULT, 5), counted);
    let without_low: Vec<u32> = every_vshard().into_iter().filter(|v| *v != low).collect();
    let rows = core.led_storage_bytes(&without_low).unwrap();
    assert_eq!(
        total(&rows, DatabaseId::DEFAULT, 5),
        0,
        "the low home is not led"
    );
    let rows = core.led_storage_bytes(&[low]).unwrap();
    assert_eq!(total(&rows, DatabaseId::DEFAULT, 5), counted);
    assert_eq!(vshards(&rows, DatabaseId::DEFAULT, 5), vec![low]);
    let rows = core.led_storage_bytes(&[high]).unwrap();
    assert_eq!(
        total(&rows, DatabaseId::DEFAULT, 5),
        0,
        "the high home does not count"
    );
}

/// With the homes on two cores, each core counts its own copy under the
/// home that routes to it.
#[test]
fn an_edge_homed_on_two_cores_counts_on_each_by_its_home() {
    let num_cores = 2;
    let (src, dst) = (0..)
        .map(|i| (format!("s{i}"), format!("d{i}")))
        .find(|(s, d)| key_home(s) % 2 != key_home(d) % 2)
        .unwrap();
    let mut shares = Vec::new();
    for core_id in 0..num_cores {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
        core.set_num_cores(num_cores);
        core.core_id = core_id;
        put_edge(&mut core, 6, &src, &dst);
        let counted = edge_counter_bytes(&core);
        let here = [key_home(&src), key_home(&dst)]
            .into_iter()
            .find(|h| core_for_vshard(VShardId::new(*h), num_cores) == core_id)
            .unwrap();
        let rows = core.led_storage_bytes(&[here]).unwrap();
        assert_eq!(
            total(&rows, DatabaseId::DEFAULT, 6),
            counted,
            "core {core_id}"
        );
        let others: Vec<u32> = every_vshard().into_iter().filter(|v| *v != here).collect();
        let rows = core.led_storage_bytes(&others).unwrap();
        assert_eq!(total(&rows, DatabaseId::DEFAULT, 6), 0, "core {core_id}");
        shares.push(counted);
    }
    assert!(shares.iter().all(|bytes| *bytes > 0));
}
