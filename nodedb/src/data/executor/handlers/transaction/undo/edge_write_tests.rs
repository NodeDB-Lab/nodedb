use nodedb_types::Surrogate;

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::graph::csr::Direction;
use crate::engine::graph::csr::extract_weight_from_properties;

const DB: u64 = 0;
const TID: u64 = 1;

fn tenant() -> TenantId {
    TenantId::new(TID)
}

fn edge<'a>(src: &'a str, dst: &'a str) -> EdgeRef<'a> {
    EdgeRef::new(DatabaseId::new(DB), tenant(), "c", src, "KNOWS", dst)
}

fn target<'a>(src: &'a str, dst: &'a str) -> EdgeTarget<'a> {
    EdgeTarget {
        database_id: DB,
        tid: TID,
        collection: "c",
        src_id: src,
        label: "KNOWS",
        dst_id: dst,
        edge_id: "",
    }
}

fn weighted(weight: f64) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::json!({ "weight": weight }))
        .expect("encode edge properties")
}

/// Put an edge the way the put handler does, and return its undo.
fn put(core: &mut CoreLoop, src: &str, dst: &str, props: &[u8], ord: i64) -> EdgeWriteUndo {
    let target = target(src, dst);
    let csr = core.capture_edge_csr(&target);
    let version = core
        .edge_store
        .put_edge_version_recorded(
            edge(src, dst).with_surrogates(Surrogate::new(10), Surrogate::new(20)),
            props,
            crate::engine::graph::edge_store::VersionStamp::at(ord),
            ord,
            i64::MAX,
            true,
        )
        .expect("put edge version");
    let partition = core.csr_partition_mut(DB, TID);
    partition
        .put_edge_in_collection(
            src,
            "KNOWS",
            dst,
            "c",
            extract_weight_from_properties(props),
        )
        .expect("put CSR edge");
    partition.set_node_surrogate("c", src, Surrogate::new(10));
    partition.set_node_surrogate("c", dst, Surrogate::new(20));
    target.undo(version, csr)
}

fn resolve(core: &CoreLoop, src: &str, dst: &str, as_of: i64) -> Option<Vec<u8>> {
    core.edge_store
        .ceiling_resolve_edge(edge(src, dst), as_of, None)
        .expect("resolve edge")
}

/// An `AS OF` read at a system time between the write and its rollback
/// sees what it saw before the write: the rolled-back version is gone,
/// not shadowed by a newer compensating one.
#[test]
fn a_rolled_back_edge_update_leaves_no_version_at_any_system_time() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let _seed = put(&mut core, "alice", "bob", &weighted(2.5), 100);

    let undo = put(&mut core, "alice", "bob", &weighted(9.0), 200);
    core.apply_undo_edge_write(0, undo).expect("undo update");

    for as_of in [150, 200, 250, i64::MAX] {
        assert_eq!(
            resolve(&core, "alice", "bob", as_of),
            Some(weighted(2.5)),
            "system time {as_of} reads the edge as it was before the update"
        );
    }
    assert_eq!(
        core.csr_partition(DB, TID)
            .and_then(|p| p.edge_weight_in_collection("alice", "KNOWS", "bob", "c")),
        Some(2.5),
        "the CSR keeps the committed weight"
    );
}

#[test]
fn a_rolled_back_edge_insert_withdraws_the_edge_and_the_nodes_it_created() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());

    let undo = put(&mut core, "alice", "bob", b"", 100);
    core.apply_undo_edge_write(0, undo).expect("undo insert");

    assert_eq!(resolve(&core, "alice", "bob", 100), None);
    assert_eq!(resolve(&core, "alice", "bob", i64::MAX), None);
    let partition = core.csr_partition(DB, TID).expect("partition");
    assert!(!partition.contains_node("alice"));
    assert!(!partition.contains_node("bob"));
    assert_eq!(partition.node_count(), 0);
    assert!(
        core.edge_store
            .scan_all_node_surrogates()
            .expect("scan bindings")
            .is_empty(),
        "the identity bindings the insert made are gone"
    );
}

#[test]
fn a_rolled_back_delete_removes_its_tombstone() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let _seed = put(&mut core, "alice", "bob", &weighted(2.5), 100);

    let target = target("alice", "bob");
    let csr = core.capture_edge_csr(&target);
    let tombstone = core
        .edge_store
        .soft_delete_edge_recorded(
            edge("alice", "bob"),
            crate::engine::graph::edge_store::VersionStamp::at(200),
            true,
        )
        .expect("tombstone");
    core.csr_partition_mut(DB, TID)
        .remove_edge_in_collection("alice", "KNOWS", "bob", "c");
    core.apply_undo_edge_write(0, target.undo(tombstone, csr))
        .expect("undo delete");

    assert_eq!(resolve(&core, "alice", "bob", 250), Some(weighted(2.5)));
    assert_eq!(
        core.csr_partition(DB, TID)
            .map(|p| p.neighbors("alice", &[], Direction::Out)),
        Some(vec![("KNOWS".to_string(), "bob".to_string())])
    );
}
