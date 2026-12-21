use std::collections::HashSet;
use std::sync::Arc;

use nodedb_bridge::buffer::RingBuffer;
use nodedb_physical::physical_plan::{MetaOp, PhysicalPlan};

use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::CoreLoop;
use crate::engine::graph::edge_store::EdgeRef;
use crate::types::{DatabaseId, TenantDataSnapshot, TenantId, VShardId};

const TID: u64 = 1;
const DB: DatabaseId = DatabaseId::DEFAULT;

fn open_core(dir: &std::path::Path) -> CoreLoop {
    let (_req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, _resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir,
            Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("CoreLoop::open")
}

fn labels(names: &[&str]) -> Vec<String> {
    names.iter().map(|n| n.to_string()).collect()
}

/// Two node ids on different vShards: the moved one and a kept one.
fn moved_and_kept() -> (String, String) {
    let moved = "n0".to_string();
    let home = VShardId::from_key(moved.as_bytes());
    let kept = (1..4096)
        .map(|i| format!("n{i}"))
        .find(|n| VShardId::from_key(n.as_bytes()) != home)
        .expect("a node on another vShard");
    (moved, kept)
}

/// Write `node`'s label `history`, then set its newest labels on the CSR.
fn label(core: &mut CoreLoop, node: &str, history: &[(i64, &[&str])]) {
    for (ordinal, names) in history {
        core.edge_store
            .put_node_label_version(DB, TenantId::new(TID), node, *ordinal, None, &labels(names))
            .expect("put label version");
    }
    if let Some((_, names)) = history.last() {
        let partition = core.csr_partition_mut(DB.as_u64(), TID);
        for name in names.iter() {
            partition.add_node_label(node, name).expect("set label");
        }
    }
}

/// A data-group install of `group` on `core` from `snap`.
fn install(core: &mut CoreLoop, group: &HashSet<u32>, snap: &TenantDataSnapshot) {
    let task = CoreLoop::replay_vector_task(
        TenantId::new(0),
        DB,
        VShardId::new(0),
        PhysicalPlan::Meta(MetaOp::WalAppend {
            payload: Vec::new(),
        }),
        None,
    );
    let bytes = zerompk::to_msgpack_vec(snap).expect("encode snapshot");
    let group: Vec<u32> = group.iter().copied().collect();
    let response = core.execute_restore_tenant_snapshot(&task, 0, &bytes, true, &[], &group);
    assert_eq!(response.status, Status::Ok, "install: {response:?}");
}

/// The group snapshot of `group` built from `core`, as the Raft snapshot
/// builder filters it.
fn group_snapshot(core: &CoreLoop, group: &HashSet<u32>) -> TenantDataSnapshot {
    let (current, versions) = core
        .capture_node_labels(DB.as_u64(), TenantId::new(TID))
        .expect("capture labels");
    let mut snap = TenantDataSnapshot::default();
    crate::control::cluster::snapshot_builder_filter::push_group_node_labels(
        current, versions, group, &mut snap,
    );
    snap
}

fn current(core: &CoreLoop, node: &str) -> Vec<String> {
    core.current_node_labels(DB.as_u64(), TID, node)
}

fn at(core: &CoreLoop, cut: i64) -> Vec<(String, Vec<String>)> {
    core.edge_store
        .node_labels_at(DB, TenantId::new(TID), cut)
        .expect("labels at cut")
}

/// A vShard moves from `old` to `new`. The new owner's install carries
/// the moved node's labels and history, drops the stale labels it held
/// for the vShard, and keeps every other label across its CSR rebuild.
/// A later install of the vShard that no longer carries the node drops
/// the node's labels and versions from the core that held them.
#[test]
fn a_vshard_move_carries_its_labels_and_drops_them_by_vshard() {
    let (moved, kept) = moved_and_kept();
    let group: HashSet<u32> = [VShardId::from_key(moved.as_bytes()).as_u32()].into();

    let old_dir = tempfile::tempdir().expect("tempdir");
    let mut old = open_core(old_dir.path());
    label(
        &mut old,
        &moved,
        &[(100, &["Person"][..]), (200, &["Admin"][..])],
    );
    label(&mut old, &kept, &[(150, &["City"][..])]);
    let snap = group_snapshot(&old, &group);
    assert_eq!(
        snap.node_labels.len(),
        1,
        "only the moved node's labels ship"
    );

    let new_dir = tempfile::tempdir().expect("tempdir");
    let mut new = open_core(new_dir.path());
    label(&mut new, &moved, &[(50, &["Stale"][..])]);
    label(&mut new, &kept, &[(75, &["Other"][..])]);
    // An edge homed on the moved vShard: its purge rebuilds the CSR.
    new.edge_store
        .put_edge_versioned(
            EdgeRef::new(DB, TenantId::new(TID), "people", &moved, "knows", &kept),
            b"{}",
            10,
            10,
            i64::MAX,
        )
        .expect("put edge");
    install(&mut new, &group, &snap);

    assert_eq!(current(&new, &moved), labels(&["Admin"]));
    assert_eq!(
        current(&new, &kept),
        labels(&["Other"]),
        "kept across the rebuild"
    );
    // Node ids sort `n0` first.
    assert_eq!(
        at(&new, 120),
        vec![
            (moved.clone(), labels(&["Person"])),
            (kept.clone(), labels(&["Other"]))
        ],
        "the moved node's history reads at a cut before its label change"
    );
    assert!(
        at(&new, 60).iter().all(|(node, _)| node != &moved),
        "the stale version of the moved node is gone"
    );

    // The vShard's install no longer carries the node: the core drops it.
    install(&mut old, &group, &TenantDataSnapshot::default());
    assert!(current(&old, &moved).is_empty());
    assert!(at(&old, i64::MAX).iter().all(|(node, _)| node != &moved));
    assert_eq!(current(&old, &kept), labels(&["City"]));
    assert_eq!(at(&old, i64::MAX), vec![(kept, labels(&["City"]))]);
}
