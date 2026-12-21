use std::sync::Arc;

use nodedb_cluster::{
    AppliedIndexWatcher, DescriptorId, DescriptorKind, MetadataEntry, decode_entry,
};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::state::SharedState;
use crate::wal::WalManager;

fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let directory = tempfile::tempdir().expect("create lease gc test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("lease-gc.wal"))
            .expect("open lease gc test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct lease gc state");
    (state, directory)
}

fn id(name: &str) -> DescriptorId {
    DescriptorId::new(0, 1, DescriptorKind::Collection, name.to_string())
}

fn insert_lease(state: &SharedState, descriptor: &DescriptorId, holder: u64) {
    let now = state.hlc_clock.peek();
    state
        .metadata_cache
        .write()
        .unwrap_or_else(|p| p.into_inner())
        .leases
        .insert(
            (descriptor.clone(), holder),
            nodedb_cluster::DescriptorLease {
                descriptor_id: descriptor.clone(),
                version: 1,
                node_id: holder,
                expires_at: nodedb_types::Hlc::new(now.wall_ns.saturating_add(60_000_000_000), 0),
            },
        );
}

/// Fake metadata raft handle: records proposed entries and bumps the
/// applied watcher so the release path's apply wait returns at once.
struct RecordingProposer {
    proposed: std::sync::Mutex<Vec<Vec<u8>>>,
    watcher: Arc<AppliedIndexWatcher>,
}

impl crate::control::metadata_proposer::MetadataRaftHandle for RecordingProposer {
    fn propose_async<'a>(
        &'a self,
        bytes: Vec<u8>,
    ) -> crate::control::metadata_proposer::ProposeFuture<'a> {
        self.proposed
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(bytes);
        self.watcher.bump(1);
        Box::pin(std::future::ready(Ok(1)))
    }
}

#[tokio::test]
async fn gc_leases_for_node_proposes_descriptor_lease_release() {
    let (state, _directory) = test_state();
    let watcher = state.applied_index_watcher(nodedb_cluster::METADATA_GROUP_ID);
    let proposer = Arc::new(RecordingProposer {
        proposed: std::sync::Mutex::new(Vec::new()),
        watcher: Arc::clone(&watcher),
    });
    state
        .metadata_raft
        .set(proposer.clone())
        .unwrap_or_else(|_| panic!("metadata raft handle already set in test"));

    let descriptor = id("orders");
    insert_lease(&state, &descriptor, 2);

    gc_leases_for_node(&state, 2)
        .await
        .expect("gc release for node 2");

    let proposed = proposer.proposed.lock().unwrap_or_else(|p| p.into_inner());
    assert_eq!(proposed.len(), 1);
    let entry = decode_entry(&proposed[0]).expect("decode proposed entry");
    assert!(matches!(
        entry,
        MetadataEntry::DescriptorLeaseRelease {
            node_id: 2,
            ref descriptor_ids,
        } if descriptor_ids == &vec![descriptor]
    ));
}

#[tokio::test]
async fn gc_leases_for_node_noop_when_no_entries() {
    let (state, _directory) = test_state();
    let watcher = state.applied_index_watcher(nodedb_cluster::METADATA_GROUP_ID);
    let proposer = Arc::new(RecordingProposer {
        proposed: std::sync::Mutex::new(Vec::new()),
        watcher: Arc::clone(&watcher),
    });
    state
        .metadata_raft
        .set(proposer.clone())
        .unwrap_or_else(|_| panic!("metadata raft handle already set in test"));

    // No leases at all for node 2 (or anyone): must not propose.
    gc_leases_for_node(&state, 2).await.expect("gc noop");
    assert!(
        proposer
            .proposed
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
    );

    // Leases held by OTHER nodes are also not this node's GC target.
    insert_lease(&state, &id("other"), 3);
    gc_leases_for_node(&state, 2)
        .await
        .expect("gc noop for foreign-only leases");
    assert!(
        proposer
            .proposed
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
    );
}
