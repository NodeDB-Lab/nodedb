// SPDX-License-Identifier: BUSL-1.1

use std::time::Duration;

use nodedb_types::{DatabaseId, MirrorEntryStamp};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::wal::WalManager;

const MIRROR: u64 = 1400;

fn state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    state
        .mirror
        .fence
        .mark_read_only_for_test(DatabaseId::new(MIRROR), "mirror_db");
    (state, dir)
}

/// A topic message counts as a database write, and it locks no key.
fn write(system_ordinal: i64) -> ReplicatedEntry {
    let mut entry = ReplicatedEntry::new(
        1,
        MIRROR,
        2,
        ReplicatedWrite::TopicPublish {
            topic: "t".into(),
            payload: "p".into(),
            event_time: 1,
            origin: None,
        },
    )
    .with_event_source(crate::event::EventSource::RaftFollower);
    entry.system_ordinal = system_ordinal;
    entry
}

fn deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + Duration::from_secs(5)
}

#[tokio::test]
async fn an_unstamped_applier_source_is_refused() {
    let (state, _dir) = state();
    let gate = LeaderWriteGate::new(&state);
    let bytes = write(0).encode().expect("encode");
    let refused = gate.admit(2, &bytes, deadline(), 0).await;
    assert!(refused.is_err());
}

/// A KV delete lands a system-time version, so the gate stamps it.
fn user_write() -> ReplicatedEntry {
    ReplicatedEntry::new(
        1,
        0,
        2,
        ReplicatedWrite::KvDelete {
            collection: "c".into(),
            keys: vec![b"k".to_vec()],
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        },
    )
}

/// A gate whose node state is gone, as at shutdown.
fn stateless_gate() -> LeaderWriteGate {
    LeaderWriteGate { state: Weak::new() }
}

/// With its state gone the gate cannot stamp, so it refuses a write that
/// takes a stamp as a retryable `NotLeader`, and proposes nothing.
#[tokio::test]
async fn a_gate_without_state_refuses_a_write_that_takes_a_stamp() {
    let bytes = user_write().encode().expect("encode");
    let refused = stateless_gate().admit(2, &bytes, deadline(), 0).await;
    assert!(
        matches!(
            refused,
            Err(ClusterError::Raft(nodedb_raft::RaftError::NotLeader {
                leader_hint: None,
                ..
            }))
        ),
        "a stamp-taking write is refused"
    );
}

/// A write that lands no system-time version, and a mirror entry, take no
/// stamp: they pass a gate without state as sent.
#[tokio::test]
async fn a_gate_without_state_passes_an_entry_that_takes_no_stamp() {
    let gate = stateless_gate();
    let topic = write(0).encode().expect("encode");
    let admitted = gate
        .admit(2, &topic, deadline(), 0)
        .await
        .expect("a topic message takes no stamp");
    assert!(admitted.entry.is_none(), "the bytes propose as sent");

    let mut mirrored = user_write();
    mirrored.system_ordinal = 41;
    mirrored.mirror = Some(MirrorEntryStamp {
        source_group: 1,
        source_index: 9,
        cut: 1,
        epoch: 1,
    });
    let bytes = mirrored.encode().expect("encode");
    let admitted = gate
        .admit(2, &bytes, deadline(), 0)
        .await
        .expect("a mirror entry keeps its source's stamp");
    assert!(admitted.entry.is_none(), "the bytes propose as sent");
}

/// A stamped entry takes no key and proposes as sent, so its ordinal stays
/// its source's. The clock lands above that ordinal.
#[tokio::test]
async fn a_stamped_entry_keeps_its_ordinal_and_folds_the_clock() {
    let (state, _dir) = state();
    let gate = LeaderWriteGate::new(&state);
    let carried = i64::MAX / 2;
    let mut entry = write(carried);
    entry.mirror = Some(MirrorEntryStamp {
        source_group: 1,
        source_index: 9,
        cut: 1,
        epoch: 1,
    });
    let bytes = entry.encode().expect("encode");
    let admitted = gate
        .admit(2, &bytes, deadline(), 0)
        .await
        .expect("a stamped entry passes");
    assert!(admitted.entry.is_none(), "the bytes propose as sent");
    assert!(admitted.hold.is_none(), "the entry holds no key");
    assert!(state.wal.ordinal_clock().next_ordinal() > carried);
}
