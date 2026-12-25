use std::collections::BTreeSet;

use nodedb_cluster::calvin::TxnId;

use super::*;
use crate::control::cluster::calvin::scheduler::NOT_YET_APPLIED_EPOCH;

fn ack(index: u64, epoch: u64, vshard_id: u32) -> AppliedCompletionAck {
    AppliedCompletionAck {
        index,
        txn: TxnId::new(epoch, 0),
        vshard_id,
    }
}

#[test]
fn an_ack_the_local_replica_has_not_applied_bounds_the_coverage() {
    let registry = CalvinCompletionRegistry::new_detached();
    registry.applied_acks.enable();
    let ledgers = CalvinAppliedLedgers::default();
    let ledger = ledgers.install(7, NOT_YET_APPLIED_EPOCH, BTreeSet::new());
    let coverage = CalvinAckCoverage::default();

    registry.applied_acks.record(ack(4, 1, 7));
    registry.applied_acks.record(ack(6, 2, 9));
    // vShard 7 is replicated here and its scheduler has not applied epoch 1.
    let replicates = |vshard: u32| vshard == 7;
    assert_eq!(
        coverage.covered_through(&registry, &ledgers, 8, replicates),
        3
    );

    ledger.mark_applied(1, 0);
    // The ack for vShard 9 settles at once: it is not replicated here.
    assert_eq!(
        coverage.covered_through(&registry, &ledgers, 8, replicates),
        8
    );
}

#[test]
fn a_replicated_vshard_without_a_ledger_is_unsettled() {
    let registry = CalvinCompletionRegistry::new_detached();
    registry.applied_acks.enable();
    let ledgers = CalvinAppliedLedgers::default();
    let coverage = CalvinAckCoverage::default();
    registry.applied_acks.record(ack(2, 1, 5));
    assert_eq!(
        coverage.covered_through(&registry, &ledgers, 3, |_| true),
        1
    );
}

/// A restart loses the in-memory ledger and, after a checkpoint, the WAL
/// markers of transactions applied before it. The ledger rebuilt from the
/// state the checkpoint saved settles every ack the sequencer log replays,
/// so the coverage reaches the sequencer log's applied index.
#[test]
fn a_ledger_rebuilt_from_saved_state_settles_replayed_acks() {
    use crate::control::cluster::calvin::scheduler::recover_all_applied;
    use crate::control::security::catalog::SystemCatalog;
    use crate::control::security::catalog::calvin_applied::StoredCalvinApplied;

    let wal_dir = tempfile::tempdir().expect("wal dir");
    // The WAL a checkpoint truncated holds no applied marker.
    let wal = crate::wal::manager::WalManager::open(wal_dir.path(), false).expect("wal");
    let catalog_dir = tempfile::tempdir().expect("catalog dir");
    let catalog = SystemCatalog::open(&catalog_dir.path().join("system.redb")).expect("catalog");
    catalog
        .save_calvin_applied(vec![StoredCalvinApplied {
            mirror_database: None,
            vshard_id: 7,
            fully_applied_epoch: NOT_YET_APPLIED_EPOCH,
            tail: [(0, 0), (3, 1)].into_iter().collect(),
        }])
        .expect("save");

    let mut recovered = recover_all_applied(&wal, &catalog, &|_| None)
        .expect("recover")
        .by_vshard;
    let recovered = recovered.remove(&7).expect("vShard 7 recovered");
    let ledgers = CalvinAppliedLedgers::default();
    ledgers.install(7, recovered.fully_applied_epoch, recovered.applied_tail);

    let registry = CalvinCompletionRegistry::new_detached();
    registry.applied_acks.enable();
    registry.applied_acks.record(AppliedCompletionAck {
        index: 5,
        txn: TxnId::new(0, 0),
        vshard_id: 7,
    });
    registry.applied_acks.record(AppliedCompletionAck {
        index: 9,
        txn: TxnId::new(3, 1),
        vshard_id: 7,
    });
    let coverage = CalvinAckCoverage::default();
    assert_eq!(
        coverage.covered_through(&registry, &ledgers, 19, |_| true),
        19,
        "every replayed ack settles against the rebuilt ledger"
    );
    assert_eq!(coverage.unsettled_head(), None);
}

#[test]
fn unsettled_head_reports_missing_ledger_and_clears_when_settled() {
    let registry = CalvinCompletionRegistry::new_detached();
    registry.applied_acks.enable();
    let ledgers = CalvinAppliedLedgers::default();
    let coverage = CalvinAckCoverage::default();

    registry.applied_acks.record(ack(4, 2, 7));
    assert_eq!(
        coverage.covered_through(&registry, &ledgers, 10, |_| true),
        3
    );
    assert_eq!(
        coverage.unsettled_head(),
        Some(UnsettledAck {
            index: 4,
            vshard_id: 7,
            epoch: 2,
            position: 0,
            has_ledger: false,
        })
    );

    let ledger = ledgers.install(7, 2, BTreeSet::new());
    // Epoch 2 is covered by fully_applied_epoch == 2.
    assert!(ledger.is_applied(2, 0));
    assert_eq!(
        coverage.covered_through(&registry, &ledgers, 10, |_| true),
        10
    );
    assert_eq!(coverage.unsettled_head(), None);
}
