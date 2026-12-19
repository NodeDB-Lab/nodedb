// SPDX-License-Identifier: BUSL-1.1

//! Which data-group replicas need a snapshot for their Calvin state, and
//! which vShard schedulers can start.
//!
//! A replica's state of a vShard is its data group's log plus every Calvin
//! input the sequencer sequenced for the vShard. Calvin writes barely grow a
//! data group's log, so the group can never compact, and a new replica will
//! catch up by log replay alone. Its scheduler then catches up from the
//! first index the sequencer log still holds, and every input below that
//! index is lost on the replica. So:
//!
//! - A data group mounted here whose vShards have no base that reaches the
//!   sequencer log refuses log entries, and its leader sends a snapshot
//!   instead (see [`install_snapshot_requirement`]). The snapshot carries
//!   the Calvin cut its state holds.
//! - A vShard's scheduler starts only from a base that reaches the
//!   sequencer log, and then keeps the base (see [`may_start`]).
//! - The sequencer log keeps the range a waiting vShard will replay (see
//!   [`crate::control::state::CalvinBases::replay_floor`]).
//!
//! A data group whose chunked redo streams this node dropped when it left
//! the group requires a snapshot too, until one installs (see
//! `wal_replication::transaction_redo::chunks::owed`).
//!
//! The two needs differ in kind:
//! - A missing Calvin base leaves the group's data whole. The replica wants
//!   a snapshot ([`ReplicaState::WantsSnapshot`]) and may still lead, so a
//!   group whose every replica lost the base keeps a leader, and Calvin
//!   stays stopped there.
//! - A snapshot debt means this replica's data diverged from the log. It
//!   awaits a snapshot ([`ReplicaState::AwaitingSnapshot`]) and never leads.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, RwLock};

use nodedb_cluster::multi_raft::MultiRaft;
use nodedb_raft::ReplicaState;

use crate::control::security::catalog::calvin_base::CalvinBase;
use crate::control::state::SharedState;

/// Load this node's Calvin bases and owed redo snapshots, and install the
/// data-group snapshot requirement on `multi_raft`, before its data groups
/// take entries.
pub fn install_snapshot_requirement(
    shared: &Arc<SharedState>,
    routing: Arc<RwLock<nodedb_cluster::RoutingTable>>,
    multi_raft: &mut MultiRaft,
) -> crate::Result<()> {
    let catalog = shared.credentials.catalog();
    shared.calvin.bases.load(
        catalog.load_calvin_bases()?,
        catalog.load_calvin_sequencer_install()?,
    );
    shared
        .redo_chunks
        .load_owed(catalog.load_redo_snapshot_owed()?);
    let weak = Arc::downgrade(shared);
    multi_raft.set_snapshot_requirement(Arc::new(move |group_id, sequencer_first| {
        let Some(shared) = weak.upgrade() else {
            return ReplicaState::Whole;
        };
        let vshards = routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .vshards_for_group(group_id);
        // Evaluated first and always: it registers the vShards as waiting.
        let reaches = shared.calvin.bases.group_reaches(&vshards, sequencer_first);
        if shared.redo_chunks.owes_snapshot(group_id) {
            ReplicaState::AwaitingSnapshot
        } else if reaches {
            ReplicaState::Whole
        } else {
            ReplicaState::WantsSnapshot
        }
    }));
    Ok(())
}

/// Whether the scheduler of `vshard_id` can start, with the sequencer log
/// holding entries from `sequencer_start`. A vShard whose base does not
/// reach the log needs a snapshot: its group's replica here refuses entries
/// until one installs.
///
/// `None` is a sequencer log with no known start: it holds no entry and no
/// snapshot boundary. Its leader can still send a snapshot that skips the
/// inputs a scheduler will wait for, so no scheduler starts yet. Nor does
/// one start while a sequencer snapshot installs here.
pub fn may_start(
    shared: &SharedState,
    multi_raft: &Mutex<MultiRaft>,
    vshard_id: u32,
    group_id: Option<u64>,
    sequencer_start: Option<u64>,
) -> bool {
    let Some(sequencer_first) = sequencer_start else {
        return false;
    };
    if shared
        .calvin
        .bases
        .sequencer_install_pending(sequencer_first)
    {
        return false;
    }
    let base = shared.calvin.bases.base(vshard_id);
    if CalvinBase::reaches(base, sequencer_first) {
        return true;
    }
    if let Some(group_id) = group_id {
        let mut multi_raft = multi_raft.lock().unwrap_or_else(|p| p.into_inner());
        require_calvin_snapshot(&mut multi_raft, group_id);
        // Without a scheduler here the vShard casts no vote, so a leader here
        // blocks every Calvin transaction on it. A replica whose Calvin state
        // is whole takes the leadership. When none qualifies, the
        // transactions end at their deadline with an error.
        let sole_replica = multi_raft
            .group_membership(group_id)
            .is_some_and(|m| m.voters.len() + m.learners.len() <= 1);
        if sole_replica && shared.calvin.bases.first_stopped_report(vshard_id) {
            tracing::error!(
                vshard_id,
                group_id,
                sequencer_first,
                ?base,
                "calvin: vShard {vshard_id} lost its Calvin base on group {group_id}, where \
                 this node is the only replica; Calvin stays stopped for the vShard"
            );
        }
        if let Some(target) = multi_raft.hand_off_leadership(group_id) {
            tracing::info!(
                vshard_id,
                group_id,
                target,
                "calvin: the vShard's scheduler cannot start here; the data-group \
                 leadership moves to a replica that runs one"
            );
        }
    }
    tracing::debug!(
        vshard_id,
        ?group_id,
        sequencer_first,
        ?base,
        "calvin: the vShard's Calvin state does not reach the sequencer log; its scheduler \
         waits for a data-group snapshot"
    );
    false
}

/// Make this node's replica of `group_id` refuse log entries until a
/// snapshot brings its Calvin state back. Its data is whole, so it keeps
/// campaigning and leading.
pub fn require_calvin_snapshot(multi_raft: &mut MultiRaft, group_id: u64) {
    multi_raft.require_snapshot(group_id, ReplicaState::WantsSnapshot);
}

/// Record that the schedulers of `vshards`, each `(vshard_id, from)`,
/// started from bases that reach the sequencer log and caught up from
/// index `from`. They keep them whole from here.
pub fn note_kept(shared: &SharedState, vshards: &[(u32, u64)]) {
    if let Err(error) = shared
        .calvin
        .bases
        .record_kept(shared.credentials.catalog(), vshards)
    {
        tracing::error!(
            ?vshards,
            %error,
            "calvin: the vShards' kept bases did not persist; a restart takes a snapshot for \
             them"
        );
    }
}

/// The served vShards whose base a snapshot install replaced since their
/// scheduler started, or a sequencer snapshot install ended. Their
/// scheduler stops and starts again from the state a snapshot installs.
pub fn rebased(shared: &SharedState, served: &[u32]) -> Vec<u32> {
    served
        .iter()
        .copied()
        .filter(|vshard_id| !CalvinBase::is_kept(shared.calvin.bases.base(*vshard_id)))
        .collect()
}

/// Forget the Calvin state of `vshards`: this node left their groups. A
/// later return catches up from nothing, so neither their bases nor their
/// applied positions can survive.
///
/// On an error the stored state stays, and the caller retries the forget.
pub fn forget_left(shared: &SharedState, vshards: &[u32]) -> crate::Result<()> {
    if vshards.is_empty() {
        return Ok(());
    }
    let catalog = shared.credentials.catalog();
    let resets: Vec<crate::control::security::catalog::calvin_applied::StoredCalvinApplied> =
        vshards
            .iter()
            .flat_map(|&vshard_id| {
                let mirrors = shared.calvin.applied.mirrors_on(vshard_id);
                std::iter::once(None)
                    .chain(mirrors.into_iter().map(Some))
                    .map(move |mirror_database| {
                        crate::control::security::catalog::calvin_applied::StoredCalvinApplied {
                            mirror_database,
                            vshard_id,
                            fully_applied_epoch:
                                crate::control::cluster::calvin::scheduler::NOT_YET_APPLIED_EPOCH,
                            tail: BTreeSet::new(),
                        }
                    })
            })
            .collect();
    let forgotten = replace_calvin_applied(catalog, &resets)
        .inspect(|()| {
            for &vshard_id in vshards {
                shared.calvin.applied.remove(vshard_id);
            }
        })
        .and_then(|()| forget_bases(shared, catalog, vshards));
    if let Err(error) = &forgotten {
        tracing::error!(
            ?vshards,
            %error,
            "calvin: the left vShards' Calvin state was not forgotten"
        );
        crate::diag::calvin_left_state_not_forgotten(vshards, error);
    }
    forgotten
}

#[cfg(test)]
thread_local! {
    static FAIL_NEXT_CALVIN_APPLIED_REPLACE: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    static FAIL_NEXT_CALVIN_BASES_FORGET: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

fn forget_bases(
    shared: &SharedState,
    catalog: &crate::control::security::catalog::SystemCatalog,
    vshards: &[u32],
) -> crate::Result<()> {
    #[cfg(test)]
    if FAIL_NEXT_CALVIN_BASES_FORGET.with(|flag| flag.replace(false)) {
        return Err(crate::Error::Internal {
            detail: "injected calvin_bases forget failure".into(),
        });
    }
    shared.calvin.bases.forget(catalog, vshards)
}

fn replace_calvin_applied(
    catalog: &crate::control::security::catalog::SystemCatalog,
    resets: &[crate::control::security::catalog::calvin_applied::StoredCalvinApplied],
) -> crate::Result<()> {
    #[cfg(test)]
    if FAIL_NEXT_CALVIN_APPLIED_REPLACE.with(|flag| flag.replace(false)) {
        return Err(crate::Error::Internal {
            detail: "injected calvin_applied replace failure".into(),
        });
    }
    catalog.replace_calvin_applied(resets)
}

/// Keep the sequencer log range only for vShards of the data groups this
/// node mounts.
pub fn retain_mounted(
    shared: &SharedState,
    multi_raft: &Mutex<MultiRaft>,
    routing: &RwLock<nodedb_cluster::RoutingTable>,
) {
    let groups = multi_raft
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .group_ids();
    let routing = routing.read().unwrap_or_else(|p| p.into_inner());
    let mounted: BTreeSet<u32> = groups
        .into_iter()
        .filter(|group_id| {
            *group_id != nodedb_cluster::METADATA_GROUP_ID
                && *group_id != nodedb_cluster::calvin::SEQUENCER_GROUP_ID
        })
        .flat_map(|group_id| routing.vshards_for_group(group_id))
        .collect();
    shared.calvin.bases.retain_waiting(&mounted);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::cluster::calvin::scheduler::NOT_YET_APPLIED_EPOCH;
    use crate::control::security::catalog::calvin_applied::StoredCalvinApplied;
    use crate::wal::WalManager;

    #[test]
    fn forget_left_retains_mirror_ledgers_on_catalog_error_and_resets_on_retry() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("forget-left.wal")).expect("wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 4);
        let state = SharedState::new(dispatcher, wal).expect("state");
        let catalog = state.credentials.catalog();

        state.calvin.applied.install(5, 4, BTreeSet::new());
        state
            .calvin
            .applied
            .install_mirror(100, 5, 9, BTreeSet::from([(10, 1)]));
        catalog
            .save_calvin_applied(state.calvin.applied.snapshot_all())
            .expect("persist initial ledgers");

        FAIL_NEXT_CALVIN_APPLIED_REPLACE.with(|flag| flag.set(true));
        assert!(forget_left(&state, &[5]).is_err());

        assert_eq!(state.calvin.applied.mirrors_on(5), vec![100]);
        assert!(state.calvin.applied.get(5).is_some());
        let saved_after_err = catalog.load_all_calvin_applied().expect("load after err");
        assert!(saved_after_err.contains(&StoredCalvinApplied {
            mirror_database: Some(100),
            vshard_id: 5,
            fully_applied_epoch: 9,
            tail: BTreeSet::from([(10, 1)]),
        }));

        forget_left(&state, &[5]).expect("retry succeeds");
        assert!(state.calvin.applied.mirrors_on(5).is_empty());
        assert!(state.calvin.applied.get(5).is_none());

        let saved_after_retry = catalog.load_all_calvin_applied().expect("load after retry");
        assert_eq!(
            saved_after_retry,
            vec![
                StoredCalvinApplied {
                    mirror_database: None,
                    vshard_id: 5,
                    fully_applied_epoch: NOT_YET_APPLIED_EPOCH,
                    tail: BTreeSet::new(),
                },
                StoredCalvinApplied {
                    mirror_database: Some(100),
                    vshard_id: 5,
                    fully_applied_epoch: NOT_YET_APPLIED_EPOCH,
                    tail: BTreeSet::new(),
                },
            ]
        );
    }

    #[test]
    fn forget_left_retries_after_the_bases_step_fails() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("forget-bases.wal")).expect("wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 4);
        let state = SharedState::new(dispatcher, wal).expect("state");
        let catalog = state.credentials.catalog();

        state.calvin.applied.install(5, 4, BTreeSet::new());
        state
            .calvin
            .applied
            .install_mirror(100, 5, 9, BTreeSet::from([(10, 1)]));
        catalog
            .save_calvin_applied(state.calvin.applied.snapshot_all())
            .expect("persist initial ledgers");
        state
            .calvin
            .bases
            .record_kept(catalog, &[(5, 41)])
            .expect("keep a base");
        assert!(CalvinBase::is_kept(state.calvin.bases.base(5)));

        FAIL_NEXT_CALVIN_BASES_FORGET.with(|flag| flag.set(true));
        assert!(forget_left(&state, &[5]).is_err());
        assert!(
            CalvinBase::is_kept(state.calvin.bases.base(5)),
            "a failed forget keeps the base for the retry"
        );

        forget_left(&state, &[5]).expect("retry succeeds");
        assert!(!CalvinBase::is_kept(state.calvin.bases.base(5)));
        assert!(state.calvin.applied.get(5).is_none());
        assert!(state.calvin.applied.mirrors_on(5).is_empty());
        let saved = catalog.load_all_calvin_applied().expect("load after retry");
        assert!(
            saved
                .iter()
                .filter(|row| row.vshard_id == 5)
                .all(|row| row.fully_applied_epoch == NOT_YET_APPLIED_EPOCH && row.tail.is_empty()),
            "every ledger row of the vShard is reset: {saved:?}"
        );
        assert_eq!(saved.iter().filter(|row| row.vshard_id == 5).count(), 2);
    }
}
