use std::collections::BTreeSet;
use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::cluster::calvin::BarrierEvent;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::wal::WalManager;

const VSHARD: u32 = 5;
const NODE: u64 = 1;
const OTHER: u64 = 2;

/// Routing whose one data group holds every vShard, with `voters`.
fn routing(voters: &[u64]) -> RwLock<RoutingTable> {
    RwLock::new(RoutingTable::uniform(1, voters, 1))
}

/// A state whose boot recovery has not run.
fn booting_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    (
        SharedState::new(dispatcher, wal).expect("shared state"),
        dir,
    )
}

/// A state whose boot recovery finished.
fn state() -> (Arc<SharedState>, tempfile::TempDir) {
    let (state, dir) = booting_state();
    state
        .data_groups_replayed
        .store(true, std::sync::atomic::Ordering::Release);
    (state, dir)
}

fn save_row(state: &SharedState, vshard_id: u32) {
    barrier_store::save_event(
        state.credentials.catalog(),
        vshard_id,
        TxnId::new(3, 0),
        &BarrierEvent::Timeout,
    )
    .expect("save the row");
}

fn row_vshards(state: &SharedState) -> BTreeSet<u32> {
    state
        .credentials
        .catalog()
        .load_calvin_barrier_logs(None)
        .expect("load rows")
        .into_iter()
        .map(|row| row.vshard_id)
        .collect()
}

fn pending(state: &SharedState) -> BTreeSet<u32> {
    state
        .calvin
        .forget_pending
        .lock()
        .expect("pending set")
        .clone()
}

/// A failed row removal keeps the vShard pending. The next pass that
/// finds it unhosted removes its rows and drops it.
#[test]
fn a_failed_forget_retries_on_the_next_pass() {
    let (state, _dir) = state();
    save_row(&state, VSHARD);
    save_row(&state, VSHARD + 1);

    state
        .credentials
        .catalog()
        .fail_next_calvin_barrier_replace_for_test();
    forget_left_vshards(&state, &[VSHARD]);
    assert_eq!(pending(&state), BTreeSet::from([VSHARD]));
    assert_eq!(row_vshards(&state), BTreeSet::from([VSHARD, VSHARD + 1]));

    retry_pending_forgets(&state, &[VSHARD + 1]);
    assert!(pending(&state).is_empty());
    assert_eq!(
        row_vshards(&state),
        BTreeSet::from([VSHARD + 1]),
        "the hosted vShard keeps its rows"
    );
}

fn store_frozen(state: &SharedState, vshard_id: u32, epoch: u64) {
    frozen_replies::store(
        state.credentials.catalog(),
        &crate::control::wal_replication::types::CalvinFrozenReply {
            epoch,
            position: 0,
            vshard: vshard_id,
            plans: Vec::new(),
        },
    )
    .expect("store the reply");
}

fn frozen_vshards(state: &SharedState) -> BTreeSet<u32> {
    frozen_replies::stored_vshards(state.credentials.catalog()).expect("load")
}

/// Frozen replies of a vShard this node does not replicate go on the
/// next pass, though no scheduler or pending forget names the vShard.
/// A replicated vShard keeps its rows.
#[test]
fn frozen_replies_of_an_unreplicated_vshard_go_on_the_next_pass() {
    let (state, _dir) = state();
    store_frozen(&state, VSHARD, 3);
    store_frozen(&state, VSHARD + 1, 3);
    assert!(pending(&state).is_empty());

    retry_pending_forgets(&state, &[VSHARD + 1]);

    assert_eq!(frozen_vshards(&state), BTreeSet::from([VSHARD + 1]));
    assert!(pending(&state).is_empty());
}

/// A reply the apply loop stores after its vShard's forget ran goes on
/// the next pass.
#[test]
fn a_frozen_reply_stored_after_the_forget_goes_on_the_next_pass() {
    let (state, _dir) = state();
    store_frozen(&state, VSHARD, 3);
    forget_left_vshards(&state, &[VSHARD]);
    assert!(frozen_vshards(&state).is_empty());

    store_frozen(&state, VSHARD, 4);
    retry_pending_forgets(&state, &[]);

    assert!(frozen_vshards(&state).is_empty());
}

/// Boot names a vShard whose frozen replies wait, and a pass before
/// membership settles keeps them.
#[test]
fn boot_frozen_rows_wait_for_membership() {
    let (state, _dir) = booting_state();
    store_frozen(&state, VSHARD, 3);
    let holding = frozen_replies::restore_at_boot(&state).expect("restore");
    assert_eq!(holding, BTreeSet::from([VSHARD]));
    seed_at_boot(&state, holding);

    retry_pending_forgets(&state, &[]);
    assert_eq!(frozen_vshards(&state), BTreeSet::from([VSHARD]));

    state
        .data_groups_replayed
        .store(true, std::sync::atomic::Ordering::Release);
    retry_pending_forgets(&state, &[]);
    assert!(frozen_vshards(&state).is_empty());
}

/// A pending vShard hosted again leaves the set, and its rows stay.
#[test]
fn a_rehosted_vshard_leaves_the_set_without_a_purge() {
    let (state, _dir) = state();
    save_row(&state, VSHARD);
    state
        .credentials
        .catalog()
        .fail_next_calvin_barrier_replace_for_test();
    forget_left_vshards(&state, &[VSHARD]);
    assert_eq!(pending(&state), BTreeSet::from([VSHARD]));

    retry_pending_forgets(&state, &[VSHARD]);
    assert!(pending(&state).is_empty());
    assert_eq!(row_vshards(&state), BTreeSet::from([VSHARD]));
}

/// Boot names every vShard that holds rows. The first pass removes the
/// rows of the vShards this node does not host and keeps the rest.
#[test]
fn boot_rows_of_an_unhosted_vshard_go_on_the_first_pass() {
    let (state, _dir) = state();
    save_row(&state, VSHARD);
    save_row(&state, VSHARD + 1);

    let holding = barrier_store::restore_at_boot(&state).expect("restore");
    assert_eq!(holding, BTreeSet::from([VSHARD, VSHARD + 1]));
    state
        .calvin
        .forget_pending
        .lock()
        .expect("pending set")
        .extend(holding);

    retry_pending_forgets(&state, &[VSHARD + 1]);
    assert!(pending(&state).is_empty());
    assert_eq!(row_vshards(&state), BTreeSet::from([VSHARD + 1]));
    assert_eq!(
        state.calvin.read_results.waiting_txns(VSHARD),
        0,
        "the unhosted vShard's buffer goes with its rows"
    );
    assert_eq!(state.calvin.read_results.waiting_txns(VSHARD + 1), 1);
}

/// A pass that runs before boot recovery forgets nothing, even when its
/// routing omits a group this node replicates. Recovery waits for the
/// group's leader. The first pass after it keeps the state of every
/// replicated vShard.
#[tokio::test]
async fn an_early_pass_never_purges_a_replicated_vshard() {
    let (state, _dir) = booting_state();
    let leader = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let status_leader = Arc::clone(&leader);
    let status_fn: Arc<dyn Fn() -> Vec<nodedb_cluster::GroupStatus> + Send + Sync> =
        Arc::new(move || {
            vec![nodedb_cluster::GroupStatus {
                group_id: 1,
                role: "Leader".into(),
                leader_id: status_leader.load(std::sync::atomic::Ordering::Acquire),
                term: 1,
                commit_index: 0,
                last_applied: 0,
                last_log_index: 0,
                snapshot_index: 0,
                retained_bytes: 0,
                replica_state: nodedb_raft::ReplicaState::Whole,
                member_count: 1,
                learner_count: 0,
                vshard_count: 1,
            }]
        });
    assert!(state.raft_status_fn.set(status_fn).is_ok());

    save_row(&state, VSHARD);
    state.calvin.applied.install(VSHARD, 2, BTreeSet::new());
    let holding = barrier_store::restore_at_boot(&state).expect("restore");
    seed_at_boot(&state, holding);
    assert_eq!(pending(&state), BTreeSet::from([VSHARD]));

    // The routing omits this node: membership has not settled.
    retry_pending_forgets(&state, &replicated_vshards(&routing(&[OTHER]), NODE));
    assert_eq!(pending(&state), BTreeSet::from([VSHARD]));
    assert_eq!(row_vshards(&state), BTreeSet::from([VSHARD]));
    assert!(state.calvin.applied.get(VSHARD).is_some());

    // The group elects, and boot recovery finishes.
    leader.store(NODE, std::sync::atomic::Ordering::Release);
    crate::bootstrap::data_group_recovery::await_data_group_recovery(
        &state,
        nodedb_types::config::tuning::DataGroupRecoveryTimeout(std::time::Duration::from_secs(60)),
    )
    .await
    .expect("recovery");
    assert!(
        state
            .data_groups_replayed
            .load(std::sync::atomic::Ordering::Acquire)
    );
    retry_pending_forgets(&state, &replicated_vshards(&routing(&[NODE]), NODE));
    assert!(pending(&state).is_empty());
    assert_eq!(row_vshards(&state), BTreeSet::from([VSHARD]));
    assert!(state.calvin.applied.get(VSHARD).is_some());
}

/// A learner replicates its group, so its vShards count as replicated.
#[test]
fn a_learner_replicates_its_groups_vshards() {
    let mut table = RoutingTable::uniform(1, &[OTHER], 1);
    table.set_group_learners(1, vec![NODE]);
    assert!(
        replicated_vshards(&RwLock::new(table), NODE)
            .binary_search(&VSHARD)
            .is_ok()
    );
    assert!(replicated_vshards(&routing(&[OTHER]), NODE).is_empty());
}

/// An unreplicated vShard with only an applied ledger and a base is
/// forgotten on the first pass after the data groups replay.
#[test]
fn an_unreplicated_ledger_and_base_are_forgotten() {
    let (state, _dir) = state();
    let catalog = state.credentials.catalog();
    state.calvin.applied.install(VSHARD, 4, BTreeSet::new());
    state
        .calvin
        .bases
        .record_kept(catalog, &[(VSHARD, 1)])
        .expect("record the base");
    seed_at_boot(&state, BTreeSet::new());
    assert_eq!(pending(&state), BTreeSet::from([VSHARD]));

    retry_pending_forgets(&state, &replicated_vshards(&routing(&[OTHER]), NODE));
    assert!(pending(&state).is_empty());
    assert!(state.calvin.applied.get(VSHARD).is_none());
    assert!(state.calvin.bases.base(VSHARD).is_none());
    assert!(
        catalog
            .load_calvin_bases()
            .expect("load bases")
            .iter()
            .all(|(vshard_id, _)| *vshard_id != VSHARD)
    );
    assert!(
        catalog
            .load_all_calvin_applied()
            .expect("load ledgers")
            .iter()
            .filter(|stored| stored.vshard_id == VSHARD)
            .all(|stored| {
                stored.fully_applied_epoch == NOT_YET_APPLIED_EPOCH && stored.tail.is_empty()
            }),
        "a stored ledger of the vShard is a reset one"
    );
}
