use super::*;
use std::sync::{Arc, Mutex, RwLock};

use tokio::sync::broadcast;

use nodedb_cluster::{MetadataCache, PendingDdlObject, encode_entry};
use nodedb_types::{DatabaseId, Hlc};

use crate::bridge::dispatch::Dispatcher;
use crate::control::catalog_entry;
use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::credential::CredentialStore;
use crate::control::state::SharedState;
use crate::wal::WalManager;

fn make_applier() -> (
    MetadataCommitApplier,
    Arc<RwLock<MetadataCache>>,
    Arc<CredentialStore>,
    tempfile::TempDir,
) {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let credentials =
        Arc::new(CredentialStore::open(&tmp.path().join("system.redb")).expect("open"));
    let cache = Arc::new(RwLock::new(MetadataCache::new()));
    let (tx, _rx) = broadcast::channel(16);
    let token_state = Arc::new(Mutex::new(std::collections::HashMap::new()));
    let applier = MetadataCommitApplier::new(cache.clone(), tx, credentials.clone(), token_state);
    (applier, cache, credentials, tmp)
}

fn put_collection_entry(name: &str) -> MetadataEntry {
    let stored = StoredCollection::stamped_for_test(7, name, "tester");
    let catalog_entry = CatalogEntry::PutCollection(Box::new(stored));
    MetadataEntry::CatalogDdl {
        payload: catalog_entry::encode(&catalog_entry).unwrap(),
    }
}

fn pending_create_object(name: &str) -> PendingDdlObject {
    PendingDdlObject::Create {
        entry: Box::new(put_collection_entry(name)),
    }
}

/// Install `token` as the DDL preparation owner, as an applied
/// `DdlPrepareAcquire` does. A pending propose and finalize apply only
/// under the owner's token.
fn own_ddl_lease(state: &SharedState, token: u64) {
    *state.metadata_ddl.owner.lock().unwrap() =
        Some(crate::control::metadata_proposer::DdlPrepareOwner {
            token,
            node_id: state.node_id,
            acquired_at: std::time::Instant::now(),
        });
}

/// A reclaimed owner's late propose and finalize apply nothing on any
/// replica, and a prepared entry under its token is skipped too.
#[tokio::test(flavor = "multi_thread")]
async fn a_reclaimed_owners_late_entries_apply_nothing() {
    let (applier, state, _core, _tmp) = make_applier_with_acknowledging_core();
    let dead = 21;
    let acquire = |token: u64, node_id: u64| MetadataEntry::DdlPrepareAcquire { token, node_id };
    let entries = [
        acquire(dead, 2),
        // The metadata leader reclaims the dead owner's lease.
        MetadataEntry::DdlPrepareRelease { token: dead },
        acquire(22, 3),
        MetadataEntry::DdlPendingPropose {
            token: dead,
            objects: vec![pending_create_object("late_pending")],
            proposed_at: Hlc::default(),
        },
        MetadataEntry::DdlPendingFinalize { token: dead },
        MetadataEntry::DdlPrepared {
            token: dead,
            entry: Box::new(put_collection_entry("late_prepared")),
        },
    ];
    let batch: Vec<_> = entries
        .iter()
        .zip(1u64..)
        .map(|(entry, index)| (index, encode_entry(entry).unwrap()))
        .collect();
    assert_eq!(applier.apply(&batch).await, 6, "no late entry wedges apply");

    assert!(
        !state.pending_ddl.contains(dead),
        "the late propose reserved nothing"
    );
    let catalog = state.credentials.catalog();
    for name in ["late_pending", "late_prepared"] {
        assert!(
            catalog
                .get_collection(DatabaseId::DEFAULT, 7, name)
                .unwrap()
                .is_none(),
            "{name} must not apply under a reclaimed token"
        );
    }
    assert_ne!(
        state
            .metadata_ddl
            .applied_token
            .load(std::sync::atomic::Ordering::Acquire),
        dead,
        "the dead owner's proposer must see its entries superseded"
    );
    assert_eq!(catalog.load_ddl_owner().unwrap(), Some((22, 3)));
}

/// An applier wired to a real `SharedState` (weak handle installed). Every
/// entry with host effects needs it: without it the apply returns a
/// transient error and the watermark stays put.
fn make_applier_with_shared() -> (MetadataCommitApplier, Arc<SharedState>, tempfile::TempDir) {
    let (applier, state, _data_sides, tmp) = applier_over_shared_state();
    // `_data_sides` drops here, so no Data Plane request is ever answered.
    (applier, state, tmp)
}

/// [`make_applier_with_shared`] with one Data Plane core that
/// acknowledges every request. A create's post-apply clears the name's
/// storage on every core before it registers, so an applied create needs
/// the answer. Runs inside a multi-thread tokio runtime: the core is a
/// spawned task, and the applier blocks its own worker for the post-apply.
fn make_applier_with_acknowledging_core() -> (
    MetadataCommitApplier,
    Arc<SharedState>,
    tokio::task::JoinHandle<()>,
    tempfile::TempDir,
) {
    let (applier, state, mut data_sides, tmp) = applier_over_shared_state();
    let side = data_sides.pop().expect("one data side");
    let core = tokio::spawn(crate::control::state::test_core::acknowledge_every_request(
        Arc::clone(&state),
        side,
    ));
    (applier, state, core, tmp)
}

/// An applier over a one-core `SharedState`, and that core's data side.
fn applier_over_shared_state() -> (
    MetadataCommitApplier,
    Arc<SharedState>,
    Vec<crate::bridge::dispatch::CoreChannelDataSide>,
    tempfile::TempDir,
) {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&tmp.path().join("test.wal")).expect("open wal"));
    let credentials =
        Arc::new(CredentialStore::open(&tmp.path().join("system.redb")).expect("open catalog"));
    let (dispatcher, data_sides) = Dispatcher::new(1, 64);
    let mut state = SharedState::new_with_credentials(dispatcher, wal, credentials, false)
        .expect("construct shared state");
    // A fixture whose data side drops never answers a Data Plane request.
    // Keep the request deadline short: the tests cover apply semantics,
    // not the production deadline. Sole reference here, so `get_mut`
    // always succeeds.
    Arc::get_mut(&mut state)
        .expect("sole reference to the fixture's SharedState")
        .tuning
        .network
        .default_deadline_secs = 1;
    let (tx, _rx) = broadcast::channel(16);
    let token_state = Arc::new(Mutex::new(std::collections::HashMap::new()));
    let applier = MetadataCommitApplier::new(
        state.metadata_cache.clone(),
        tx,
        state.credentials.clone(),
        token_state,
    );
    applier.install_shared(Arc::downgrade(&state));
    (applier, state, data_sides, tmp)
}

#[tokio::test(flavor = "multi_thread")]
async fn propose_then_finalize_applies_and_clears_the_record() {
    let (applier, state, _core, _tmp) = make_applier_with_acknowledging_core();
    let token = 1;
    own_ddl_lease(&state, token);
    let propose = MetadataEntry::DdlPendingPropose {
        token,
        objects: vec![pending_create_object("pending_orders")],
        proposed_at: Hlc::default(),
    };
    assert_eq!(
        applier.apply(&[(1, encode_entry(&propose).unwrap())]).await,
        1
    );
    assert!(
        state.pending_ddl.contains(token),
        "propose reserves the record"
    );
    assert!(
        state
            .credentials
            .catalog()
            .get_collection(DatabaseId::DEFAULT, 7, "pending_orders")
            .unwrap()
            .is_none(),
        "propose alone must not write the catalog"
    );

    let finalize = MetadataEntry::DdlPendingFinalize { token };
    assert_eq!(
        applier
            .apply(&[(2, encode_entry(&finalize).unwrap())])
            .await,
        2
    );
    assert!(
        !state.pending_ddl.contains(token),
        "finalize clears the record"
    );
    assert!(
        state
            .credentials
            .catalog()
            .get_collection(DatabaseId::DEFAULT, 7, "pending_orders")
            .unwrap()
            .is_some(),
        "finalize replays the reserved object's host-side effects"
    );

    // Double-apply (Raft re-delivery): no record left, so this must be a
    // silent no-op rather than an error or a repeat write.
    assert_eq!(
        applier
            .apply(&[(3, encode_entry(&finalize).unwrap())])
            .await,
        3
    );
    assert!(!state.pending_ddl.contains(token));
}

#[tokio::test(flavor = "multi_thread")]
async fn propose_then_cancel_clears_without_touching_the_catalog() {
    let (applier, state, _tmp) = make_applier_with_shared();
    let token = 2;
    own_ddl_lease(&state, token);
    let propose = MetadataEntry::DdlPendingPropose {
        token,
        objects: vec![pending_create_object("pending_widgets")],
        proposed_at: Hlc::default(),
    };
    assert_eq!(
        applier.apply(&[(1, encode_entry(&propose).unwrap())]).await,
        1
    );
    assert!(state.pending_ddl.contains(token));

    let cancel = MetadataEntry::DdlPendingCancel { token };
    assert_eq!(
        applier.apply(&[(2, encode_entry(&cancel).unwrap())]).await,
        2
    );
    assert!(
        !state.pending_ddl.contains(token),
        "cancel clears the record"
    );
    // The fixture's Data Plane never answers, so the spawned teardown
    // cannot succeed and remove the row: it was queued before the spawn.
    let queued = state
        .credentials
        .catalog()
        .load_pending_reclaim_queue()
        .unwrap();
    assert!(
        queued
            .iter()
            .any(|entry| entry.tenant_id == 7 && entry.name == "pending_widgets"),
        "cancel queues a durable reclaim for the teardown: {queued:?}"
    );
    assert!(
        state
            .credentials
            .catalog()
            .get_collection(DatabaseId::DEFAULT, 7, "pending_widgets")
            .unwrap()
            .is_none(),
        "cancel must never write the catalog"
    );

    // Double-apply (Raft re-delivery): no record left, must stay a no-op.
    assert_eq!(
        applier.apply(&[(3, encode_entry(&cancel).unwrap())]).await,
        3
    );
    assert!(!state.pending_ddl.contains(token));
}

/// A reclaim that fails before any durable retry is queued stops the
/// batch at its entry. The re-delivered entry runs the reclaim again.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread")]
async fn a_reclaim_with_no_retry_queued_stops_the_batch_and_redelivery_retries_it() {
    let (applier, state, _tmp) = make_applier_with_shared();
    let purge = MetadataEntry::CatalogDdl {
        payload: catalog_entry::encode(&CatalogEntry::PurgeCollection {
            database_id: DatabaseId::DEFAULT.as_u64(),
            tenant_id: 7,
            name: "orders".to_string(),
            target_descriptor_version: 0,
            target_hlc: Hlc::ZERO,
        })
        .unwrap(),
    };
    let batch = [(1, encode_entry(&purge).unwrap()), (2, Vec::new())];

    {
        let _fail = nodedb_types::fail_point::FailGuard::fail(
            "collection_reclaim::before_tombstone",
            "injected tombstone write error",
        );
        assert_eq!(
            applier.apply(&batch).await,
            0,
            "the failed reclaim stops the batch before its entry"
        );
    }
    assert!(
        state
            .credentials
            .catalog()
            .load_pending_reclaim_queue()
            .unwrap()
            .is_empty(),
        "the injected error precedes every durable reclaim step"
    );

    // Re-delivery: the reclaim runs again. The fixture's Data Plane never
    // answers, so it ends with a queued durable retry, which counts as done.
    assert_eq!(applier.apply(&batch).await, 2);
    let queued = state
        .credentials
        .catalog()
        .load_pending_reclaim_queue()
        .unwrap();
    assert!(
        queued
            .iter()
            .any(|entry| entry.tenant_id == 7 && entry.name == "orders"),
        "the re-delivered purge ran its reclaim: {queued:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn finalize_and_cancel_for_an_unknown_token_are_noops() {
    let (applier, state, _tmp) = make_applier_with_shared();
    let unknown = 999;
    assert_eq!(
        applier
            .apply(&[(
                1,
                encode_entry(&MetadataEntry::DdlPendingFinalize { token: unknown }).unwrap()
            )])
            .await,
        1,
        "finalize with no matching propose must not wedge the watermark"
    );
    assert_eq!(
        applier
            .apply(&[(
                2,
                encode_entry(&MetadataEntry::DdlPendingCancel { token: unknown }).unwrap()
            )])
            .await,
        2,
        "cancel with no matching propose must not wedge the watermark"
    );
    assert!(!state.pending_ddl.contains(unknown));
}

#[tokio::test(flavor = "multi_thread")]
async fn apply_put_collection_writes_through_to_redb() {
    let (applier, state, _core, _tmp) = make_applier_with_acknowledging_core();
    let bytes = encode_entry(&put_collection_entry("orders")).unwrap();
    assert_eq!(applier.apply(&[(11, bytes)]).await, 11);

    let cache_guard = state.metadata_cache.read().unwrap();
    assert_eq!(cache_guard.applied_index, 11);
    assert_eq!(cache_guard.catalog_entries_applied, 1);
    drop(cache_guard);

    let loaded = state
        .credentials
        .catalog()
        .get_collection(DatabaseId::DEFAULT, 7, "orders")
        .unwrap()
        .expect("present");
    assert_eq!(loaded.name, "orders");
    assert_eq!(loaded.owner, "tester");
}

/// Answer every request on `side` with `Ok`, and count the Registers.
async fn count_registers(
    state: Arc<SharedState>,
    mut side: crate::bridge::dispatch::CoreChannelDataSide,
    registers: Arc<std::sync::atomic::AtomicUsize>,
) {
    use crate::bridge::dispatch::BridgeResponse;
    use crate::bridge::envelope::{Payload, PhysicalPlan, Response, Status};
    loop {
        while let Ok(request) = side.request_rx.try_pop() {
            if matches!(
                request.inner.plan,
                PhysicalPlan::Document(nodedb_physical::physical_plan::DocumentOp::Register { .. })
            ) {
                registers.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            side.response_tx
                .try_push(BridgeResponse {
                    inner: Response {
                        request_id: request.inner.request_id,
                        status: Status::Ok,
                        attempt: 1,
                        partial: false,
                        payload: Payload::empty(),
                        watermark_lsn: crate::types::Lsn::ZERO,
                        error_code: None,
                        stage_vote: None,
                        read_vshards: crate::types::ReadShards::new(),
                        write_set: Vec::new(),
                        read_surrogates: None,
                    },
                })
                .expect("fake data-plane response queue has capacity");
        }
        state.poll_and_route_responses();
        tokio::task::yield_now().await;
    }
}

/// A post-apply no core acknowledges stops the batch at its entry, with
/// the catalog row written. The re-delivered entry finds the row and runs
/// the post-apply again, so the collection registers before the entry
/// counts as applied. A later re-delivery registers nothing.
#[tokio::test(flavor = "multi_thread")]
async fn an_unacknowledged_register_halts_and_redelivery_registers_again() {
    let (applier, state, mut data_sides, _tmp) = applier_over_shared_state();
    let mut side = data_sides.pop().expect("one data side");
    let batch = [(11, encode_entry(&put_collection_entry("owed")).unwrap())];

    assert_eq!(
        applier.apply(&batch).await,
        0,
        "no core answers, so the entry does not count as applied"
    );
    assert!(
        state
            .credentials
            .catalog()
            .get_collection(DatabaseId::DEFAULT, 7, "owed")
            .unwrap()
            .is_some(),
        "the catalog write landed before the post-apply"
    );

    // The first attempt's requests timed out. Their waiters are gone.
    while side.request_rx.try_pop().is_ok() {}
    let registers = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let core = tokio::spawn(count_registers(
        Arc::clone(&state),
        side,
        Arc::clone(&registers),
    ));

    assert_eq!(applier.apply(&batch).await, 11, "the re-delivery applies");
    let after_redelivery = registers.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        after_redelivery >= 1,
        "the re-delivered entry registers the collection"
    );

    assert_eq!(applier.apply(&batch).await, 11);
    assert_eq!(
        registers.load(std::sync::atomic::Ordering::SeqCst),
        after_redelivery,
        "an entry whose post-apply finished registers nothing again"
    );
    core.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn apply_deactivate_preserves_record() {
    let (applier, state, _core, _tmp) = make_applier_with_acknowledging_core();

    // Seed.
    assert_eq!(
        applier
            .apply(&[(1, encode_entry(&put_collection_entry("archived")).unwrap())])
            .await,
        1,
        "the seeding create applies"
    );

    let drop_entry = MetadataEntry::CatalogDdl {
        payload: catalog_entry::encode(&CatalogEntry::DeactivateCollection {
            database_id: 0,
            tenant_id: 7,
            name: "archived".into(),
            descriptor_version: 0,
            modification_hlc: nodedb_types::Hlc::ZERO,
        })
        .unwrap(),
    };
    applier
        .apply(&[(2, encode_entry(&drop_entry).unwrap())])
        .await;

    let loaded = state
        .credentials
        .catalog()
        .get_collection(DatabaseId::DEFAULT, 7, "archived")
        .unwrap()
        .expect("preserved");
    assert!(!loaded.is_active);
}

#[tokio::test]
async fn join_token_transition_updates_and_persists_shared_mirror() {
    let (applier, _cache, credentials, _tmp) = make_applier();
    let hash = [0x44; 32];
    let entries = [
        MetadataEntry::JoinTokenTransition {
            token_hash: hash,
            transition: nodedb_cluster::JoinTokenTransitionKind::Register {
                expires_at_ms: 10_000,
            },
            ts_ms: 1,
        },
        MetadataEntry::JoinTokenTransition {
            token_hash: hash,
            transition: nodedb_cluster::JoinTokenTransitionKind::BeginInFlight {
                node_addr: "127.0.0.1:9000".into(),
                lease_id: [0x55; 16],
            },
            ts_ms: 2,
        },
        MetadataEntry::JoinTokenTransition {
            token_hash: hash,
            transition: nodedb_cluster::JoinTokenTransitionKind::MarkConsumed {
                node_addr: "127.0.0.1:9000".into(),
                lease_id: [0x55; 16],
                recovery_bundle: vec![1, 2, 3],
            },
            ts_ms: 3,
        },
    ];
    for (offset, entry) in entries.iter().enumerate() {
        let index = offset as u64 + 1;
        assert_eq!(
            applier
                .apply(&[(index, encode_entry(entry).expect("encode"))])
                .await,
            index
        );
    }
    let persisted = credentials
        .catalog()
        .list_join_token_states()
        .expect("load token state");
    assert!(matches!(
        persisted.as_slice(),
        [nodedb_cluster::JoinTokenState {
            lifecycle: nodedb_cluster::JoinTokenLifecycle::Consumed { ts_ms: 3, .. },
            ..
        }]
    ));
}

/// Without `SharedState` a catalog DDL cannot land its host effects, so
/// the watermark stays below the entry and Raft re-delivers it.
#[tokio::test]
async fn catalog_ddl_without_shared_state_is_not_applied() {
    let (applier, _cache, credentials, _tmp) = make_applier();
    let bytes = encode_entry(&put_collection_entry("orders")).unwrap();
    assert_eq!(applier.apply(&[(4, bytes)]).await, 0);
    assert!(
        credentials
            .catalog()
            .get_collection(DatabaseId::DEFAULT, 7, "orders")
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn apply_empty_batch_is_noop() {
    let (applier, _cache, _credentials, _tmp) = make_applier();
    assert_eq!(applier.apply(&[]).await, 0);
}

#[tokio::test]
async fn apply_noop_entry_advances_cache_watermark() {
    let (applier, cache, _credentials, _tmp) = make_applier();
    // A committed Raft no-op (empty payload) at index 1 — the shape of every
    // group's first entry on a fresh single-node start. It mutates nothing, but
    // the cache watermark must advance in lockstep with the Raft applied index
    // the tick loop takes from the return value; otherwise the startup
    // applied-index sanity check reads a spurious gap and fails the boot.
    assert_eq!(applier.apply(&[(1, Vec::new())]).await, 1);
    assert_eq!(cache.read().unwrap().applied_index, 1);
    assert_eq!(
        cache.read().unwrap().catalog_entries_applied,
        0,
        "a no-op applies no catalog entry"
    );
}

/// Wall clock in nanoseconds since the epoch, matching what `HlcClock`
/// compares a remote observation against.
fn now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

/// A proposer's `proposed_at` must advance this node's clock, so a later
/// local stamp is causally after the remote DDL that preceded it.
#[tokio::test(flavor = "multi_thread")]
async fn a_proposers_hlc_advances_the_local_clock() {
    let (applier, state, _tmp) = make_applier_with_shared();
    let ahead = Hlc::new(now_ns() + 500_000_000, 0);
    own_ddl_lease(&state, 9);
    let propose = MetadataEntry::DdlPendingPropose {
        token: 9,
        objects: vec![pending_create_object("hlc_fold")],
        proposed_at: ahead,
    };
    assert_eq!(
        applier.apply(&[(1, encode_entry(&propose).unwrap())]).await,
        1
    );
    assert!(
        state.hlc_clock.peek() >= ahead,
        "the local clock must absorb a proposer's observation"
    );
}

/// A proposer whose clock runs far ahead must not drag this node forward.
/// The entry still applies — it is already committed.
#[tokio::test(flavor = "multi_thread")]
async fn a_far_future_proposer_hlc_is_refused_but_the_entry_still_applies() {
    let (applier, state, _tmp) = make_applier_with_shared();
    let far = Hlc::new(now_ns() + nodedb_types::MAX_CLOCK_SKEW_NS * 10, 0);
    own_ddl_lease(&state, 11);
    let propose = MetadataEntry::DdlPendingPropose {
        token: 11,
        objects: vec![pending_create_object("hlc_skew")],
        proposed_at: far,
    };
    assert_eq!(
        applier.apply(&[(1, encode_entry(&propose).unwrap())]).await,
        1
    );
    assert!(
        state.hlc_clock.peek() < far,
        "a skewed proposer must never move this node's clock"
    );
    assert!(
        state.pending_ddl.contains(11),
        "the committed entry must still apply — refusing the fold is the \
         protection, wedging the state machine is not"
    );
}

/// A topic the batch in progress creates is visible before the applied
/// watermark reaches its entry. The floor a reader stamps once it sees
/// the topic is at or above the entry that created it.
#[tokio::test(flavor = "multi_thread")]
async fn an_object_visible_mid_batch_yields_a_floor_at_its_entry() {
    let (applier, state, _tmp) = make_applier_with_shared();
    let topic = crate::event::topic::TopicDef {
        database_id: DatabaseId::DEFAULT,
        tenant_id: 1,
        name: "floor_feed".into(),
        retention: crate::event::cdc::stream_def::RetentionConfig::default(),
        owner: "tester".into(),
        created_at: 0,
        last_sequence: 0,
        last_lsn: 0,
        last_epoch: 0,
        modification_hlc: Hlc::ZERO,
    };
    let create = MetadataEntry::CatalogDdl {
        payload: catalog_entry::encode(&CatalogEntry::CreateTopicIfAbsent(Box::new(topic)))
            .unwrap(),
    };
    let watcher = state.applied_index_watcher(nodedb_cluster::METADATA_GROUP_ID);
    // The entry creating the topic sits inside a batch that ends later.
    let batch = [(7, encode_entry(&create).unwrap()), (8, Vec::new())];
    assert_eq!(applier.apply(&batch).await, 8);

    // The Raft loop bumps the applied watermark only after the batch
    // returns, so the topic is visible with `applied` still below it.
    assert!(
        state
            .ep_topic_registry
            .get(DatabaseId::DEFAULT, 1, "floor_feed")
            .is_some()
    );
    assert!(watcher.current() < 7);
    assert!(
        watcher.floor() >= 7,
        "a reader that sees the topic stamps a floor at or above its creation"
    );
}
