use crate::bridge::dispatch::Dispatcher;
use crate::control::catalog_entry::CatalogEntry;
use crate::control::cluster::test_one_node;
use crate::control::security::catalog::sequence_types::StoredSequence;
use crate::control::security::credential::CredentialStore;
use crate::wal::WalManager;

use super::super::connection::{ConnectionId, SessionId};
use super::super::ddl_compensate::compensate_finalized;
use super::super::store::SessionStore;
use super::super::{conn_scope, ddl_buffer};
use super::{
    DdlCommitPlan, PendingDdlHandle, PendingDdlObject, SharedState, begin_commit, finalize_pending,
    reverse_create,
};

use std::sync::Arc;

/// A fresh `SessionStore` with no session registered under the returned
/// id, so `own_lease_hold_count` reports `0` — the tests in this module
/// exercise no self-drain scenario, and this fixture must not change
/// their outcome.
fn test_session() -> (SessionStore, SessionId) {
    (
        SessionStore::new(),
        SessionId::from(ConnectionId::new(1).expect("nonzero connection id")),
    )
}

/// A state no boot wired to a cluster. A COMMIT with nothing buffered
/// never reaches the metadata group, so it needs none.
fn unbooted_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let credentials = Arc::new(
        CredentialStore::open(&dir.path().join("system.redb")).expect("open credential store"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new_with_credentials(dispatcher, wal, credentials, false)
        .expect("construct shared state");
    crate::bootstrap::state_wiring::install_gateway(&state).expect("install gateway");
    (state, dir)
}

/// Buffer one `PutSequence` and reserve it via `begin_commit` through the
/// metadata group of `state`.
async fn propose_one_sequence<'a>(state: &'a SharedState, name: &str) -> PendingDdlHandle<'a> {
    let stored = StoredSequence::new(0, 7, name.into(), "alice".into());
    let (sessions, session_id) = test_session();
    let plan = conn_scope::scoped(async {
        ddl_buffer::activate();
        assert!(ddl_buffer::try_buffer(CatalogEntry::PutSequence(Box::new(
            stored
        ))));
        begin_commit(state, &sessions, session_id).await
    })
    .await
    .expect("begin_commit must succeed");
    match plan {
        DdlCommitPlan::Pending(handle) => handle,
        DdlCommitPlan::None => panic!("a buffered sequence must reserve a pending record"),
    }
}

/// A COMMIT that buffered DDL on a state with no metadata group is refused
/// with a typed error. No catalog row is written.
#[tokio::test]
async fn buffered_ddl_without_a_metadata_group_is_refused() {
    let (state, _dir) = unbooted_state();
    let (sessions, session_id) = test_session();
    let refused = conn_scope::scoped(async {
        ddl_buffer::activate();
        let stored = StoredSequence::new(0, 7, "orders_seq".into(), "alice".into());
        assert!(ddl_buffer::try_buffer(CatalogEntry::PutSequence(Box::new(
            stored
        ))));
        begin_commit(&state, &sessions, session_id).await.is_err()
    })
    .await;
    assert!(refused, "no metadata group, no COMMIT of buffered DDL");
    assert!(
        state
            .credentials
            .catalog()
            .get_sequence(0, 7, "orders_seq")
            .expect("catalog read")
            .is_none(),
        "a refused COMMIT writes no catalog row"
    );
}

/// Buffer `entries` in one connection scope and commit them as COMMIT
/// does: `begin_commit`, then `finalize_pending` on the pending plan.
/// True when both succeeded.
async fn buffer_and_commit(state: &SharedState, entries: Vec<CatalogEntry>) -> bool {
    let (sessions, session_id) = test_session();
    conn_scope::scoped(async {
        ddl_buffer::activate();
        for entry in entries {
            assert!(ddl_buffer::try_buffer(entry), "buffer is active");
        }
        match begin_commit(state, &sessions, session_id)
            .await
            .expect("begin_commit must not error")
        {
            DdlCommitPlan::Pending(handle) => finalize_pending(state, handle).await.is_ok(),
            DdlCommitPlan::None => panic!("buffer was non-empty"),
        }
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commit_populates_the_sequence_registry() {
    let cluster = test_one_node::boot().await;
    let state = &cluster.state;
    assert!(
        !state.sequence_registry.exists(0, 7, "orders_seq"),
        "registry starts empty"
    );

    let stored = StoredSequence::new(0, 7, "orders_seq".into(), "alice".into());
    let ok = buffer_and_commit(state, vec![CatalogEntry::PutSequence(Box::new(stored))]).await;

    assert!(ok, "the commit must not abort");
    let written = state
        .credentials
        .catalog()
        .get_sequence(0, 7, "orders_seq")
        .expect("catalog read")
        .expect("the commit wrote the sequence");
    assert_eq!(written.descriptor_version, 1);
    assert_ne!(written.modification_hlc, nodedb_types::Hlc::ZERO);
    assert!(
        state.sequence_registry.exists(0, 7, "orders_seq"),
        "the applied commit must run the post-apply sync phase: without it the catalog \
         and the live registry disagree until restart, and NEXTVAL / DROP SEQUENCE \
         report the sequence as missing"
    );
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commit_installs_a_replicated_grant() {
    use crate::control::security::identity::Permission;

    let cluster = test_one_node::boot().await;
    let state = &cluster.state;
    let stored =
        state
            .permissions
            .prepare_permission("widgets", "analyst", Permission::Read, "alice");
    assert!(
        !state
            .permissions
            .permission_exists("widgets", "analyst", Permission::Read),
        "grant cache starts empty"
    );

    let ok = buffer_and_commit(state, vec![CatalogEntry::PutPermission(Box::new(stored))]).await;

    assert!(ok, "the commit must not abort");
    assert!(
        state
            .permissions
            .permission_exists("widgets", "analyst", Permission::Read),
        "the applied commit must install the replicated grant, or the evaluator keeps \
         refusing a grant the catalog already holds"
    );
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commit_hooks_every_buffered_entry() {
    let cluster = test_one_node::boot().await;
    let state = &cluster.state;
    let entries = vec![
        CatalogEntry::PutSequence(Box::new(StoredSequence::new(
            0,
            7,
            "first_seq".into(),
            "alice".into(),
        ))),
        CatalogEntry::PutSequence(Box::new(StoredSequence::new(
            0,
            7,
            "second_seq".into(),
            "alice".into(),
        ))),
    ];

    assert!(
        buffer_and_commit(state, entries).await,
        "the commit must not abort"
    );
    assert!(state.sequence_registry.exists(0, 7, "first_seq"));
    assert!(
        state.sequence_registry.exists(0, 7, "second_seq"),
        "the hook must run per entry, not once for the batch"
    );
    cluster.shutdown().await;
}

#[tokio::test]
async fn flush_outside_a_transaction_is_inert() {
    let (state, _dir) = unbooted_state();
    let (sessions, session_id) = test_session();
    let is_none = conn_scope::scoped(async {
        matches!(
            begin_commit(&state, &sessions, session_id)
                .await
                .expect("begin_commit must not error"),
            DdlCommitPlan::None
        )
    })
    .await;
    assert!(is_none, "no buffer means nothing to flush");
}

#[tokio::test]
async fn begin_commit_on_empty_active_buffer_is_none() {
    let (state, _dir) = unbooted_state();
    let (sessions, session_id) = test_session();
    let result = conn_scope::scoped(async {
        ddl_buffer::activate();
        begin_commit(&state, &sessions, session_id).await
    })
    .await;
    assert!(
        matches!(
            result.expect("begin_commit must not error on an empty buffer"),
            DdlCommitPlan::None
        ),
        "an empty (but activated) buffer has nothing to reserve"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn propose_then_finalize_drops_the_pending_record_and_releases_the_lease() {
    let cluster = test_one_node::boot().await;
    let state = &cluster.state;
    let handle = propose_one_sequence(state, "orders_seq").await;
    let token = handle.token;
    assert!(
        state.pending_ddl.contains(token),
        "begin_commit must reserve a pending record"
    );

    finalize_pending(state, handle)
        .await
        .expect("finalize_pending must succeed");

    assert!(
        !state.pending_ddl.contains(token),
        "finalize_pending must drop the pending record"
    );
    assert!(
        state
            .metadata_ddl
            .owner
            .lock()
            .expect("owner lock")
            .is_none(),
        "finalize_pending must release the preparation lease"
    );
    cluster.shutdown().await;
}

/// A reserved COMMIT that never finalizes leaves nothing behind: its
/// pending record is cancelled, the drain its alter started ends, and the
/// preparation lease is free again, without a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unfinalized_commit_cancels_its_record_and_ends_its_drains() {
    let cluster = test_one_node::boot().await;
    {
        let state = &cluster.state;
        let mut existing = crate::control::security::catalog::StoredCollection::stamped_for_test(
            7, "orders", "alice",
        );
        existing.descriptor_version = 3;
        state
            .credentials
            .catalog()
            .put_collection(nodedb_types::DatabaseId::DEFAULT, &existing)
            .expect("store the collection the commit alters");
        let mut altered = existing.clone();
        altered.owner = "bob".into();

        let (sessions, session_id) = test_session();
        let plan = conn_scope::scoped(async {
            ddl_buffer::activate();
            assert!(ddl_buffer::try_buffer(CatalogEntry::PutCollection(
                Box::new(altered)
            )));
            begin_commit(state, &sessions, session_id).await
        })
        .await
        .expect("begin_commit must succeed");
        let handle = match plan {
            DdlCommitPlan::Pending(handle) => handle,
            DdlCommitPlan::None => panic!("a buffered alter must reserve a pending record"),
        };
        let token = handle.token;
        let descriptor = nodedb_cluster::DescriptorId::new(
            0,
            7,
            nodedb_cluster::DescriptorKind::Collection,
            "orders",
        );
        assert!(state.pending_ddl.contains(token));
        assert!(
            state.lease_drain.is_draining(&descriptor, 3),
            "the reservation drains the altered collection"
        );

        drop(handle);

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let owner_free = state
                .metadata_ddl
                .owner
                .lock()
                .expect("owner lock")
                .is_none();
            if !state.pending_ddl.contains(token)
                && !state.lease_drain.is_draining(&descriptor, 3)
                && owner_free
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "an unfinalized commit left state behind: record={} draining={} lease_held={}",
                state.pending_ddl.contains(token),
                state.lease_drain.is_draining(&descriptor, 3),
                !owner_free
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }
    cluster.shutdown().await;
}

#[test]
fn reverse_create_purges_a_created_collection() {
    let stored = crate::control::security::catalog::StoredCollection::new(7, "orders", "alice");
    let reversed = reverse_create(&CatalogEntry::PutCollection(Box::new(stored)))
        .expect("PutCollection reverses");
    assert!(matches!(
        reversed,
        CatalogEntry::PurgeCollection { tenant_id: 7, name, .. } if name == "orders"
    ));
}

#[test]
fn reverse_create_deletes_a_created_sequence() {
    let stored = StoredSequence::new(0, 7, "orders_seq".into(), "alice".into());
    let reversed =
        reverse_create(&CatalogEntry::PutSequence(Box::new(stored))).expect("PutSequence reverses");
    assert!(matches!(
        reversed,
        CatalogEntry::DeleteSequence {
            database_id: 0,
            tenant_id: 7,
            name,
            ..
        } if name == "orders_seq"
    ));
}

#[test]
fn reverse_create_rejects_an_unreversible_kind() {
    let err = reverse_create(&CatalogEntry::DeleteSequence {
        database_id: 0,
        tenant_id: 7,
        name: "orders_seq".into(),
        target_descriptor_version: 0,
        target_hlc: nodedb_types::Hlc::ZERO,
    });
    assert!(
        err.is_err(),
        "no create-shaped reversal exists for a Delete entry"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compensate_finalized_proposes_a_reversal_batch_for_a_create() {
    let cluster = test_one_node::boot().await;
    let state = &cluster.state;
    let handle = propose_one_sequence(state, "orders_seq").await;
    let objects: Vec<PendingDdlObject> = handle.objects().to_vec();
    finalize_pending(state, handle)
        .await
        .expect("finalize_pending must succeed");

    compensate_finalized(state, &objects)
        .await
        .expect("compensate_finalized must propose a reversal batch for the finalized create");
    assert!(
        state
            .credentials
            .catalog()
            .get_sequence(0, 7, "orders_seq")
            .expect("read sequence")
            .is_none(),
        "the reversal must delete the sequence the transaction created"
    );
    cluster.shutdown().await;
}

/// A DDL that lands between the finalize and the compensation owns the
/// descriptor. The reversal is refused, and the later row survives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compensate_finalized_refuses_a_descriptor_changed_after_finalize() {
    let cluster = test_one_node::boot().await;
    let state = &cluster.state;
    let handle = propose_one_sequence(state, "orders_seq").await;
    let objects: Vec<PendingDdlObject> = handle.objects().to_vec();
    finalize_pending(state, handle)
        .await
        .expect("finalize_pending must succeed");

    let catalog = state.credentials.catalog();
    let mut later = catalog
        .get_sequence(0, 7, "orders_seq")
        .expect("read sequence")
        .expect("finalize created the sequence");
    later.descriptor_version += 1;
    later.modification_hlc = state.hlc_clock.now();
    catalog
        .put_sequence(&later)
        .expect("write later incarnation");

    assert!(
        compensate_finalized(state, &objects).await.is_err(),
        "a reversal over a later DDL must fail, never report success"
    );
    let surviving = catalog
        .get_sequence(0, 7, "orders_seq")
        .expect("read sequence")
        .expect("the later incarnation must survive");
    assert_eq!(surviving.modification_hlc, later.modification_hlc);
    cluster.shutdown().await;
}

fn buffered_collection_entry(
    entry: CatalogEntry,
    create_must_be_absent: bool,
) -> ddl_buffer::BufferedDdl {
    ddl_buffer::BufferedDdl {
        entry,
        audit: None,
        effects: Vec::new(),
        guard: None,
        seen: None,
        create_must_be_absent,
    }
}

fn seed_collection(
    state: &SharedState,
    name: &str,
    owner: &str,
    is_active: bool,
) -> crate::control::security::catalog::StoredCollection {
    let mut existing = crate::control::security::catalog::StoredCollection::new(7, name, owner);
    existing.is_active = is_active;
    existing.descriptor_version = 1;
    existing.modification_hlc = state.hlc_clock.now();
    existing.incarnation = existing.modification_hlc;
    state
        .credentials
        .catalog()
        .put_collection(existing.database_id, &existing)
        .expect("seed existing collection");
    existing
}

#[test]
fn check_collection_creates_rejects_live_committed_collision() {
    let (state, _dir) = unbooted_state();
    let catalog = state.credentials.catalog();
    seed_collection(&state, "t1", "alice", true);

    let candidate = crate::control::security::catalog::StoredCollection::new(7, "t1", "bob");
    let buffered = vec![buffered_collection_entry(
        CatalogEntry::PutCollection(Box::new(candidate)),
        true,
    )];
    let err = super::check_collection_creates(&buffered, catalog)
        .expect_err("plain CREATE over a live committed collection must fail");
    assert!(
        err.to_string().contains("already exists"),
        "expected already exists error, got: {err}"
    );
}

#[test]
fn check_collection_creates_rejects_dropped_committed_collision_without_purge() {
    let (state, _dir) = unbooted_state();
    let catalog = state.credentials.catalog();
    seed_collection(&state, "t1", "alice", false);

    let candidate = crate::control::security::catalog::StoredCollection::new(7, "t1", "bob");
    let buffered = vec![buffered_collection_entry(
        CatalogEntry::PutCollection(Box::new(candidate)),
        true,
    )];
    let err = super::check_collection_creates(&buffered, catalog)
        .expect_err("plain CREATE over a dropped committed collection without purge must fail");
    assert!(
        err.to_string().contains("already exists"),
        "expected already exists error, got: {err}"
    );
}

#[test]
fn check_collection_creates_allows_drop_then_create_and_create_then_alter() {
    let (state, _dir) = unbooted_state();
    let catalog = state.credentials.catalog();
    let existing = seed_collection(&state, "t1", "alice", true);

    let recreated = crate::control::security::catalog::StoredCollection::new(7, "t1", "bob");
    let altered = crate::control::security::catalog::StoredCollection::new(7, "t1", "bob");
    let buffered = vec![
        buffered_collection_entry(
            CatalogEntry::DeactivateCollection {
                database_id: existing.database_id.as_u64(),
                tenant_id: 7,
                name: "t1".into(),
                descriptor_version: 0,
                modification_hlc: nodedb_types::Hlc::ZERO,
            },
            false,
        ),
        buffered_collection_entry(CatalogEntry::PutCollection(Box::new(recreated)), true),
        buffered_collection_entry(CatalogEntry::PutCollection(Box::new(altered)), false),
    ];
    super::check_collection_creates(&buffered, catalog)
        .expect("DROP then CREATE then ALTER in one batch must pass");
}

#[test]
fn check_collection_creates_rejects_duplicate_creates_in_one_batch() {
    let (state, _dir) = unbooted_state();
    let catalog = state.credentials.catalog();
    let first = crate::control::security::catalog::StoredCollection::new(7, "t1", "alice");
    let second = crate::control::security::catalog::StoredCollection::new(7, "t1", "alice");
    let buffered = vec![
        buffered_collection_entry(CatalogEntry::PutCollection(Box::new(first)), true),
        buffered_collection_entry(CatalogEntry::PutCollection(Box::new(second)), true),
    ];
    let err = super::check_collection_creates(&buffered, catalog)
        .expect_err("two creates for the same name without a drop must fail");
    assert!(
        err.to_string().contains("already exists"),
        "expected already exists error, got: {err}"
    );
}
