use std::sync::Arc;

use nodedb_physical::physical_plan::KvOp;
use nodedb_physical::physical_task::PostSetOp;

use crate::bridge::dispatch::Dispatcher;
use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::types::{DatabaseId, TenantId};
use crate::wal::WalManager;

use super::*;

fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct shared state");
    (state, dir)
}

fn enable_metering(state: &mut Arc<SharedState>) {
    Arc::get_mut(state)
        .expect("sole owner in test")
        .metering_config
        .enabled = true;
}

fn identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        1,
        "regular-user",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    )
}

fn buffered_task(plan: PhysicalPlan) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "widgets").vshard(),
        database_id: DatabaseId::DEFAULT,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

/// `KvOp::Put` is on `is_stageable_write`'s allow-list — a real
/// `Staged` route has already billed it at STATEMENT time
/// (`staging_gate::stage_write`), so a task shaped like this must be
/// skipped here or COMMIT will double-bill it.
fn stageable_task() -> PhysicalTask {
    buffered_task(PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "widgets"),
        key: Vec::new(),
        value: Vec::new(),
        ttl_ms: 0,
        surrogate: nodedb_types::Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    }))
}

/// `KvOp::Get` is not on `is_stageable_write`'s allow-list, so this
/// stands in for the non-stageable ("Buffered") route's shape — the one
/// `meter_committed_buffered_writes` must bill.
fn non_stageable_task() -> PhysicalTask {
    buffered_task(PhysicalPlan::Kv(KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "widgets"),
        key: Vec::new(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    }))
}

#[test]
fn meters_only_non_stageable_tasks() {
    let (mut state, _dir) = test_state();
    enable_metering(&mut state);
    let identity = identity();
    let buffered = vec![stageable_task(), non_stageable_task()];

    let scopes = resolve_buffered_write_scopes(&state, &identity, &buffered)
        .expect("resolve buffered write scopes");
    meter_committed_buffered_writes(&state, &buffered, &scopes);

    let events = state.usage_counter.drain();
    assert_eq!(
        events.len(),
        1,
        "the stageable task was already billed at statement time and must be skipped here"
    );
    assert_eq!(events[0].collection, "widgets");
    assert_eq!(events[0].engine, "kv");
}

#[test]
fn records_nothing_when_metering_disabled() {
    let (state, _dir) = test_state();
    assert!(!state.metering_config.enabled, "default config is disabled");
    let identity = identity();
    let buffered = vec![non_stageable_task()];

    let scopes = resolve_buffered_write_scopes(&state, &identity, &buffered)
        .expect("resolve buffered write scopes");
    meter_committed_buffered_writes(&state, &buffered, &scopes);

    assert_eq!(state.usage_counter.total_tokens(), 0);
}

#[test]
fn records_nothing_for_an_empty_buffer() {
    let (mut state, _dir) = test_state();
    enable_metering(&mut state);
    let identity = identity();

    let scopes = resolve_buffered_write_scopes(&state, &identity, &[])
        .expect("resolve buffered write scopes");
    meter_committed_buffered_writes(&state, &[], &scopes);

    assert_eq!(state.usage_counter.total_tokens(), 0);
}
