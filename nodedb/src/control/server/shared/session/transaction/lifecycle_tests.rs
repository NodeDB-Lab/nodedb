use super::*;
use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_physical::physical_task::PostSetOp;

use crate::control::lease::QueryLeaseScope;
use crate::types::{DatabaseId, TenantId};

fn task() -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(1),
        plan: PhysicalPlan::Meta(nodedb_physical::physical_plan::MetaOp::WalAppend {
            payload: Vec::new(),
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

#[test]
fn transaction_lifecycle() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5000".parse().unwrap();
    store.ensure_session(addr);

    assert_eq!(store.transaction_state(addr), TransactionState::Idle);

    store.begin(addr).unwrap();
    assert_eq!(store.transaction_state(addr), TransactionState::InBlock);

    store.commit(addr);
    assert_eq!(store.transaction_state(addr), TransactionState::Idle);

    store.begin(addr).unwrap();
    store.fail_transaction(addr);
    assert_eq!(store.transaction_state(addr), TransactionState::Failed);

    store.rollback(addr).unwrap();
    assert_eq!(store.transaction_state(addr), TransactionState::Idle);
}

#[test]
fn commit_returns_lease_holders_after_transitioning_session_to_idle() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:6012".parse().expect("address");
    store.ensure_session(addr);
    store.begin(addr).expect("begin");

    let scope = Arc::new(QueryLeaseScope::empty());
    assert!(store.buffer_write(addr, task()));
    assert!(store.attach_tx_lease_scope_since(addr, 0, Arc::clone(&scope)));

    let (tasks, holders) = store.commit(addr);
    assert_eq!(tasks.len(), 1);
    assert_eq!(holders.len(), 1);
    assert!(
        holders[0]
            .as_ref()
            .is_some_and(|holder| Arc::ptr_eq(holder, &scope))
    );
    assert_eq!(store.transaction_state(addr), TransactionState::Idle);
    store.read_session(addr, |session| {
        assert!(session.tx_buffer.is_empty());
        assert!(session.tx_lease_scopes.is_empty());
    });

    // The returned holders, which `run_commit` owns, keep the scope alive
    // after the session has transitioned to Idle.
    assert_eq!(Arc::strong_count(&scope), 2);
    drop(holders);
    assert_eq!(Arc::strong_count(&scope), 1);
}

#[test]
fn chain_access_mode_captures_active_mode_and_is_none_when_idle() {
    use nodedb_sql::txn_control::AccessMode;

    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:6013".parse().expect("address");
    store.ensure_session(addr);

    assert_eq!(store.chain_access_mode(addr), None);

    store
        .begin_with_access(addr, Some(AccessMode::ReadOnly))
        .expect("begin ro");
    assert_eq!(store.chain_access_mode(addr), Some(AccessMode::ReadOnly));
    store.fail_transaction(addr);
    assert_eq!(store.chain_access_mode(addr), Some(AccessMode::ReadOnly));
    store.rollback(addr).expect("rollback");
    assert_eq!(store.chain_access_mode(addr), None);

    store.set_parameter(addr, "default_transaction_read_only".into(), "on".into());
    store
        .begin_with_access(addr, Some(AccessMode::ReadWrite))
        .expect("begin rw");
    assert_eq!(store.chain_access_mode(addr), Some(AccessMode::ReadWrite));
    store.commit(addr);

    store.begin(addr).expect("begin default ro");
    assert_eq!(store.chain_access_mode(addr), Some(AccessMode::ReadOnly));
    assert!(store.apply_transaction_read_only(addr, false, false));
    assert_eq!(store.chain_access_mode(addr), Some(AccessMode::ReadWrite));
}
