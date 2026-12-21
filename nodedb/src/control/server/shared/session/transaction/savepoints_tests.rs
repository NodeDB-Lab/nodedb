use super::*;
use std::sync::Arc;

use nodedb_physical::physical_plan::{MetaOp, PhysicalPlan};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use crate::control::lease::QueryLeaseScope;
use crate::control::server::shared::session::state::PendingOffsetCommit;
use crate::types::{DatabaseId, TenantId, VShardId};

fn task() -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(1),
        plan: PhysicalPlan::Meta(MetaOp::WalAppend {
            payload: Vec::new(),
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

#[test]
fn savepoint_rollback_truncates_aligned_lease_holders() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:6010".parse().expect("address");
    store.ensure_session(addr);
    store.begin(addr).expect("begin");

    let scope = Arc::new(QueryLeaseScope::empty());
    assert!(store.buffer_write(addr, task()));
    assert!(store.attach_tx_lease_scope_since(addr, 0, Arc::clone(&scope)));
    store.create_savepoint(addr, "sp".into(), 1, 0);
    assert!(store.buffer_write(addr, task()));
    assert!(store.attach_tx_lease_scope_since(addr, 1, Arc::clone(&scope)));

    store
        .rollback_to_savepoint(addr, "sp")
        .expect("rollback to savepoint");
    store.read_session(addr, |session| {
        assert_eq!(session.tx_buffer.len(), 1);
        assert_eq!(session.tx_buffer.len(), session.tx_lease_scopes.len());
        assert!(session.tx_lease_scopes[0].is_some());
    });
}

#[test]
fn rollback_to_savepoint_discards_deferred_offsets_after_the_mark() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:6013".parse().expect("address");
    store.ensure_session(addr);
    store.begin(addr).expect("begin");

    let before = PendingOffsetCommit {
        database_id: DatabaseId::DEFAULT,
        tenant_id: 1,
        stream: "orders".into(),
        group: "analytics".into(),
        partition_id: 0,
        offset: crate::event::cdc::CdcOffset::new(10, 1),
    };
    assert!(store.defer_offset_commit(addr, before));
    store.create_savepoint(addr, "sp".into(), 1, 0);
    assert!(store.defer_offset_commit(
        addr,
        PendingOffsetCommit {
            database_id: DatabaseId::DEFAULT,
            tenant_id: 1,
            stream: "orders".into(),
            group: "analytics".into(),
            partition_id: 0,
            offset: crate::event::cdc::CdcOffset::new(20, 1),
        },
    ));

    store
        .rollback_to_savepoint(addr, "sp")
        .expect("rollback to savepoint");
    let pending = store.take_pending_offsets(addr);
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].offset, crate::event::cdc::CdcOffset::new(10, 1));
}

#[test]
fn rollback_to_savepoint_leaves_an_aborted_block_usable() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:6014".parse().expect("address");
    store.ensure_session(addr);
    store.begin(addr).expect("begin");
    store.create_savepoint(addr, "sp".into(), 1, 0);
    store.fail_transaction(addr);
    assert_eq!(store.transaction_state(addr), TransactionState::Failed);

    store
        .rollback_to_savepoint(addr, "sp")
        .expect("rollback to savepoint");
    assert_eq!(store.transaction_state(addr), TransactionState::InBlock);
}

/// An unknown name is `3B001`. A missing session is `25P01`.
#[test]
fn savepoint_stack_refusals_carry_their_transaction_codes() {
    use nodedb_types::error::ErrorCode;

    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:6015".parse().expect("address");
    store.ensure_session(addr);
    store.begin(addr).expect("begin");
    for error in [
        store.release_savepoint(addr, "missing").map(|_| ()),
        store.rollback_to_savepoint(addr, "missing").map(|_| ()),
    ] {
        let public = crate::error_classify::classify(&error.expect_err("unknown savepoint"));
        assert_eq!(public.code(), ErrorCode::INVALID_SAVEPOINT_SPECIFICATION);
    }

    let gone: std::net::SocketAddr = "127.0.0.1:6016".parse().expect("address");
    for error in [
        store.release_savepoint(gone, "sp").map(|_| ()),
        store.rollback_to_savepoint(gone, "sp").map(|_| ()),
    ] {
        let public = crate::error_classify::classify(&error.expect_err("no session"));
        assert_eq!(public.code(), ErrorCode::NO_ACTIVE_SQL_TRANSACTION);
    }
}

#[test]
fn rollback_to_savepoint_truncates_dp_staged_markers_and_lease_holds() {
    use super::super::super::state::DpStagedMarker;

    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:6017".parse().expect("address");
    store.ensure_session(addr);
    store.begin(addr).expect("begin");

    let scope_before = Arc::new(QueryLeaseScope::empty());
    let scope_after = Arc::new(QueryLeaseScope::empty());
    assert!(store.record_dp_staged(
        addr,
        DpStagedMarker {
            vshard_id: VShardId::new(1),
            database_id: DatabaseId::DEFAULT,
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "before"),
            incarnation_kind: nodedb_cluster::calvin::types::IncarnationKind::Collection,
            sum_targets: Vec::new(),
            adds_storage: true,
            lease_scope: Some(Arc::clone(&scope_before)),
        },
    ));
    store.create_savepoint(addr, "sp".into(), 1, 0);
    assert!(store.record_dp_staged(
        addr,
        DpStagedMarker {
            vshard_id: VShardId::new(2),
            database_id: DatabaseId::DEFAULT,
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "after"),
            incarnation_kind: nodedb_cluster::calvin::types::IncarnationKind::Collection,
            sum_targets: Vec::new(),
            adds_storage: false,
            lease_scope: Some(Arc::clone(&scope_after)),
        },
    ));
    assert_eq!(Arc::strong_count(&scope_after), 2);

    store
        .rollback_to_savepoint(addr, "sp")
        .expect("rollback to savepoint");
    let markers = store.dp_staged_markers(addr);
    assert_eq!(markers.len(), 1);
    assert_eq!(markers[0].vshard_id, VShardId::new(1));
    drop(markers);
    assert_eq!(Arc::strong_count(&scope_before), 2);
    assert_eq!(Arc::strong_count(&scope_after), 1);
}

#[test]
fn rollback_to_savepoint_truncates_pending_notifies() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:6018".parse().expect("address");
    store.ensure_session(addr);
    store.begin(addr).expect("begin");

    store.buffer_notify(addr, DatabaseId::DEFAULT, "ch".into(), "before".into());
    store.create_savepoint(addr, "sp".into(), 1, 0);
    store.buffer_notify(addr, DatabaseId::DEFAULT, "ch".into(), "after".into());

    store
        .rollback_to_savepoint(addr, "sp")
        .expect("rollback to savepoint");
    store.read_session(addr, |session| {
        assert_eq!(
            session.pending_notifies,
            vec![(DatabaseId::DEFAULT, "ch".into(), "before".into())]
        );
    });
}
