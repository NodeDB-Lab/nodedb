use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, RwLock};

use nodedb_cluster::RoutingTable;
use nodedb_cluster::calvin::types::IncarnationKind;
use nodedb_types::{DatabaseId, QualifiedCollection, TenantId};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::bridge::envelope::Response;
use crate::control::security::identity::{DatabaseSet, Role};
use crate::control::server::shared::session::commit::run::run_commit;
use crate::control::server::shared::session::state::TransactionState;
use crate::wal::WalManager;

struct UnreachedDp;

impl TxnDataPlane for UnreachedDp {
    fn dispatch_no_wal<'a>(
        &'a self,
        _task: PhysicalTask,
    ) -> Pin<Box<dyn Future<Output = crate::Result<Response>> + Send + 'a>> {
        Box::pin(async {
            Err(crate::Error::Internal {
                detail: "unexpected dispatch".into(),
            })
        })
    }

    fn event_source(&self) -> crate::event::EventSource {
        crate::event::EventSource::User
    }
}

fn identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        0,
        "_dispatch_test",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

fn dp_marker(vshard: u32, collection: &str) -> DpStagedMarker {
    DpStagedMarker {
        vshard_id: VShardId::new(vshard),
        database_id: DatabaseId::DEFAULT,
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        incarnation_kind: IncarnationKind::Collection,
        sum_targets: Vec::new(),
        adds_storage: false,
        lease_scope: None,
    }
}

#[tokio::test]
async fn dp_staged_multishard_and_remote_leader_refuse_with_feature_not_supported() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("dp-dispatch.wal")).expect("wal"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let mut state = SharedState::new(dispatcher, wal).expect("state");

    // Multi-shard DP-staged commit refuses and rolls back session state.
    let sessions = SessionStore::new();
    let addr_multi: std::net::SocketAddr = "127.0.0.1:5340".parse().expect("addr");
    sessions.ensure_session(addr_multi);
    sessions.begin(addr_multi).expect("begin");
    assert!(sessions.record_dp_staged(addr_multi, dp_marker(1, "a")));
    assert!(sessions.record_dp_staged(addr_multi, dp_marker(2, "b")));
    match run_commit(
        &sessions,
        SessionId::from(&addr_multi),
        &identity(),
        &state,
        &UnreachedDp,
    )
    .await
    {
        CommitOutcome::Aborted {
            reason: AbortReason::Dispatch(crate::Error::FeatureNotSupported { .. }),
        } => {}
        _ => panic!("expected FeatureNotSupported abort for multi-shard DP-staged commit"),
    }
    assert_eq!(
        sessions.transaction_state(addr_multi),
        TransactionState::Idle
    );
    assert!(sessions.dp_staged_markers(addr_multi).is_empty());

    // Single-shard DP-staged commit with a remote leader refuses too.
    let routing = Arc::new(RwLock::new(RoutingTable::uniform(2, &[9, 10], 2)));
    Arc::get_mut(&mut state)
        .expect("sole state")
        .cluster_routing = Some(routing);
    let addr_remote: std::net::SocketAddr = "127.0.0.1:5341".parse().expect("addr");
    sessions.ensure_session(addr_remote);
    sessions.begin(addr_remote).expect("begin");
    assert!(sessions.record_dp_staged(addr_remote, dp_marker(0, "a")));
    match run_commit(
        &sessions,
        SessionId::from(&addr_remote),
        &identity(),
        &state,
        &UnreachedDp,
    )
    .await
    {
        CommitOutcome::Aborted {
            reason: AbortReason::Dispatch(crate::Error::FeatureNotSupported { .. }),
        } => {}
        _ => panic!("expected FeatureNotSupported abort for remote-leader DP-staged commit"),
    }
    assert_eq!(
        sessions.transaction_state(addr_remote),
        TransactionState::Idle
    );
    assert!(sessions.dp_staged_markers(addr_remote).is_empty());
}
