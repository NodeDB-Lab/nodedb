use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use nodedb_cluster::calvin::types::IncarnationKind;
use nodedb_types::id::VShardId;
use nodedb_types::{DatabaseId, QualifiedCollection, TenantId};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::bridge::envelope::Response;
use crate::control::security::identity::{AuthenticatedIdentity, DatabaseSet, Role};
use crate::control::server::shared::session::commit::ts_rejections::RejectedByCollection;
use crate::wal::WalManager;

struct DummyDp;

impl TxnDataPlane for DummyDp {
    fn dispatch_no_wal<'a>(
        &'a self,
        _task: PhysicalTask,
    ) -> Pin<Box<dyn Future<Output = crate::Result<Response>> + Send + 'a>> {
        Box::pin(async {
            Err(crate::Error::Internal {
                detail: "dummy dp".into(),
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
        "_single_shard_test",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

#[tokio::test]
async fn single_shard_checks_database_match_and_derives_txn_id_from_session() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("single-shard.wal")).expect("wal"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let sessions = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5350".parse().expect("addr");
    sessions.ensure_session(addr);
    sessions.begin(addr).expect("begin");
    let id = SessionId::from(&addr);
    let ts_preview = RejectedByCollection::default();

    // Cross-database DP-staged markers refuse cleanly before resolve.
    let mixed = vec![
        DpStagedMarker {
            vshard_id: VShardId::new(2),
            database_id: DatabaseId::DEFAULT,
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
            incarnation_kind: IncarnationKind::Collection,
            sum_targets: Vec::new(),
            adds_storage: false,
            lease_scope: None,
        },
        DpStagedMarker {
            vshard_id: VShardId::new(2),
            database_id: DatabaseId::new(7),
            collection: QualifiedCollection::new(DatabaseId::new(7), "items"),
            incarnation_kind: IncarnationKind::Collection,
            sum_targets: Vec::new(),
            adds_storage: false,
            lease_scope: None,
        },
    ];
    let err = dispatch_single_shard(
        &state,
        &DummyDp,
        SingleShardCommit {
            sessions: &sessions,
            session_id: id,
            buffered: &[],
            dp_staged: &mixed,
            identity: &identity(),
            vshard_id: VShardId::new(2),
            publishes: Vec::new(),
            ts_preview: &ts_preview,
            reads: &[],
            snapshot_ordinal: None,
        },
    )
    .await;
    assert!(matches!(
        err,
        Some(AbortReason::Dispatch(crate::Error::BadRequest { .. }))
    ));

    // Same-database DP-staged marker passes txn_id lookup and enters `from_commit`
    // (surfacing CollectionNotFound on missing sum target instead of missing txn_id).
    let with_missing_target = vec![DpStagedMarker {
        vshard_id: VShardId::new(2),
        database_id: DatabaseId::DEFAULT,
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
        incarnation_kind: IncarnationKind::Collection,
        sum_targets: vec!["absent_sum".into()],
        adds_storage: false,
        lease_scope: None,
    }];
    let err = dispatch_single_shard(
        &state,
        &DummyDp,
        SingleShardCommit {
            sessions: &sessions,
            session_id: id,
            buffered: &[],
            dp_staged: &with_missing_target,
            identity: &identity(),
            vshard_id: VShardId::new(2),
            publishes: Vec::new(),
            ts_preview: &ts_preview,
            reads: &[],
            snapshot_ordinal: None,
        },
    )
    .await;
    assert!(matches!(
        err,
        Some(AbortReason::Dispatch(crate::Error::CollectionNotFound { collection, .. }))
            if collection == "absent_sum"
    ));
}
