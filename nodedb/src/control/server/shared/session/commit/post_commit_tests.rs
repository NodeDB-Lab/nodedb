use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use nodedb_cluster::calvin::types::IncarnationKind;
use nodedb_cluster::{DescriptorId, DescriptorKind};
use nodedb_physical::physical_plan::{MetaOp, PhysicalPlan, ResolvedTxnOpen, ResolvedTxnPart};
use nodedb_types::id::{RequestId, VShardId};
use nodedb_types::{DatabaseId, Lsn, QualifiedCollection, TenantId};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::bridge::envelope::{Payload, Response, Status};
use crate::control::lease::QueryLeaseScope;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::{DatabaseSet, Role};
use crate::control::server::shared::session::commit::run::run_commit;
use crate::control::server::shared::session::state::TransactionState;
use crate::wal::WalManager;

#[derive(Default)]
struct RecordingDp {
    seen: Mutex<Vec<PhysicalTask>>,
}

impl TxnDataPlane for RecordingDp {
    fn dispatch_no_wal<'a>(
        &'a self,
        task: PhysicalTask,
    ) -> Pin<Box<dyn Future<Output = crate::Result<Response>> + Send + 'a>> {
        let payload = match &task.plan {
            PhysicalPlan::Meta(MetaOp::ResolveTxnPart { part, .. }) => {
                let reply = ResolvedTxnPart {
                    index: *part,
                    bytes: Vec::new(),
                    done: true,
                    opened: (*part == 0).then_some(ResolvedTxnOpen {
                        len: 0,
                        op_count: 0,
                        ts_rejected: Vec::new(),
                    }),
                };
                Payload::from_vec(zerompk::to_msgpack_vec(&reply).expect("encode reply"))
            }
            _ => Payload::empty(),
        };
        self.seen.lock().expect("lock").push(task);
        Box::pin(async move {
            Ok(Response {
                request_id: RequestId::new(1),
                status: Status::Ok,
                attempt: 1,
                partial: false,
                payload,
                watermark_lsn: Lsn::ZERO,
                error_code: None,
                stage_vote: None,
                read_vshards: crate::types::ReadShards::new(),
                write_set: Vec::new(),
                read_surrogates: None,
            })
        })
    }

    fn event_source(&self) -> crate::event::EventSource {
        crate::event::EventSource::User
    }
}

#[tokio::test]
async fn dp_staged_commit_resolves_with_session_txn_id_and_drops_overlay() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("dp-post.wal")).expect("wal"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let mut stored = StoredCollection::stamped_for_test(1, "orders", "owner");
    stored.descriptor_version = 3;
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &stored)
        .expect("put collection");
    let desc = DescriptorId::new(
        DatabaseId::DEFAULT.as_u64(),
        1,
        DescriptorKind::Collection,
        "orders",
    );
    state.lease_refcount.increment(&desc, 3);
    let stamp =
        crate::control::planner::descriptor_set::DescriptorStamp::new(3, stored.incarnation);
    let scope = Arc::new(
        QueryLeaseScope::new(vec![(desc.clone(), 3)], &state)
            .expect("scope")
            .with_stamps(vec![(desc, stamp)]),
    );

    let sessions = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5323".parse().expect("addr");
    sessions.ensure_session(addr);
    sessions.begin(addr).expect("begin");
    let expected_txn_id = sessions.tx_id(addr).expect("tx_id");
    assert!(sessions.record_dp_staged(
        addr,
        DpStagedMarker {
            vshard_id: VShardId::new(3),
            database_id: DatabaseId::DEFAULT,
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
            incarnation_kind: IncarnationKind::Collection,
            sum_targets: Vec::new(),
            adds_storage: true,
            lease_scope: Some(Arc::clone(&scope)),
        },
    ));
    drop(scope);

    let identity = AuthenticatedIdentity::new_internal_service(
        0,
        "_post_commit_test",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    );
    let dp = RecordingDp::default();
    let outcome = run_commit(&sessions, SessionId::from(&addr), &identity, &state, &dp).await;
    assert!(matches!(outcome, CommitOutcome::Committed));
    assert_eq!(sessions.transaction_state(addr), TransactionState::Idle);
    assert!(sessions.dp_staged_markers(addr).is_empty());

    let seen = dp.seen.lock().expect("seen");
    assert_eq!(seen.len(), 2);
    assert!(matches!(
        &seen[0].plan,
        PhysicalPlan::Meta(MetaOp::ResolveTxnPart { txn_id, plans, part: 0, .. })
            if *txn_id == expected_txn_id && plans.is_empty()
    ));
    assert!(matches!(
        &seen[1].plan,
        PhysicalPlan::Meta(MetaOp::DropTxnOverlay { txn_id }) if *txn_id == expected_txn_id
    ));
    assert_eq!(seen[1].vshard_id, VShardId::new(3));
}
