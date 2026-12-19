// SPDX-License-Identifier: BUSL-1.1

//! Staging of one in-transaction write with its prediction and the edge
//! tasks it derives.
//!
//! A predicate write reads its rows first (`predict_txn_bulk_write`). A
//! delete on an edge-bearing collection derives its node-delete edge tasks
//! from that same read. An update on one derives its implicit-edge
//! reconciliation from it. The stage refuses with `OllpRetryRequired` when
//! its rows no longer match the read, staging nothing, and the read runs
//! again. Past the retry budget the statement fails with a serialization
//! conflict the client retries.

use std::future::Future;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::control::planner::calvin::node_delete_txn::txn_node_delete_tasks;
use crate::control::planner::calvin::retry_budget::OllpRetryBudget;
use crate::control::planner::calvin::txn_predict::predict_txn_bulk_write;
use crate::control::server::shared::sql::staging_predicates::{
    is_stageable_write, records_predicate_read_before_stage,
};
use crate::control::state::SharedState;
use crate::types::ReadShards;
use nodedb_physical::physical_task::PhysicalTask;

use super::connection::SessionId;
use super::node_delete_stage::stage_node_delete_tasks;
use super::read_set::{ReadCapture, record_read_set};
use super::staging_gate::{InTxnRoute, StagingGateError, stage_write};
use super::store::SessionStore;
use super::txn_expand::expand_for_buffering;

/// Stage or buffer `task` in the session's transaction, with its prediction
/// and the edge tasks it derives.
pub(super) async fn stage_predicted_write<F, Fut>(
    state: &SharedState,
    sessions: &SessionStore,
    session_id: SessionId,
    task: PhysicalTask,
    dispatch: &F,
) -> Result<InTxnRoute, StagingGateError>
where
    F: Fn(PhysicalTask) -> Fut,
    Fut: Future<Output = crate::Result<Response>>,
{
    let txn_id = sessions.tx_id(session_id);
    // The shared OLLP retry policy, opened on the first refusal: the
    // orchestrator's budget and backoff. A node with no orchestrator retries
    // nothing.
    let mut budget: Option<OllpRetryBudget<'_>> = None;
    loop {
        let mut task = task.clone();
        let read = predict_txn_bulk_write(state, &mut task, txn_id)
            .await
            .map_err(StagingGateError::Dispatch)?;
        // A delete on an edge-bearing collection carries the edge tasks of
        // each row it deletes, read before the delete stages.
        let mut derived = txn_node_delete_tasks(
            state,
            &task,
            txn_id,
            read.as_ref().map(|read| &read.scan),
            sessions.tx_edge_truncate(session_id),
        )
        .await
        .map_err(StagingGateError::Dispatch)?;
        let predicate_class = read.as_ref().map(|read| read.predicate_class);
        if let Some(read) = read {
            derived.extend(read.edge_tasks);
        }
        // A predicate write read its rows at the block's snapshot, and unkeyed
        // stageable writes lack per-key Data-Plane conflict tracking. Recording
        // `ReadKey::Predicate` into the transaction's read set ensures COMMIT
        // refuses the block when a row of the collection changed after the
        // snapshot. A block with no snapshot matched the current rows, and COMMIT
        // checks the prediction against them.
        let needs_predicate_read =
            predicate_class.is_some() || records_predicate_read_before_stage(&task.plan);
        let predicate_read = (needs_predicate_read && sessions.tx_snapshot(session_id).is_some())
            .then(|| (task.plan.clone(), task.tenant_id));
        let route = if is_stageable_write(&task.plan) {
            let staged = stage_write(state, sessions, session_id, task, dispatch).await;
            match (staged, predicate_class) {
                (Ok(outcome), _) => InTxnRoute::Staged(outcome),
                (
                    Err(StagingGateError::Rejected {
                        code: Some(ErrorCode::OllpRetryRequired),
                    }),
                    Some(predicate_class),
                ) => {
                    if budget.is_none() {
                        budget = state.ollp_orchestrator.get().map(|orchestrator| {
                            OllpRetryBudget::configured(orchestrator, predicate_class)
                        });
                    }
                    match budget.as_mut() {
                        Some(budget) if !budget.exhausted() => {
                            budget.spend().await;
                            continue;
                        }
                        // The statement's earlier reads stand, so the
                        // transaction fails with a conflict the client
                        // retries.
                        Some(_) | None => {
                            return Err(StagingGateError::Dispatch(
                                crate::Error::CalvinSerializationConflict,
                            ));
                        }
                    }
                }
                (Err(error), _) => return Err(error),
            }
        } else {
            for shard_task in expand_for_buffering(task).map_err(StagingGateError::Dispatch)? {
                sessions.buffer_write(session_id, shard_task);
            }
            InTxnRoute::Buffered
        };
        if let Some((plan, tenant_id)) = predicate_read {
            record_read_set(
                state,
                sessions,
                session_id,
                tenant_id,
                ReadCapture {
                    plan: &plan,
                    read_vshards: &ReadShards::new(),
                    found: false,
                },
            )
            .await;
        }
        stage_node_delete_tasks(state, sessions, session_id, derived, dispatch).await?;
        return Ok(route);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::bridge::envelope::{Payload, PhysicalPlan, Status};
    use crate::control::server::shared::session::read_set::ReadKey;
    use crate::control::server::shared::session::txn_snapshot::TxnSnapshotCut;
    use crate::types::{DatabaseId, Lsn, RequestId, TenantId};
    use crate::wal::WalManager;
    use nodedb_physical::physical_plan::{ColumnarOp, KvOp, SpatialOp, VectorOp};
    use nodedb_physical::physical_task::PostSetOp;
    use nodedb_types::geometry::{Geometry, Srid, SridGeometry};
    use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate, SystemTimeScope};
    use std::sync::Arc;

    fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("pred-stage.wal")).expect("wal"),
        );
        let (dispatcher, _rx) = Dispatcher::new(1, 16);
        let state = SharedState::new(dispatcher, wal).expect("state");
        (state, dir)
    }

    #[tokio::test]
    async fn unkeyed_dml_stages_and_records_predicate_read_under_snapshot() {
        let (state, _dir) = test_state();
        let sessions = SessionStore::new();
        let addr: std::net::SocketAddr = "127.0.0.1:5390".parse().expect("addr");
        sessions.ensure_session(addr);
        sessions.begin(addr).expect("begin");
        sessions.install_tx_snapshot(
            addr,
            TxnSnapshotCut {
                ordinal: 10,
                cut_marker: 0,
            },
            None,
        );
        let session_id = SessionId::from(&addr);
        let ok_payload =
            nodedb_types::json_to_msgpack(&serde_json::json!({ "affected": 1 })).expect("payload");
        let dispatch = |_task: PhysicalTask| {
            let payload = ok_payload.clone();
            async move {
                Ok(Response {
                    request_id: RequestId::new(1),
                    status: Status::Ok,
                    attempt: 1,
                    partial: false,
                    payload: Payload::from_vec(payload),
                    watermark_lsn: Lsn::ZERO,
                    error_code: None,
                    stage_vote: None,
                    read_vshards: ReadShards::new(),
                    write_set: Vec::new(),
                })
            }
        };

        let col_update = PhysicalTask {
            tenant_id: TenantId::new(1),
            vshard_id: crate::types::VShardId::new(0),
            database_id: DatabaseId::DEFAULT,
            plan: PhysicalPlan::Columnar(ColumnarOp::Update {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "col_tbl"),
                filters: Vec::new(),
                updates: Vec::new(),
                system_from: None,
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
                system_time: SystemTimeScope::Current,
                returning: None,
                rls_filters: Vec::new(),
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        };
        let kv_del = PhysicalTask {
            tenant_id: TenantId::new(1),
            vshard_id: crate::types::VShardId::new(0),
            database_id: DatabaseId::DEFAULT,
            plan: PhysicalPlan::Kv(KvOp::PredicateDelete {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "kv_tbl"),
                filters: Vec::new(),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: Vec::new(),
                system_time: SystemTimeScope::Current,
                limit: None,
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        };
        let sp_del = PhysicalTask {
            tenant_id: TenantId::new(1),
            vshard_id: crate::types::VShardId::new(0),
            database_id: DatabaseId::DEFAULT,
            plan: PhysicalPlan::Spatial(SpatialOp::Delete {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "sp_tbl"),
                field: "geom".into(),
                surrogate: None,
                provenance: None,
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        };
        for task in [col_update, kv_del, sp_del] {
            let route = stage_predicted_write(&state, &sessions, session_id, task, &dispatch)
                .await
                .expect("stage unkeyed DML");
            assert!(matches!(route, InTxnRoute::Staged(_)));
        }

        let entries = sessions.take_read_set(addr);
        let collections: Vec<(&str, &ReadKey)> = entries
            .iter()
            .map(|e| (e.collection.as_str(), &e.key))
            .collect();
        assert_eq!(
            collections,
            vec![
                ("col_tbl", &ReadKey::Predicate),
                ("kv_tbl", &ReadKey::Predicate),
                ("sp_tbl", &ReadKey::Predicate),
            ]
        );

        let keyed = PhysicalTask {
            tenant_id: TenantId::new(1),
            vshard_id: crate::types::VShardId::new(0),
            database_id: DatabaseId::DEFAULT,
            plan: PhysicalPlan::Vector(VectorOp::DirectInsert {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vec_tbl"),
                field: "emb".into(),
                surrogate: Surrogate::new(1),
                pk_bytes: b"k1".to_vec(),
                vector: vec![1.0, 0.0],
                payload: Vec::new(),
                quantization: nodedb_types::VectorQuantization::None,
                storage_dtype: nodedb_types::VectorStorageDtype::F32,
                payload_indexes: Vec::new(),
                returning: None,
                rls_filters: Vec::new(),
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        };
        let route = stage_predicted_write(&state, &sessions, session_id, keyed, &dispatch)
            .await
            .expect("stage keyed insert");
        assert!(matches!(route, InTxnRoute::Staged(_)));
        let sp_insert = PhysicalTask {
            tenant_id: TenantId::new(1),
            vshard_id: crate::types::VShardId::new(0),
            database_id: DatabaseId::DEFAULT,
            plan: PhysicalPlan::Spatial(SpatialOp::Insert {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "sp_ins_tbl"),
                field: "geom".into(),
                surrogate: Surrogate::new(2),
                geometry: SridGeometry::new(Srid::WGS84, Geometry::point(0.0, 0.0)),
                provenance: None,
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        };
        let route = stage_predicted_write(&state, &sessions, session_id, sp_insert, &dispatch)
            .await
            .expect("stage keyed spatial insert");
        assert!(matches!(route, InTxnRoute::Staged(_)));
        assert!(
            sessions.take_read_set(addr).is_empty(),
            "keyed insert must not add a predicate read"
        );
    }
}
