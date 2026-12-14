// SPDX-License-Identifier: BUSL-1.1

//! The dispatches a cluster RAG fusion makes: the owner's leg export and the
//! graph owners' bindings.

use std::collections::{HashMap, HashSet};

use nodedb_physical::physical_plan::{GraphOp, RagBindingRow, RagLegs, RagStage};

use crate::bridge::envelope::PhysicalPlan;
use crate::control::gateway::TaskRoute;
use crate::control::gateway::dispatcher::{DispatchRouteParams, dispatch_route};
use crate::control::gateway::version_set::GatewayVersionSet;
use crate::control::server::exchange::gather::{CoreFan, gather_cores};
use crate::control::server::response_translate::pk_resolve::resolve_surrogate_pks;
use crate::control::server::shared::session::StatementDeadline;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, Lsn, TenantId, TraceId, TxnId};
use nodedb_types::Surrogate;

use super::super::cluster_resolve::gateway_shared;
use super::super::hop::local_owner_cores;
use super::super::shard_reads::{ShardReadLog, key_vshards};
use super::super::whole_graph::scatter_to_graph_owners_in_txn;
use crate::control::gateway::live_leaders::resolve_live_decision;

/// `plan`, a RAG fusion, set to run `stage`.
pub(super) fn with_stage(plan: &PhysicalPlan, stage: RagStage) -> PhysicalPlan {
    let mut plan = plan.clone();
    if let PhysicalPlan::Graph(GraphOp::RagFusion { stage: slot, .. }) = &mut plan {
        *slot = stage;
    }
    plan
}

/// The owner's raw legs and the watermark it served them at.
pub(super) struct ExportedLegs {
    pub legs: RagLegs,
    pub watermark_lsn: Lsn,
}

/// Where and how the export runs.
pub(super) struct ExportScope {
    pub tenant_id: TenantId,
    pub database_id: DatabaseId,
    /// The collection's own vShard, which holds its vector and text indexes.
    pub vshard: u32,
    pub txn_id: Option<TxnId>,
    pub linearizable: bool,
}

/// Run the `ExportLegs` stage of `plan` on the leader of the collection's
/// vShard. `Ok(None)` when no vector index of the collection exists there,
/// the case a single core answers with `NotFound`. The vShard joins `reads`.
pub(super) async fn export_legs(
    state: &SharedState,
    scope: ExportScope,
    plan: &PhysicalPlan,
    reads: &mut ShardReadLog,
) -> crate::Result<Option<ExportedLegs>> {
    let ExportScope {
        tenant_id,
        database_id,
        vshard,
        txn_id,
        linearizable,
    } = scope;
    let shared = gateway_shared(state)?;
    let decision = resolve_live_decision(state, vshard);
    let route = TaskRoute {
        plan: with_stage(plan, RagStage::ExportLegs),
        decision,
        vshard_id: vshard,
    };
    let outcome = dispatch_route(DispatchRouteParams {
        route,
        shared: &shared,
        tenant_id,
        database_id,
        trace_id: TraceId::ZERO,
        deadline_ms: StatementDeadline::of_statement(state).hop_budget_ms(),
        version_set: &GatewayVersionSet::from_pairs(Vec::new()),
        txn_id,
        linearizable,
        user_roles: &[],
    })
    .await?;
    reads.note([vshard]);
    let watermark_lsn = outcome
        .shard_watermarks
        .iter()
        .map(|(_, lsn)| *lsn)
        .max()
        .unwrap_or(Lsn::ZERO);
    if outcome.not_found {
        return Ok(None);
    }
    // One core holds the index and answers a one-element array. A node that
    // fans the plan over its cores drops the other cores' `NotFound`.
    let mut answers: Vec<RagLegs> = Vec::new();
    for payload in &outcome.payloads {
        if payload.is_empty() {
            continue;
        }
        let mut legs: Vec<RagLegs> =
            zerompk::from_msgpack(payload).map_err(|e| crate::Error::Codec {
                detail: format!("rag fusion legs decode: {e}"),
            })?;
        answers.append(&mut legs);
    }
    let mut answers = answers.into_iter();
    match (answers.next(), answers.next()) {
        (None, _) => Ok(None),
        (Some(legs), None) => Ok(Some(ExportedLegs {
            legs,
            watermark_lsn,
        })),
        (Some(_), Some(_)) => Err(crate::Error::Internal {
            detail: format!(
                "rag fusion: more than one core of vShard {vshard} answered the vector leg"
            ),
        }),
    }
}

/// What the graph owners answered for a `Bindings` stage.
#[derive(Debug, Default)]
pub(super) struct Bindings {
    /// The graph node each requested surrogate names.
    pub by_surrogate: HashMap<u32, String>,
    /// The requested names that carry a surrogate.
    pub bound_names: HashSet<String>,
    /// Some partition holds edges of the collection.
    pub knows_collection: bool,
}

impl Bindings {
    fn absorb(&mut self, rows: Vec<RagBindingRow>) {
        for row in rows {
            match row {
                RagBindingRow::Bound { name, surrogate } => {
                    self.by_surrogate.insert(surrogate, name.clone());
                    self.bound_names.insert(name);
                }
                RagBindingRow::KnowsCollection => self.knows_collection = true,
            }
        }
    }
}

/// The requests of one `Bindings` stage.
pub(super) struct BindingsRequest {
    pub tenant_id: TenantId,
    pub database_id: DatabaseId,
    /// The database-qualified collection, for the transaction read-set.
    pub collection: String,
    pub surrogates: Vec<u32>,
    pub names: Vec<String>,
    pub txn_id: Option<TxnId>,
    pub linearizable: bool,
    /// The caller reads `Bindings::knows_collection`.
    pub learn_collection: bool,
}

/// Run the `Bindings` stage of `plan` and merge the owners' answers.
///
/// A graph node lives on the core that owns its key vShard, and its name is
/// its row's key. The stage therefore names each requested surrogate from the
/// catalog and asks the owner core of each name. It asks every graph owner
/// only when a surrogate has no key here, another node owns a name, or the
/// caller needs `knows_collection` and the owners asked do not hold the
/// collection.
pub(super) async fn bindings(
    state: &SharedState,
    plan: &PhysicalPlan,
    request: BindingsRequest,
) -> crate::Result<Bindings> {
    let Some(mut found) = owner_bindings(state, plan, &request).await? else {
        return scattered_bindings(state, plan, request).await;
    };
    if request.learn_collection && !found.knows_collection {
        let everywhere = BindingsRequest {
            surrogates: Vec::new(),
            names: Vec::new(),
            ..request
        };
        found.knows_collection = scattered_bindings(state, plan, everywhere)
            .await?
            .knows_collection;
    }
    Ok(found)
}

/// The `Bindings` stage on the cores that own the requested nodes. `None`
/// when the owners cannot be named from this node.
async fn owner_bindings(
    state: &SharedState,
    plan: &PhysicalPlan,
    request: &BindingsRequest,
) -> crate::Result<Option<Bindings>> {
    let mut names = request.names.clone();
    if !request.surrogates.is_empty() {
        let keys = resolve_surrogate_pks(
            state,
            request.database_id,
            request.tenant_id,
            &request.collection,
            request.surrogates.iter().map(|&raw| Surrogate::new(raw)),
        )
        .await?;
        for &raw in &request.surrogates {
            match keys.get(Surrogate::new(raw)) {
                Some(name) => names.push(name.to_owned()),
                None => return Ok(None),
            }
        }
    }
    names.sort();
    names.dedup();
    if names.is_empty() {
        return Ok(None);
    }
    let Some(by_core) = local_owner_cores(state, &names)? else {
        return Ok(None);
    };
    let confirm_plan = with_stage(
        plan,
        RagStage::Bindings {
            surrogates: Vec::new(),
            names: names.clone(),
        },
    );
    if request.linearizable {
        super::super::read_groups::confirm_graph_read(state, request.database_id, &confirm_plan)
            .await?;
    }
    crate::control::read_cut::await_read_cut(
        state,
        &confirm_plan,
        &crate::control::read_cut::cut_read_groups(
            state,
            request.database_id,
            &confirm_plan,
            None,
        )?,
        StatementDeadline::of_statement(state),
    )
    .await?;
    let cores: Vec<usize> = by_core.keys().copied().collect();
    let outcome = gather_cores(
        state,
        &CoreFan {
            tenant_id: request.tenant_id,
            database_id: request.database_id,
            trace_id: TraceId::ZERO,
            txn_id: request.txn_id,
            cores: &cores,
        },
        |core| {
            let names = by_core.get(&core).cloned().unwrap_or_default();
            with_stage(
                plan,
                RagStage::Bindings {
                    surrogates: Vec::new(),
                    names,
                },
            )
        },
    )
    .await?;
    let mut reads = ShardReadLog::new();
    reads.note(key_vshards(&names));
    reads.publish(
        request.tenant_id,
        request.database_id,
        Some(request.collection.clone()),
    );
    let payload = outcome.merged_array()?;
    let rows: Vec<RagBindingRow> =
        zerompk::from_msgpack(&payload).map_err(|e| crate::Error::Codec {
            detail: format!("rag fusion bindings decode: {e}"),
        })?;
    let mut bindings = Bindings::default();
    bindings.absorb(rows);
    Ok(Some(bindings))
}

/// The `Bindings` stage on every graph owner.
async fn scattered_bindings(
    state: &SharedState,
    plan: &PhysicalPlan,
    request: BindingsRequest,
) -> crate::Result<Bindings> {
    let BindingsRequest {
        tenant_id,
        database_id,
        collection,
        surrogates,
        names,
        txn_id,
        linearizable,
        learn_collection: _,
    } = request;
    let plan = with_stage(plan, RagStage::Bindings { surrogates, names });
    let payloads = scatter_to_graph_owners_in_txn(
        state,
        tenant_id,
        database_id,
        plan,
        linearizable,
        Some(collection),
        txn_id,
    )
    .await?;
    let mut bindings = Bindings::default();
    for payload in payloads {
        if payload.is_empty() {
            continue;
        }
        let rows: Vec<RagBindingRow> =
            zerompk::from_msgpack(payload.as_ref()).map_err(|e| crate::Error::Codec {
                detail: format!("rag fusion bindings decode: {e}"),
            })?;
        bindings.absorb(rows);
    }
    Ok(bindings)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex, RwLock, Weak};
    use std::time::Duration;

    use async_trait::async_trait;
    use nodedb_cluster::RoutingTable;
    use nodedb_cluster::calvin::SequencerEntry;
    use nodedb_physical::physical_plan::{GraphReadScope, GraphSystemCut};
    use nodedb_types::QualifiedCollection;

    use super::*;
    use crate::bridge::dispatch::{BridgeResponse, CoreChannelDataSide, Dispatcher};
    use crate::bridge::envelope::{Payload, Response, Status};
    use crate::control::cluster::calvin::scheduler::SequencerProposer;
    use crate::control::cluster::calvin::scheduler::driver::core::sequencer_proposer::{
        ProposeDispatch, SequencerProposeError,
    };
    use crate::control::cluster::read_index::{RaftReadGate, ReadIndexRefusal};
    use crate::control::server::shared::session::{conn_scope, deadline};
    use crate::engine::graph::edge_store::Direction;
    use crate::engine::graph::traversal_options::GraphTraversalOptions;
    use crate::wal::WalManager;

    const THIS_NODE: u64 = 1;

    #[derive(Clone, Copy)]
    enum GateMode {
        Ok(u64),
        NotLeader,
    }

    struct RecordingReadGate {
        mode: GateMode,
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    #[async_trait]
    impl RaftReadGate for RecordingReadGate {
        async fn confirm_leader(
            &self,
            _group_id: u64,
            _timeout: Duration,
        ) -> Result<u64, ReadIndexRefusal> {
            match self.mode {
                GateMode::Ok(idx) => Ok(idx),
                GateMode::NotLeader => Err(ReadIndexRefusal::NotLeader),
            }
        }

        async fn read_index(
            &self,
            group_id: u64,
            timeout: Duration,
        ) -> Result<u64, ReadIndexRefusal> {
            self.events
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push("read_index");
            self.confirm_leader(group_id, timeout).await
        }

        async fn cut_read_index(
            &self,
            group_id: u64,
            timeout: Duration,
            _cut: i64,
        ) -> Result<u64, ReadIndexRefusal> {
            self.events
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push("cut_read_index");
            self.confirm_leader(group_id, timeout).await
        }

        fn within_staleness_bound(&self, _: u64, _: Duration, _: u64) -> bool {
            false
        }

        fn holds_leader_lease(&self, _group_id: u64) -> bool {
            false
        }

        fn leader_lease_term(&self, _group_id: u64) -> Option<u64> {
            None
        }
    }

    struct RecordingCutProposer {
        state: Weak<SharedState>,
        note_marker: bool,
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl SequencerProposer for RecordingCutProposer {
        fn propose(&self, _bytes: Vec<u8>) -> Result<ProposeDispatch, SequencerProposeError> {
            Ok(ProposeDispatch::Local)
        }

        fn propose_cut_marker(
            &self,
            bytes: Vec<u8>,
            _cut_floor: i64,
        ) -> Result<ProposeDispatch, SequencerProposeError> {
            self.events
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push("propose_cut_marker");
            if self.note_marker
                && let Some(state) = self.state.upgrade()
                && let Ok(SequencerEntry::CutMarker { hlc, .. }) =
                    zerompk::from_msgpack::<SequencerEntry>(&bytes)
            {
                state.calvin.cuts.note_instant(hlc, 1, Some(100));
            }
            Ok(ProposeDispatch::Local)
        }
    }

    fn cluster_state() -> (Arc<SharedState>, CoreChannelDataSide, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("rag_fusion_stages.wal")).expect("wal"),
        );
        let (dispatcher, mut data_sides) = Dispatcher::new(1, 8);
        let mut state = SharedState::new(dispatcher, wal).expect("shared state");
        let routing = RoutingTable::uniform(4, &[THIS_NODE], 1);
        let shared = Arc::get_mut(&mut state).expect("sole owner of fresh state");
        shared.node_id = THIS_NODE;
        shared.cluster_routing = Some(Arc::new(RwLock::new(routing)));
        let side = data_sides.pop().expect("one core side");
        (state, side, dir)
    }

    fn rag_plan(scope: GraphReadScope) -> PhysicalPlan {
        PhysicalPlan::Graph(GraphOp::RagFusion {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            query_vector: vec![1.0],
            vector_top_k: 5,
            edge_label: None,
            direction: Direction::Out,
            expansion_depth: 1,
            final_top_k: 5,
            rrf_k: (60.0, 60.0),
            rrf_k_triple: None,
            vector_field: String::new(),
            options: GraphTraversalOptions::default(),
            bm25_query: None,
            bm25_field: None,
            stage: RagStage::Local,
            scope,
        })
    }

    fn bindings_request(linearizable: bool) -> BindingsRequest {
        BindingsRequest {
            tenant_id: TenantId::new(1),
            database_id: DatabaseId::DEFAULT,
            collection: "default.docs".into(),
            surrogates: Vec::new(),
            names: vec!["alice".into()],
            txn_id: None,
            linearizable,
            learn_collection: false,
        }
    }

    fn spawn_bindings_core(
        state: Arc<SharedState>,
        mut side: CoreChannelDataSide,
        events: Arc<Mutex<Vec<&'static str>>>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            loop {
                while let Ok(req) = side.request_rx.try_pop() {
                    events
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .push("core_gather");
                    let payload = zerompk::to_msgpack_vec(&vec![RagBindingRow::Bound {
                        name: "alice".into(),
                        surrogate: 7,
                    }])
                    .expect("encode binding rows");
                    side.response_tx
                        .try_push(BridgeResponse {
                            inner: Response {
                                request_id: req.inner.request_id,
                                status: Status::Ok,
                                attempt: 1,
                                partial: false,
                                payload: Payload::from_vec(payload),
                                watermark_lsn: Lsn::ZERO,
                                error_code: None,
                                stage_vote: None,
                                read_vshards: crate::types::ReadShards::new(),
                                write_set: Vec::new(),
                            },
                        })
                        .expect("response queue capacity");
                }
                state.poll_and_route_responses();
                tokio::task::yield_now().await;
            }
        })
    }

    #[test]
    fn bindings_merge_every_owner_answer() {
        let mut bindings = Bindings::default();
        bindings.absorb(vec![RagBindingRow::Bound {
            name: "alice".into(),
            surrogate: 7,
        }]);
        bindings.absorb(vec![
            RagBindingRow::KnowsCollection,
            RagBindingRow::Bound {
                name: "bob".into(),
                surrogate: 9,
            },
        ]);
        assert_eq!(
            bindings.by_surrogate.get(&7).map(String::as_str),
            Some("alice")
        );
        assert_eq!(
            bindings.by_surrogate.get(&9).map(String::as_str),
            Some("bob")
        );
        assert!(bindings.bound_names.contains("alice"));
        assert!(bindings.knows_collection);
    }

    #[tokio::test]
    async fn owner_bindings_confirms_linearizable_read_before_local_gather() {
        let (state, side, _dir) = cluster_state();
        let events = Arc::new(Mutex::new(Vec::new()));
        assert!(
            state
                .raft_read_gate
                .set(Arc::new(RecordingReadGate {
                    mode: GateMode::Ok(5),
                    events: Arc::clone(&events),
                }) as Arc<dyn RaftReadGate>)
                .is_ok()
        );
        for group_id in 1..=4 {
            state.applied_index_watcher(group_id).bump(5);
        }

        let core = spawn_bindings_core(Arc::clone(&state), side, Arc::clone(&events));
        let plan = rag_plan(GraphReadScope::default());
        let found = owner_bindings(&state, &plan, &bindings_request(true))
            .await
            .expect("linearizable owner bindings")
            .expect("local owners served");
        core.abort();

        assert_eq!(
            found.by_surrogate.get(&7).map(String::as_str),
            Some("alice")
        );
        let log = events.lock().unwrap_or_else(|p| p.into_inner());
        let gather_pos = log
            .iter()
            .position(|e| *e == "core_gather")
            .expect("core gather ran");
        let first_read_pos = log
            .iter()
            .position(|e| *e == "read_index")
            .expect("read_index confirmed");
        assert!(
            first_read_pos < gather_pos && log[..gather_pos].iter().all(|e| *e == "read_index"),
            "linearizable confirmation must precede local core gather: {log:?}"
        );
    }

    #[tokio::test]
    async fn owner_bindings_refuses_deposed_leader_before_local_gather() {
        let (state, _side, _dir) = cluster_state();
        let events = Arc::new(Mutex::new(Vec::new()));
        assert!(
            state
                .raft_read_gate
                .set(Arc::new(RecordingReadGate {
                    mode: GateMode::NotLeader,
                    events: Arc::clone(&events),
                }) as Arc<dyn RaftReadGate>)
                .is_ok()
        );

        let plan = rag_plan(GraphReadScope::default());
        let err = owner_bindings(&state, &plan, &bindings_request(true))
            .await
            .expect_err("deposed leader must refuse linearizable owner bindings");

        assert!(
            matches!(err, crate::Error::LinearizableReadRefused { .. }),
            "expected LinearizableReadRefused, got {err:?}"
        );
        let log = events.lock().unwrap_or_else(|p| p.into_inner());
        assert!(
            log.contains(&"read_index"),
            "expected read_index probe: {log:?}"
        );
        assert!(
            !log.contains(&"core_gather"),
            "deposed leader must fail before local core gather: {log:?}"
        );
    }

    #[tokio::test]
    async fn owner_bindings_awaits_marked_read_cut_before_local_gather() {
        let (state, side, _dir) = cluster_state();
        let events = Arc::new(Mutex::new(Vec::new()));
        assert!(
            state
                .raft_read_gate
                .set(Arc::new(RecordingReadGate {
                    mode: GateMode::Ok(7),
                    events: Arc::clone(&events),
                }) as Arc<dyn RaftReadGate>)
                .is_ok()
        );
        for group_id in 1..=4 {
            state.applied_index_watcher(group_id).bump(7);
        }
        assert!(
            state
                .calvin
                .sequencer_proposer
                .set(Arc::new(RecordingCutProposer {
                    state: Arc::downgrade(&state),
                    note_marker: true,
                    events: Arc::clone(&events),
                }) as Arc<dyn SequencerProposer>)
                .is_ok()
        );

        let core = spawn_bindings_core(Arc::clone(&state), side, Arc::clone(&events));
        let plan = rag_plan(GraphReadScope {
            system: GraphSystemCut::AtOrdinal(100),
            valid_at_ms: None,
            cut_marker: 42,
        });
        let found = owner_bindings(&state, &plan, &bindings_request(false))
            .await
            .expect("historical owner bindings")
            .expect("local owners served");
        core.abort();

        assert_eq!(
            found.by_surrogate.get(&7).map(String::as_str),
            Some("alice")
        );
        let log = events.lock().unwrap_or_else(|p| p.into_inner());
        let propose_pos = log
            .iter()
            .position(|e| *e == "propose_cut_marker")
            .expect("cut marker proposed");
        let close_pos = log
            .iter()
            .position(|e| *e == "cut_read_index")
            .expect("group cuts closed");
        let gather_pos = log
            .iter()
            .position(|e| *e == "core_gather")
            .expect("core gather ran");
        assert!(
            propose_pos < close_pos && close_pos < gather_pos,
            "await_read_cut must resolve marker and close group cuts before local core gather: {log:?}"
        );
    }

    #[tokio::test]
    async fn owner_bindings_refuses_uninstalled_read_cut_before_local_gather() {
        let (state, _side, _dir) = cluster_state();
        let events = Arc::new(Mutex::new(Vec::new()));
        assert!(
            state
                .calvin
                .sequencer_proposer
                .set(Arc::new(RecordingCutProposer {
                    state: Arc::downgrade(&state),
                    note_marker: false,
                    events: Arc::clone(&events),
                }) as Arc<dyn SequencerProposer>)
                .is_ok()
        );

        let plan = rag_plan(GraphReadScope {
            system: GraphSystemCut::AtOrdinal(100),
            valid_at_ms: None,
            cut_marker: 77,
        });
        let err = conn_scope::scoped(async {
            let _guard = deadline::enter(Some(Duration::from_millis(80)), 1);
            owner_bindings(&state, &plan, &bindings_request(false)).await
        })
        .await
        .expect_err("uninstalled cut must time out before local gather");

        assert!(
            matches!(err, crate::Error::DeadlineExceeded { .. }),
            "expected DeadlineExceeded, got {err:?}"
        );
        let log = events.lock().unwrap_or_else(|p| p.into_inner());
        assert!(
            log.contains(&"propose_cut_marker"),
            "expected cut marker proposal: {log:?}"
        );
        assert!(
            !log.contains(&"core_gather"),
            "uninstalled cut must fail before local core gather: {log:?}"
        );
    }
}
