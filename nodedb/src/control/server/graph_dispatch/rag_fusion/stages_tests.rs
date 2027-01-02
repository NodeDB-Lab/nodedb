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

    async fn read_index(&self, group_id: u64, timeout: Duration) -> Result<u64, ReadIndexRefusal> {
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
                            read_surrogates: None,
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
