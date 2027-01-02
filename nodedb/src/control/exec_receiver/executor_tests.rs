use super::*;
use nodedb_physical::physical_plan::CrdtOp;

#[test]
fn every_remote_execution_mode_rejects_unadmitted_crdt_apply() {
    let plan = PhysicalPlan::Crdt(CrdtOp::Apply {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "doc-1".into(),
        delta: Vec::new(),
        peer_id: 1,
        mutation_id: 1,
        surrogate: nodedb_types::Surrogate::new(1),
        provenance: None,
        constraint_version_required: 0,
        expected_frontier_digest: None,
        valid_time: Default::default(),
    });

    assert!(matches!(
        reject_unadmitted_crdt_apply(&plan),
        Err(TypedClusterError::Internal { .. })
    ));
}

struct NoopSink;

impl ChunkSink for NoopSink {
    async fn send_chunk(
        &mut self,
        _payload: Vec<u8>,
        _watermark_lsn: u64,
        _read_vshards: Vec<u32>,
    ) -> nodedb_cluster::error::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn streaming_execution_awaits_read_cut_before_scanning() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("exec_stream.wal"))
            .expect("open wal"),
    );
    let (dispatcher, mut data_sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let mut side = data_sides.pop().expect("one data side");
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let core_state = Arc::clone(&state);
    let core_handle = tokio::spawn(async move {
        loop {
            while let Ok(request) = side.request_rx.try_pop() {
                let _ = side
                    .response_tx
                    .try_push(crate::bridge::dispatch::BridgeResponse {
                        inner: crate::bridge::envelope::Response {
                            request_id: request.inner.request_id,
                            status: crate::bridge::Status::Ok,
                            attempt: 1,
                            partial: false,
                            payload: vec![0x90].into(),
                            watermark_lsn: nodedb_types::Lsn::ZERO,
                            error_code: None,
                            stage_vote: None,
                            read_vshards: crate::types::ReadShards::new(),
                            write_set: Vec::new(),
                            read_surrogates: None,
                        },
                    });
            }
            core_state.poll_and_route_responses();
            tokio::task::yield_now().await;
        }
    });

    let plan = PhysicalPlan::Query(nodedb_physical::physical_plan::QueryOp::ProviderScan {
        provider: None,
        rows: vec![0x90],
        sources: Vec::new(),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        system_time: nodedb_types::SystemTimeScope::Pinned {
            ordinal: 5,
            cut_marker: 999,
        },
        spill_path: None,
    });
    let req = ExecuteRequest {
        plan_bytes: zerompk::to_msgpack_vec(&plan).expect("encode plan"),
        tenant_id: 1,
        database_id: 0,
        deadline_remaining_ms: 50,
        trace_id: [0u8; 16],
        descriptor_versions: Vec::new(),
        txn_id: None,
        vshard_id: None,
        read_groups: Vec::new(),
        user_roles: Vec::new(),
        stream: None,
    };
    let executor = LocalPlanExecutor::new(state);
    let err = executor.execute_plan_streaming_inner(req, NoopSink).await;
    core_handle.abort();
    assert!(
        err.is_some(),
        "streaming execution must await uninstalled read cut before scanning"
    );
}
