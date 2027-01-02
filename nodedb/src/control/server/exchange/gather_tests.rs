// SPDX-License-Identifier: BUSL-1.1

use std::sync::Arc;

use nodedb_physical::physical_plan::{PhysicalPlan, VectorOp};
use nodedb_types::{DatabaseId, QualifiedCollection, SystemTimeScope, TenantId, TraceId};

use super::*;
use crate::bridge::dispatch::BridgeResponse;
use crate::bridge::envelope::{ErrorCode, Payload, Response, Status};
use crate::control::cluster::test_one_node::boot_with_core;
use crate::control::security::catalog::StoredCollection;
use crate::control::server::exchange::ReadScope;

#[tokio::test]
async fn gather_all_vshards_propagates_not_found_instead_of_empty() {
    let cluster = boot_with_core(
        |_| {},
        |state, mut side| {
            tokio::spawn(async move {
                loop {
                    while let Ok(req) = side.request_rx.try_pop() {
                        let is_vec_search = matches!(
                            &req.inner.plan,
                            PhysicalPlan::Vector(VectorOp::Search { .. })
                        );
                        let resp = if is_vec_search {
                            Response {
                                request_id: req.inner.request_id,
                                status: Status::Error,
                                attempt: 1,
                                partial: false,
                                payload: Payload::empty(),
                                watermark_lsn: Lsn::ZERO,
                                error_code: Some(Box::new(ErrorCode::NotFound)),
                                stage_vote: None,
                                read_vshards: crate::types::ReadShards::new(),
                                write_set: Vec::new(),
                                read_surrogates: None,
                            }
                        } else {
                            Response {
                                request_id: req.inner.request_id,
                                status: Status::Ok,
                                attempt: 1,
                                partial: false,
                                payload: Payload::empty(),
                                watermark_lsn: Lsn::ZERO,
                                error_code: None,
                                stage_vote: None,
                                read_vshards: crate::types::ReadShards::new(),
                                write_set: Vec::new(),
                                read_surrogates: None,
                            }
                        };
                        side.response_tx
                            .try_push(BridgeResponse { inner: resp })
                            .expect("response queue capacity");
                    }
                    state.poll_and_route_responses();
                    tokio::task::yield_now().await;
                }
            })
        },
    )
    .await;

    let coll = StoredCollection::stamped_for_test(1, "unindexed_vecs", "tester");
    cluster
        .state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &coll)
        .expect("seed collection");

    let plan = PhysicalPlan::Vector(VectorOp::Search {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "unindexed_vecs"),
        query_vector: vec![1.0, 0.0],
        top_k: Some(5),
        ef_search: 0,
        metric: None,
        filter_bitmap: None,
        field_name: "embedding".into(),
        rls_filters: Vec::new(),
        filters: Vec::new(),
        inline_prefilter_plan: None,
        ann_options: Default::default(),
        skip_payload_fetch: false,
        payload_filters: Vec::new(),
        system_time: SystemTimeScope::Current,
    });
    let scope = ReadScope {
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(1),
        trace_id: TraceId::ZERO,
        txn_id: None,
        linearizable: false,
        requester: None,
        allow_local_spill: false,
    };
    let Err(err) = gather_all_vshards(&cluster.state, plan, scope).await else {
        panic!("NotFound from single vShard must not flatten into empty GatherOutcome");
    };
    assert!(
        matches!(err, crate::Error::DataPlane(ErrorCode::NotFound)),
        "{err:?}"
    );

    let cluster = Arc::new(cluster);
    drop(cluster);
}
