use std::sync::Arc;

use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_types::{DatabaseId, QualifiedCollection, SystemTimeScope, TenantId};

use super::*;
use crate::bridge::dispatch::BridgeResponse;
use crate::bridge::envelope::{ErrorCode, Payload, Response, Status};
use crate::control::cluster::test_one_node::boot_with_core;
use crate::control::security::catalog::StoredCollection;

#[tokio::test]
async fn dispatch_to_owner_propagates_not_found_instead_of_empty_payload() {
    let cluster = boot_with_core(
        |_| {},
        |state, mut side| {
            tokio::spawn(async move {
                loop {
                    while let Ok(req) = side.request_rx.try_pop() {
                        let is_materialize_scan = matches!(
                            &req.inner.plan,
                            PhysicalPlan::Document(DocumentOp::MaterializeScan { .. })
                        );
                        let resp = if is_materialize_scan {
                            Response {
                                request_id: req.inner.request_id,
                                status: Status::Error,
                                attempt: 1,
                                partial: false,
                                payload: Payload::empty(),
                                watermark_lsn: crate::types::Lsn::ZERO,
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
                                watermark_lsn: crate::types::Lsn::ZERO,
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

    let coll = StoredCollection::stamped_for_test(1, "orders", "tester");
    cluster
        .state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &coll)
        .expect("seed collection");

    let plan = PhysicalPlan::Document(DocumentOp::MaterializeScan {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
        cursor: Vec::new(),
        count: 100,
        system_time: SystemTimeScope::Current,
        raw_bodies: true,
        only_row: None,
    });
    let err = dispatch_to_owner(
        &cluster.state,
        TenantId::new(1),
        DatabaseId::DEFAULT,
        "orders",
        plan,
        "clone_materializer",
    )
    .await
    .expect_err("NotFound must not flatten to empty Vec");
    assert!(
        matches!(err, crate::Error::DataPlane(ErrorCode::NotFound)),
        "{err:?}"
    );

    let cluster = Arc::new(cluster);
    drop(cluster);
}
