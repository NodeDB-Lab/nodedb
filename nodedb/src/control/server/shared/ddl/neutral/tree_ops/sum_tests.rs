use nodedb_physical::physical_plan::DocumentOp;
use nodedb_types::{CollectionKey, Surrogate, TenantId};

use super::*;
use crate::bridge::dispatch::BridgeResponse;
use crate::bridge::envelope::{ErrorCode, Payload, Response, Status};
use crate::control::cluster::test_one_node::boot_with_core;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::{DatabaseSet, Role};

fn admin() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        0,
        "tree_sum_test",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

#[tokio::test]
async fn tree_sum_propagates_data_plane_point_get_errors() {
    let cluster = boot_with_core(
        |_| {},
        |state, mut side| {
            tokio::spawn(async move {
                loop {
                    while let Ok(req) = side.request_rx.try_pop() {
                        let resp = match &req.inner.plan {
                            PhysicalPlan::Document(DocumentOp::PointGet { .. }) => Response {
                                request_id: req.inner.request_id,
                                status: Status::Error,
                                attempt: 1,
                                partial: false,
                                payload: Payload::empty(),
                                watermark_lsn: crate::types::Lsn::ZERO,
                                error_code: Some(Box::new(ErrorCode::Internal {
                                    detail: "disk read fault".into(),
                                })),
                                stage_vote: None,
                                read_vshards: crate::types::ReadShards::new(),
                                write_set: Vec::new(),
                                read_surrogates: None,
                            },
                            _ => Response {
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
                            },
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

    let tenant_id = TenantId::new(1);
    let db_id = DatabaseId::DEFAULT;
    let catalog = cluster.state.credentials.catalog();
    catalog
        .put_collection(
            db_id,
            &StoredCollection::stamped_for_test(1, "emps", "admin"),
        )
        .expect("seed collection");
    catalog
        .put_surrogate(
            CollectionKey::from_bare(db_id, "emps"),
            tenant_id,
            b"root1",
            Surrogate::new(10),
        )
        .expect("seed root surrogate");

    let err = tree_sum(
        &cluster.state,
        &admin(),
        db_id,
        "SELECT TREE_SUM(salary, mgr_idx, 'root1', 'emps')",
        false,
    )
    .await
    .expect_err("PointGet Data Plane failure must abort TREE_SUM instead of summing 0");
    assert!(
        err.message.contains("disk read fault") || err.message.contains("point get"),
        "{err:?}"
    );
}
