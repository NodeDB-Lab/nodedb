use super::*;
use crate::control::wal_replication::{ReplicableWrite, to_replicated_entry};
use crate::types::{DatabaseId, TenantId};
use nodedb_physical::physical_plan::{ArrayOp, PhysicalPlan};

#[test]
fn non_default_same_name_array_keeps_scope_in_replication_and_local_request() {
    let tenant_id = TenantId::new(41);
    let database_id = DatabaseId::new(73);
    let array_id = ArrayId::in_database(tenant_id, database_id, "measurements");
    let default_scope_array = ArrayId::new(tenant_id, "measurements");
    assert_eq!(array_id.name, default_scope_array.name);
    assert_eq!(array_id.tenant_id, default_scope_array.tenant_id);
    assert_ne!(array_id.database_id, default_scope_array.database_id);

    let vshard_id = VShardId::new(19);
    let plan = PhysicalPlan::Array(ArrayOp::Delete {
        array_id: array_id.clone(),
        coords_msgpack: Vec::new(),
        wal_lsn: 0,
        provenance: None,
        vshard_id: vshard_id.as_u32(),
    });
    let replicable = ReplicableWrite::decide_for_replication(&plan)
        .expect("array write plan carries no live RLS predicate");
    let entry = to_replicated_entry(tenant_id, database_id, vshard_id, &replicable)
        .expect("array write plan encode must not error")
        .expect("array write plan must be replicated");
    assert_eq!(entry.tenant_id, tenant_id.as_u64());
    assert_eq!(entry.database_id, database_id.as_u64());

    let request = local_request(RequestId::new(7), &array_id, vshard_id, plan, None);
    assert_eq!(request.tenant_id, tenant_id);
    assert_eq!(request.database_id, database_id);
    assert_eq!(request.vshard_id, vshard_id);
}

/// A local timeout crosses as the typed deadline verdict, and the
/// coordinator renders it as `57014`.
#[tokio::test(start_paused = true)]
async fn a_local_timeout_is_a_typed_deadline() {
    let error = await_local_response(std::future::pending::<Option<Response>>())
        .await
        .expect_err("a pending response must time out");
    assert!(
        matches!(
            &error,
            ClusterError::DataPlane {
                code: DataPlaneErrorCode::DeadlineExceeded
            }
        ),
        "expected a typed deadline, got {error:?}"
    );
    let rebuilt = crate::control::cluster::array_cluster_helpers::cluster_err(error);
    let (_, state, _) = crate::control::server::pgwire::types::error_to_sqlstate(&rebuilt);
    assert_eq!(state, nodedb_types::error::sqlstate::QUERY_CANCELED.0);
}

#[test]
fn nonzero_vshard_is_preserved_for_read_and_write_requests() {
    let array_id = ArrayId::new(TenantId::new(41), "measurements");
    let vshard_id = VShardId::new(19);
    let read = PhysicalPlan::Array(ArrayOp::SurrogateBitmapScan {
        array_id: array_id.clone(),
        slice_msgpack: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    let write = PhysicalPlan::Array(ArrayOp::Delete {
        array_id: array_id.clone(),
        coords_msgpack: Vec::new(),
        wal_lsn: 0,
        provenance: None,
        vshard_id: vshard_id.as_u32(),
    });

    let read_request = local_request(RequestId::new(8), &array_id, vshard_id, read, None);
    let write_request = local_request(RequestId::new(9), &array_id, vshard_id, write, None);

    assert_eq!(read_request.vshard_id, vshard_id);
    assert_eq!(write_request.vshard_id, vshard_id);
}
