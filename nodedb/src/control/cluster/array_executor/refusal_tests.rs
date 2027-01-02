use super::*;
use crate::bridge::envelope::{ErrorCode, Payload, Status};
use crate::types::{Lsn, RequestId};

fn refusal(code: Option<ErrorCode>) -> Response {
    Response {
        request_id: RequestId::new(1),
        status: Status::Error,
        attempt: 1,
        partial: false,
        payload: Payload::empty(),
        watermark_lsn: Lsn::ZERO,
        error_code: code.map(Box::new),
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

fn unsupported() -> ErrorCode {
    ErrorCode::Unsupported {
        detail: "not on this engine".into(),
    }
}

/// A coded refusal keeps its code through the cluster error and back to
/// the coordinator's typed error.
#[test]
fn a_coded_refusal_keeps_its_code() {
    match refusal_error("array slice", &refusal(Some(unsupported()))) {
        ClusterError::DataPlane { code } => {
            assert_eq!(ErrorCode::from(code), unsupported());
        }
        other => panic!("expected the typed refusal, got {other:?}"),
    }
}

#[test]
fn a_refusal_with_no_code_is_a_storage_error() {
    match refusal_error("array slice", &refusal(None)) {
        ClusterError::Storage { detail } => assert!(detail.starts_with("array slice: ")),
        other => panic!("expected a storage error, got {other:?}"),
    }
}

#[test]
fn a_local_deadline_crosses_as_the_deadline_verdict() {
    let error = crate::Error::DeadlineExceeded {
        request_id: RequestId::new(1),
    };
    assert!(matches!(
        execution_error("array put", error),
        ClusterError::DataPlane {
            code: DataPlaneErrorCode::DeadlineExceeded
        }
    ));
}

#[test]
fn a_missing_leader_crosses_as_wrong_owner() {
    let error = crate::Error::NotLeader {
        vshard_id: crate::types::VShardId::new(9),
        leader_node: 4,
        leader_addr: "10.0.0.4:9000".into(),
        leader_term: 2,
    };
    assert!(matches!(
        execution_error("array put raft propose", error),
        ClusterError::WrongOwner {
            vshard_id: 9,
            expected_owner_node: Some(4)
        }
    ));
}

#[test]
fn an_execution_verdict_keeps_its_code() {
    let error = crate::Error::DataPlane(unsupported());
    match execution_error("array put", error) {
        ClusterError::DataPlane { code } => {
            assert_eq!(ErrorCode::from(code), unsupported());
        }
        other => panic!("expected the typed refusal, got {other:?}"),
    }
}

/// A classified error with no Data-Plane twin crosses in its typed wire
/// form, and the coordinator renders the SQLSTATE a single-node
/// execution renders.
#[test]
fn a_classified_error_keeps_its_sqlstate_at_the_coordinator() {
    use crate::control::cluster::array_cluster_helpers::cluster_err;
    use crate::control::server::pgwire::types::error_to_sqlstate;
    use nodedb_cluster::rpc_codec::ShardErrorWire;

    let local = || crate::Error::RejectedAuthz {
        tenant_id: crate::types::TenantId::new(1),
        resource: "grid".into(),
    };
    let shard = execution_error("array put", local());
    match &shard {
        ClusterError::ShardExecution { detail, .. } => {
            assert!(detail.starts_with("array put: "), "{detail}");
        }
        other => panic!("expected a typed shard execution error, got {other:?}"),
    }
    let received = ClusterError::from(ShardErrorWire::from(shard));
    let rebuilt = cluster_err(received);
    assert_eq!(error_to_sqlstate(&rebuilt).1, error_to_sqlstate(&local()).1);
}

/// Every variant keeps its SQLSTATE class through the array shard hop,
/// except those whose class no public numeric code carries.
#[test]
fn every_variant_keeps_its_class_through_the_array_hop() {
    use crate::control::cluster::array_cluster_helpers::cluster_err;
    use crate::control::gateway::error_map::class_parity::{error_samples, error_variant_index};
    use crate::control::server::pgwire::types::error_to_sqlstate;
    use nodedb_cluster::rpc_codec::ShardErrorWire;

    let gaps = [7, 32, 33, 88, 90];
    for (err, twin) in error_samples().into_iter().zip(error_samples()) {
        if gaps.contains(&error_variant_index(&err)) {
            continue;
        }
        let (_, local, _) = error_to_sqlstate(&err);
        let wire = ShardErrorWire::from(execution_error("array put", twin));
        let rebuilt = cluster_err(ClusterError::from(wire));
        let (_, remote, _) = error_to_sqlstate(&rebuilt);
        assert_eq!(
            remote.get(..2),
            local.get(..2),
            "{err:?} is {local} locally but {remote} at the coordinator"
        );
    }
}
