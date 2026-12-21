use super::*;
use crate::control::gateway::outcome::GatewayOutcome;

fn outcome(not_found: bool) -> GatewayOutcome {
    GatewayOutcome {
        payloads: Vec::new(),
        shard_watermarks: vec![(VShardId::new(3), Lsn::new(7))],
        read_vshards: ReadShards::single(VShardId::new(3)),
        not_found,
        point_not_found: false,
    }
}

/// A remote read that found no row answers like a local miss, with the
/// vShard it read for the read-set.
#[test]
fn an_owner_miss_keeps_its_verdict_and_its_vshard() {
    let response = owner_response(Ok(outcome(true))).expect("an owner miss answers");
    assert_eq!(response.status, Status::Error);
    assert_eq!(response.error_code.as_deref(), Some(&ErrorCode::NotFound));
    assert!(response.read_vshards.contains(VShardId::new(3)));
}

#[test]
fn an_owner_answer_keeps_its_vshard() {
    let response = owner_response(Ok(outcome(false))).expect("an owner answer");
    assert_eq!(response.status, Status::Ok);
    assert!(response.read_vshards.contains(VShardId::new(3)));
}
