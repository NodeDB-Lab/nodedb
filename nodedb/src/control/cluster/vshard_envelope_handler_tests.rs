use nodedb_cluster::wire::VShardMessageType;

use super::resolve_vshard_msg_type;

/// Every array shard response opcode resolves, so a shard can answer
/// each array request it serves.
#[test]
fn every_array_response_opcode_resolves() {
    let responses = [
        (81, VShardMessageType::ArrayShardSliceResp),
        (83, VShardMessageType::ArrayShardAggResp),
        (89, VShardMessageType::ArrayShardSurrogateBitmapResp),
        (91, VShardMessageType::ArrayShardElementwiseResp),
        (93, VShardMessageType::ArrayShardMaintResp),
    ];
    for (opcode, expected) in responses {
        let resolved = resolve_vshard_msg_type(opcode)
            .unwrap_or_else(|e| panic!("opcode {opcode} must resolve: {e}"));
        assert_eq!(resolved, expected);
    }
}

#[test]
fn an_unknown_opcode_is_a_codec_error() {
    assert!(resolve_vshard_msg_type(94).is_err());
    assert!(resolve_vshard_msg_type(u32::from(u16::MAX) + 1).is_err());
}
