use super::*;
use crate::event::cross_shard::types::NotifyAnswer;

fn answer(msg_type: VShardMessageType, payload: Vec<u8>) -> nodedb_cluster::error::Result<RaftRpc> {
    Ok(RaftRpc::VShardEnvelope(
        VShardEnvelope::new(msg_type, 2, 1, 0, payload).to_bytes(),
    ))
}

/// A reply envelope decodes to the follower's answer and position. A
/// reply that does not decode, a reply of another type, and a transport
/// error are no reply: the feed sends the stretch again.
#[test]
fn only_a_decoded_reply_reaches_the_feed() {
    let reply = NotifyBroadcastReply {
        answer: NotifyAnswer::Taken,
        through: Some(CdcOffset::whole_index(4)),
    };
    let payload = zerompk::to_msgpack_vec(&reply).expect("encode the reply");
    let decoded = decode_reply(answer(VShardMessageType::NotifyBroadcastAck, payload))
        .expect("the reply decodes");
    assert_eq!(decoded, reply);
    let failures = [
        answer(VShardMessageType::NotifyBroadcastAck, Vec::new()),
        answer(VShardMessageType::CrossShardEventAck, Vec::new()),
        Ok(RaftRpc::VShardEnvelope(vec![0xc1])),
        Err(nodedb_cluster::error::ClusterError::Transport {
            detail: "peer unreachable".into(),
        }),
    ];
    for sent in failures {
        assert!(decode_reply(sent).is_err());
    }
}
