use super::*;

#[test]
fn current_request_roundtrip() {
    let req = CrossShardWriteRequest {
        sql: "INSERT INTO audit_log (event) VALUES ('created')".into(),
        tenant_id: 1,
        database_id: 42,
        source_vshard: 3,
        source_lsn: 1500,
        source_sequence: 42,
        origin: "trigger/42/audit".into(),
        cascade_depth: 0,
        source_collection: "orders".into(),
        target_vshard: 7,
    };
    let bytes = zerompk::to_msgpack_vec(&req).unwrap();
    let decoded: CrossShardWriteRequest = zerompk::from_msgpack(&bytes).unwrap();
    assert_eq!(decoded.sql, req.sql);
    assert_eq!(decoded.source_lsn, 1500);
    assert_eq!(decoded.source_vshard, 3);
    assert_eq!(decoded.database_id, 42);
    assert_eq!(decoded.origin, "trigger/42/audit");
}

#[test]
fn response_roundtrip() {
    let resp = CrossShardWriteResponse::ok(1500);
    let bytes = zerompk::to_msgpack_vec(&resp).unwrap();
    let decoded: CrossShardWriteResponse = zerompk::from_msgpack(&bytes).unwrap();
    assert!(decoded.success);
    assert!(!decoded.duplicate);
    assert_eq!(decoded.source_lsn, 1500);
}

#[test]
fn response_variants() {
    let dup = CrossShardWriteResponse::duplicate(100);
    assert!(dup.success);
    assert!(dup.duplicate);

    let err = CrossShardWriteResponse::error(100, "shard unavailable".into());
    assert!(!err.success);
    assert!(!err.duplicate);
    assert_eq!(err.error, "shard unavailable");
}

#[test]
fn notify_broadcast_reply_roundtrip() {
    use crate::event::cdc::CdcOffset;
    let replies = [
        NotifyBroadcastReply {
            answer: NotifyAnswer::Taken,
            through: Some(CdcOffset::data_event(0, 4, 2)),
        },
        NotifyBroadcastReply {
            answer: NotifyAnswer::Refused {
                detail: "journal".into(),
            },
            through: Some(CdcOffset::whole_index(3)),
        },
        NotifyBroadcastReply {
            answer: NotifyAnswer::Rejected {
                detail: "kind".into(),
            },
            through: None,
        },
    ];
    for reply in replies {
        let bytes = zerompk::to_msgpack_vec(&reply).expect("encode");
        let decoded: NotifyBroadcastReply = zerompk::from_msgpack(&bytes).expect("decode");
        assert_eq!(decoded, reply);
    }
    let empty: Result<NotifyBroadcastReply, _> = zerompk::from_msgpack(&[]);
    assert!(empty.is_err(), "an empty payload is no reply");
}

#[test]
fn notify_broadcast_roundtrip() {
    use crate::event::cdc::CdcOffset;
    let msg = NotifyBroadcastMsg {
        source_node: 1,
        partition_kind: NOTIFY_PARTITION_GROUP,
        partition_id: 7,
        after: CdcOffset::whole_index(9),
        through: CdcOffset::whole_index(10),
        changes: vec![NotifyChange {
            position: CdcOffset::data_event(0, 10, 1),
            tenant_id: 5,
            database_id: 1024,
            collection: "orders".into(),
            document_id: "o-123".into(),
            operation: "INSERT".into(),
            timestamp_ms: 1700000000000,
            lsn: 500,
        }],
        probe: false,
    };
    let bytes = zerompk::to_msgpack_vec(&msg).unwrap();
    let decoded: NotifyBroadcastMsg = zerompk::from_msgpack(&bytes).unwrap();
    assert_eq!(decoded.source_node, 1);
    assert_eq!(decoded.partition_id, 7);
    assert_eq!(decoded.after, CdcOffset::whole_index(9));
    assert_eq!(decoded.changes[0].position, CdcOffset::data_event(0, 10, 1));
    assert_eq!(decoded.changes[0].collection, "orders");
}
