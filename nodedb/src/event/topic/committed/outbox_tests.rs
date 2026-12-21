use super::*;

#[test]
fn a_request_round_trips_through_its_outbox_message() {
    let request = CrossShardWriteRequest {
        sql: "BEGIN\nINSERT INTO t (id) VALUES ('a');\nEND;".into(),
        tenant_id: 1,
        database_id: 0,
        source_vshard: 3,
        source_lsn: 12,
        source_sequence: 2,
        origin: "trigger/0/t/remote".into(),
        cascade_depth: 1,
        source_collection: "src".into(),
        target_vshard: 9,
    };
    let message = outbox_message("trigger/0/t", &request).expect("encode");
    assert_eq!(message.topic, OUTBOX_TOPIC);
    let back = request_of(&message).expect("decode");
    assert_eq!(back.sql, request.sql);
    assert_eq!(back.origin, request.origin);
    assert_eq!(back.target_vshard, 9);
}
