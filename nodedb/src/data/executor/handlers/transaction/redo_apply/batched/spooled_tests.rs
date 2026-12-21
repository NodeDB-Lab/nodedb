use super::*;
use crate::event::WriteOp;

fn round_trip<T>(value: &T) -> T
where
    T: zerompk::ToMessagePack + for<'de> zerompk::FromMessagePack<'de>,
{
    let bytes = zerompk::to_msgpack_vec(value).expect("encode");
    zerompk::from_msgpack(&bytes).expect("decode")
}

#[test]
fn a_spooled_doc_write_round_trips() {
    let writes = [
        SpooledDocWrite {
            collection: "notes".into(),
            identity: RowIdentity::from_user_key("n1"),
            op: SpooledOp::of(WriteOp::Update),
            old_value: None,
            event: Some(DocumentPutEvent {
                new_value: vec![1, 2, 3],
                old_value: Some(vec![4]),
                valid_interval: (100, 200),
            }),
            emits_event: true,
        },
        SpooledDocWrite {
            collection: "notes".into(),
            identity: RowIdentity::from_user_key("n2"),
            op: SpooledOp::of(WriteOp::Delete),
            old_value: Some(vec![9, 9]),
            event: None,
            emits_event: false,
        },
    ];
    for write in writes {
        assert_eq!(round_trip(&write), write);
        assert!(write.spill_weight() > 0);
    }
}

#[test]
fn a_publish_round_trips() {
    let publish = RedoPublish {
        owner: "trigger/0/notify".into(),
        database_id: 0,
        tenant_id: 1,
        topic: "feed".into(),
        payload: "hello".into(),
        metadata_floor: 3,
        position: None,
    };
    assert_eq!(round_trip(&publish), publish);
}
