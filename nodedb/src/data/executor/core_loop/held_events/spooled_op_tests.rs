use super::*;

fn round_trip<T>(value: &T) -> T
where
    T: zerompk::ToMessagePack + for<'de> zerompk::FromMessagePack<'de>,
{
    let bytes = zerompk::to_msgpack_vec(value).expect("encode");
    zerompk::from_msgpack(&bytes).expect("decode")
}

#[test]
fn every_write_op_round_trips() {
    for op in [
        WriteOp::Insert,
        WriteOp::Update,
        WriteOp::Delete,
        WriteOp::BulkInsert { count: 7 },
        WriteOp::BulkDelete { count: 9 },
        WriteOp::Heartbeat,
        WriteOp::Publish,
    ] {
        let spooled = round_trip(&SpooledOp::of(op));
        assert_eq!(spooled.op().expect("op"), op);
    }
    assert!(SpooledOp { tag: 99, count: 0 }.op().is_err());
}
