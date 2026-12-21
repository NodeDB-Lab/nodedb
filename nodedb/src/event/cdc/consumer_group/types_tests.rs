use super::*;

#[test]
fn partition_offset_serde_roundtrip() {
    let po = PartitionOffset::new(42, CdcOffset::new(1000, 7));
    let bytes = zerompk::to_msgpack_vec(&po).unwrap();
    let decoded: PartitionOffset = zerompk::from_msgpack(&bytes).unwrap();
    assert_eq!(decoded.partition_id, 42);
    assert_eq!(decoded.committed_offset, CdcOffset::new(1000, 7));
}
