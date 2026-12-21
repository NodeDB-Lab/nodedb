use super::*;

type BitemporalPut = (
    String,
    String,
    Vec<u8>,
    Option<SyncProvenance>,
    u32,
    i64,
    i64,
    i64,
);
type BitemporalDelete = (String, String, Option<SyncProvenance>, u32, i64);

#[test]
fn a_version_keeps_its_stamp() {
    let stamp = VersionStamp {
        sys_from: 1_000,
        valid_from_ms: 10,
        valid_until_ms: 20,
    };
    let sub = document_put("ledger", "e1", vec![0x80], 9, stamp).unwrap();
    assert_eq!(sub.record_type, RecordType::Put as u32);
    let (_, _, _, _, surrogate, sys, vf, vu): BitemporalPut =
        zerompk::from_msgpack(&sub.payload).unwrap();
    assert_eq!((surrogate, sys, vf, vu), (9, 1_000, 10, 20));

    let tomb = document_tombstone("ledger", "e1", 9, 2_000).unwrap();
    assert_eq!(tomb.record_type, RecordType::Delete as u32);
    let (_, id, _, surrogate, sys): BitemporalDelete =
        zerompk::from_msgpack(&tomb.payload).unwrap();
    assert_eq!((id.as_str(), surrogate, sys), ("e1", 9, 2_000));
}
