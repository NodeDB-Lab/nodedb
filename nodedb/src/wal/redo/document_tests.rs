use super::*;

#[test]
fn a_stamped_put_decodes_with_its_version_key() {
    let prov: Option<SyncProvenance> = None;
    let payload =
        zerompk::to_msgpack_vec(&("c", "d1", vec![1u8], prov, 7u32, 42i64, i64::MIN, 9i64))
            .expect("encode");
    let put = DocumentPutRedo::decode(&payload).expect("decodes");
    assert_eq!(put.collection, "c");
    assert_eq!(put.document_id, "d1");
    assert_eq!(put.value, vec![1u8]);
    assert_eq!(put.surrogate, 7);
    assert_eq!(
        put.stamp,
        Some(DocumentPutStamp {
            sys_from: 42,
            valid_from_ms: i64::MIN,
            valid_until_ms: 9,
        })
    );
}

#[test]
fn a_clone_copy_put_decodes_as_a_copy_with_its_version_key() {
    let prov: Option<SyncProvenance> = None;
    let payload = zerompk::to_msgpack_vec(&(
        "c",
        "d1",
        vec![1u8],
        prov,
        7u32,
        42i64,
        i64::MIN,
        i64::MAX,
        true,
    ))
    .expect("encode");
    let put = DocumentPutRedo::decode(&payload).expect("decodes");
    assert!(put.clone_copy);
    assert_eq!(put.stamp.map(|s| s.sys_from), Some(42));
    let plain = zerompk::to_msgpack_vec(&(
        "c",
        "d1",
        vec![1u8],
        None::<SyncProvenance>,
        7u32,
        42i64,
        0i64,
        1i64,
    ))
    .expect("encode");
    assert!(!DocumentPutRedo::decode(&plain).expect("decodes").clone_copy);
}

#[test]
fn an_unstamped_put_decodes_without_a_version_key() {
    let prov: Option<SyncProvenance> = None;
    let payload = zerompk::to_msgpack_vec(&("c", "d1", vec![1u8], prov, 7u32)).expect("encode");
    let put = DocumentPutRedo::decode(&payload).expect("decodes");
    assert_eq!(put.surrogate, 7);
    assert_eq!(put.stamp, None);
}

#[test]
fn both_delete_forms_decode() {
    let none: Option<SyncProvenance> = None;
    let plain = zerompk::to_msgpack_vec(&("c", "d1", none, 7u32)).expect("encode");
    let none: Option<SyncProvenance> = None;
    let stamped = zerompk::to_msgpack_vec(&("c", "d2", none, 8u32, 10i64)).expect("encode");
    let plain = DocumentDeleteRedo::decode(&plain).expect("plain decodes");
    assert_eq!((plain.document_id.as_str(), plain.surrogate), ("d1", 7));
    assert_eq!(plain.sys_from, None);
    let stamped = DocumentDeleteRedo::decode(&stamped).expect("stamped decodes");
    assert_eq!((stamped.document_id.as_str(), stamped.surrogate), ("d2", 8));
    assert_eq!(stamped.sys_from, Some(10));
}

#[test]
fn a_put_and_a_delete_never_decode_as_each_other() {
    let none: Option<SyncProvenance> = None;
    let delete = zerompk::to_msgpack_vec(&("c", "d1", none, 7u32)).expect("encode");
    assert!(DocumentPutRedo::decode(&delete).is_none());
    let none: Option<SyncProvenance> = None;
    let put = zerompk::to_msgpack_vec(&("c", "d1", vec![1u8], none, 7u32)).expect("encode");
    assert!(DocumentDeleteRedo::decode(&put).is_none());
}
