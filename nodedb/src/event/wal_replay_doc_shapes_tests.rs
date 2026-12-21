use super::*;
use nodedb_types::sync::wire::SyncProvenance;

#[test]
fn a_bitemporal_put_decodes_with_its_stamp() {
    let prov: Option<SyncProvenance> = None;
    // An ordinal inside millisecond 10 reads as millisecond 10.
    let ordinal = 10 * nodedb_types::NANOS_PER_MS + 42;
    let payload = zerompk::to_msgpack_vec(&(
        "c",
        "d1",
        vec![1u8],
        prov,
        7u32,
        ordinal,
        i64::MIN,
        i64::MAX,
    ))
    .expect("encode");
    let put = decode_doc_put(&payload).expect("decode").expect("put");
    assert_eq!(put.collection, "c");
    assert_eq!(put.document_id, "d1");
    assert_eq!(put.event.new_value, vec![1u8]);
    assert_eq!(put.stamps, Some((10, None)));
}

#[test]
fn a_plain_put_decodes_without_a_stamp() {
    let prov: Option<SyncProvenance> = None;
    let payload = zerompk::to_msgpack_vec(&("c", "d1", vec![1u8], prov, 7u32)).expect("encode");
    let put = decode_doc_put(&payload).expect("decode").expect("put");
    assert_eq!(put.document_id, "d1");
    assert_eq!(put.stamps, None);
}

#[test]
fn both_delete_forms_decode() {
    let none: Option<SyncProvenance> = None;
    let plain = zerompk::to_msgpack_vec(&("c", "d1", none, 7u32)).expect("encode");
    let none: Option<SyncProvenance> = None;
    let bitemporal = zerompk::to_msgpack_vec(&("c", "d2", none, 7u32, 10i64)).expect("encode");
    assert_eq!(
        decode_doc_delete(&plain),
        Some(("c".to_owned(), "d1".to_owned()))
    );
    assert_eq!(
        decode_doc_delete(&bitemporal),
        Some(("c".to_owned(), "d2".to_owned()))
    );
}
