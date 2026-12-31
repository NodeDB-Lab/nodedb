use nodedb_types::Surrogate;

use crate::data::executor::response_codec::scan_stamped_rows;

use super::*;

fn stamp(identity: &str) -> RowStamp {
    RowStamp {
        identity: RowIdentity::from_user_key(identity),
        valid_from_ms: 100,
        valid_until_ms: 200,
        crdt_bytes: Vec::new(),
    }
}

#[test]
fn an_envelope_names_the_document_identity_not_the_storage_key() {
    let key = StorageKey::for_surrogate(Surrogate::new(42)).to_string();
    let body = nodedb_types::json_to_msgpack(&serde_json::json!({"id": "r1"})).expect("body");
    let stamps = HashMap::from([(key.clone(), stamp("r1"))]);

    let payload = encode_stamped("c", vec![(key, body)], stamps).expect("encode");
    let rows = scan_stamped_rows(&payload).expect("split");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, "r1");
    assert_eq!((rows[0].valid_from_ms, rows[0].valid_until_ms), (100, 200));
}

#[test]
fn a_row_with_no_stamp_is_refused() {
    let key = StorageKey::for_surrogate(Surrogate::new(7)).to_string();
    let body = nodedb_types::json_to_msgpack(&serde_json::json!({"id": "r1"})).expect("body");
    assert!(encode_stamped("c", vec![(key, body)], HashMap::new()).is_err());
}
