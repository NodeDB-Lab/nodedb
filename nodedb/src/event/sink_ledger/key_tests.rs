use super::*;

fn key() -> SinkEventKey {
    SinkEventKey {
        core: 2,
        lsn: 77,
        occurrence: 1,
        delete: true,
        collection: "orders".into(),
        row_kind: 0,
        row: "o:1 with spaces".into(),
    }
}

#[test]
fn a_key_survives_bytes_and_tokens() {
    assert_eq!(SinkEventKey::from_bytes(&key().to_bytes()), Some(key()));
    assert_eq!(SinkEventKey::from_token(&key().to_token()), Some(key()));
    assert_eq!(SinkEventKey::from_token("zz"), None);
}

#[test]
fn bytes_sort_by_core_then_lsn() {
    let mut later = key();
    later.lsn = 78;
    assert!(key().to_bytes() < later.to_bytes());
    assert!(SinkEventKey::floor_bytes(2, 77) <= key().to_bytes());
    assert!(SinkEventKey::floor_bytes(2, 78) > key().to_bytes());
}
