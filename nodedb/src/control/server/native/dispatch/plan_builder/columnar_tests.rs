use std::collections::HashMap;

use nodedb_types::Value;

use super::*;

fn rows(rows: Vec<Vec<(&str, Value)>>) -> Vec<u8> {
    let rows: Vec<HashMap<String, Value>> = rows
        .into_iter()
        .map(|row| row.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
        .collect();
    zerompk::to_msgpack_vec(&rows).expect("encode rows")
}

/// A composite key names each row by every key column, so rows sharing
/// `id` keep distinct identities.
#[test]
fn composite_key_rows_get_distinct_identities() {
    let payload = rows(vec![
        vec![
            ("region", Value::String("eu".into())),
            ("id", Value::Integer(1)),
        ],
        vec![
            ("region", Value::String("us".into())),
            ("id", Value::Integer(1)),
        ],
        vec![("region", Value::Null), ("id", Value::Integer(1))],
    ]);
    let columns = vec!["region".to_string(), "id".to_string()];
    let pks = extract_pks_msgpack(&payload, &columns).expect("extract");
    assert_eq!(pks[0], b"2:eu1:1".to_vec());
    assert_ne!(pks[0], pks[1]);
    assert!(pks[2].is_empty(), "a NULL key part names no key");

    let single = extract_pks_msgpack(&payload, &[]).expect("extract");
    assert_eq!(single[0], b"1".to_vec(), "a single key keeps the id rule");
}
