use super::*;

fn row(pairs: &[(&str, SqlValue)]) -> Vec<(String, SqlValue)> {
    pairs
        .iter()
        .map(|(name, value)| (name.to_string(), value.clone()))
        .collect()
}

fn columns() -> Vec<String> {
    vec!["region".to_string(), "id".to_string()]
}

#[test]
fn rows_sharing_one_key_column_get_distinct_identities() {
    let rows = vec![
        row(&[
            ("region", SqlValue::String("eu".into())),
            ("id", SqlValue::Int(1)),
        ]),
        row(&[
            ("region", SqlValue::String("eu".into())),
            ("id", SqlValue::Int(2)),
        ]),
    ];
    let keys = composite_identity_keys(&columns(), &rows);
    assert_eq!(keys.len(), 2);
    assert_ne!(keys[0], keys[1]);
}

#[test]
fn the_identity_keeps_part_boundaries() {
    let a = composite_identity(&["ab".into(), "c".into()]);
    let b = composite_identity(&["a".into(), "bc".into()]);
    assert_ne!(a, b);
}

#[test]
fn a_null_or_omitted_key_column_is_missing() {
    let null = row(&[("region", SqlValue::Null), ("id", SqlValue::Int(1))]);
    assert!(matches!(key_parts(&null, &columns()), KeyParts::Missing(c) if c == "region"));
    let omitted = row(&[("region", SqlValue::String("eu".into()))]);
    assert!(matches!(key_parts(&omitted, &columns()), KeyParts::Missing(c) if c == "id"));
}
