use super::{RowContext, Value, cell_keys, push_flat_rows};

/// A scan envelope around `fields`, keyed by surrogate 7.
fn envelope(fields: &[(&str, &str)]) -> Value {
    let key = nodedb_types::StorageKey::for_surrogate(nodedb_types::Surrogate::new(7));
    let data = fields
        .iter()
        .map(|(k, v)| ((*k).to_string(), Value::String((*v).to_string())))
        .collect();
    Value::Object(
        [
            ("id".to_string(), Value::String(key.to_string())),
            ("data".to_string(), Value::Object(data)),
        ]
        .into_iter()
        .collect(),
    )
}

fn flat(value: Value, identity_column: &str) -> Vec<(String, Value)> {
    let mut rows = Vec::new();
    push_flat_rows(value, RowContext::ScanEnvelope, identity_column, &mut rows)
        .expect("a well-formed envelope");
    assert_eq!(rows.len(), 1);
    rows.remove(0).into_iter().collect()
}

#[test]
fn a_row_holding_its_declared_key_gains_no_column() {
    let row = flat(envelope(&[("sku", "p1"), ("name", "pen")]), "sku");
    assert_eq!(
        row,
        vec![
            ("name".to_string(), Value::String("pen".into())),
            ("sku".to_string(), Value::String("p1".into())),
        ]
    );
}

#[test]
fn a_row_lacking_its_identity_column_renders_the_identity_there() {
    let row = flat(envelope(&[("name", "pen")]), "sku");
    assert!(row.contains(&("sku".to_string(), Value::String("7".into()))));
    assert!(!row.iter().any(|(k, _)| k == "id"), "{row:?}");

    let row = flat(envelope(&[("name", "pen")]), "id");
    assert!(row.contains(&("id".to_string(), Value::String("7".into()))));
}

fn keys(cols: &[&str]) -> Vec<String> {
    cell_keys(&cols.iter().map(|s| s.to_string()).collect::<Vec<_>>())
}

/// Duplicate-free column lists map to themselves.
#[test]
fn cell_keys_is_identity_without_duplicates() {
    assert_eq!(keys(&["id", "name", "score"]), ["id", "name", "score"]);
    assert_eq!(keys(&[]), Vec::<String>::new());
}

/// Later duplicates get a `_n` suffix; the first occurrence keeps the
/// bare name (`SELECT w.id, b.id` → `id`, `id_1`).
#[test]
fn cell_keys_suffixes_later_duplicates() {
    assert_eq!(keys(&["id", "id"]), ["id", "id_1"]);
    assert_eq!(keys(&["id", "id", "id"]), ["id", "id_1", "id_2"]);
}

/// A suffix candidate never collides with a real column of that name:
/// with columns `id, id, id_1` the second `id` skips `id_1` (taken by a
/// real column) and becomes `id_2`.
#[test]
fn cell_keys_skips_candidates_that_shadow_real_columns() {
    assert_eq!(keys(&["id", "id", "id_1"]), ["id", "id_2", "id_1"]);
}

/// A flat row whose columns are `id` and `data` is a user row: it is
/// never unwrapped, whatever `data` holds.
#[test]
fn a_flat_id_data_row_is_never_unwrapped() {
    let row = envelope(&[("k", "v")]);
    let mut rows = Vec::new();
    push_flat_rows(row.clone(), RowContext::Flat, "id", &mut rows).expect("flat row");
    let Value::Object(fields) = row else {
        panic!("row is an object");
    };
    assert_eq!(rows, vec![fields.into_iter().collect()]);
}
