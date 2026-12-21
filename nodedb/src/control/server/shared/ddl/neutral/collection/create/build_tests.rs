use super::*;

fn key(columns: &[&str]) -> Vec<String> {
    columns.iter().map(|c| c.to_string()).collect()
}

#[test]
fn a_composite_key_is_refused_off_the_columnar_engines() {
    let document = nodedb_types::CollectionType::document();
    assert!(refuse_unsupported_composite_key(&document, &key(&["a", "b"])).is_err());
    assert!(refuse_unsupported_composite_key(&document, &key(&["a"])).is_ok());
    let columnar = nodedb_types::CollectionType::columnar();
    assert!(refuse_unsupported_composite_key(&columnar, &key(&["a", "b"])).is_ok());
}
