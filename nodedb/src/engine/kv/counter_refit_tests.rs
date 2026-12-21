use std::collections::HashMap;

use super::*;

fn row(fields: &[(&str, Value)]) -> Vec<u8> {
    let map: HashMap<String, Value> = fields
        .iter()
        .map(|(name, value)| ((*name).to_string(), value.clone()))
        .collect();
    nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode row")
}

#[test]
fn raw_body_reads_the_fitted_text() {
    assert_eq!(fitted_counter_f64(1.005, b"1.005", b"1.01"), 1.01);
}

#[test]
fn typed_row_reads_the_fitted_counter_cell() {
    let computed = row(&[
        ("label", Value::String("gold".into())),
        ("price", Value::Float(1.005)),
    ]);
    let fitted = row(&[
        ("label", Value::String("gold".into())),
        ("price", Value::String("1.01".into())),
    ]);
    assert_eq!(fitted_counter_f64(1.005, &computed, &fitted), 1.01);
}

#[test]
fn an_unchanged_counter_keeps_its_value() {
    let image = row(&[("n", Value::Float(2.5))]);
    assert_eq!(fitted_counter_f64(2.5, &image, &image), 2.5);
}
