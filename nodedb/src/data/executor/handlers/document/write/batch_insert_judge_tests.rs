use super::*;
use nodedb_types::Surrogate;

fn page(ids: &[(&str, u32)]) -> (Vec<(String, Vec<u8>)>, Vec<Surrogate>) {
    (
        ids.iter()
            .map(|(id, _)| (id.to_string(), Vec::new()))
            .collect(),
        ids.iter().map(|(_, s)| Surrogate::new(*s)).collect(),
    )
}

fn refused(result: crate::Result<Vec<usize>>, key: &str) {
    match result {
        Err(crate::Error::RejectedConstraint {
            constraint, detail, ..
        }) => {
            assert_eq!(constraint, "unique");
            assert!(detail.contains(&format!("'{key}'")), "{detail}");
        }
        other => panic!("expected a unique violation, got {other:?}"),
    }
}

fn judge(
    docs: &[(String, Vec<u8>)],
    surrogates: &[Surrogate],
    if_absent: bool,
    stored_row: Option<usize>,
) -> crate::Result<Vec<usize>> {
    landing_rows(
        "t",
        surrogates,
        if_absent,
        RowProbe {
            stored: |i: usize| Ok(Some(i) == stored_row),
            describe: |i: usize| docs[i].0.clone(),
        },
    )
}

#[test]
fn a_key_already_stored_is_refused() {
    let (docs, surrogates) = page(&[("a", 1), ("b", 2)]);
    refused(judge(&docs, &surrogates, false, Some(1)), "b");
}

#[test]
fn a_key_the_page_names_twice_is_refused() {
    let (docs, surrogates) = page(&[("a", 1), ("b", 2), ("a", 1)]);
    refused(judge(&docs, &surrogates, false, None), "a");
}

#[test]
fn skip_mode_skips_stored_and_repeated_keys() {
    let (docs, surrogates) = page(&[("a", 1), ("b", 2), ("a", 1), ("c", 3)]);
    let landing = judge(&docs, &surrogates, true, Some(1)).expect("skip mode");
    assert_eq!(landing, vec![0, 3]);
}

#[test]
fn new_keys_all_land() {
    let (docs, surrogates) = page(&[("a", 1), ("b", 2)]);
    let landing = judge(&docs, &surrogates, false, None).expect("lands");
    assert_eq!(landing, vec![0, 1]);
}

/// A refusal names the row's declared key value, not its storage key:
/// an `INSERT ... SELECT` row's document id is the surrogate hex.
#[test]
fn the_refusal_names_the_declared_key_value() {
    let mut map = std::collections::HashMap::new();
    map.insert("id".to_string(), nodedb_types::Value::String(String::new()));
    let body = nodedb_types::value_to_msgpack(&nodedb_types::Value::Object(map)).expect("encode");
    assert_eq!(row_key_text("id", "00000003", &body), "");
    assert_eq!(row_key_text("pk", "00000003", &body), "00000003");
}
