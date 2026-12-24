// SPDX-License-Identifier: BUSL-1.1

use super::*;

fn int_column(name: &str) -> KvRawColumn {
    KvRawColumn {
        name: name.to_string(),
        declared: DeclaredColumn::from_declared(name, "INT"),
    }
}

/// Wrong value: `{"value": "-4"}`, a row no policy or `CHECK` on `qty` reads.
/// Mutation that turns it red: keep the field `value`.
#[test]
fn a_raw_body_reads_as_its_column_typed() {
    let row = int_column("qty").row_of(b"-4").expect("row");
    assert_eq!(row.get("qty"), Some(&Value::Integer(-4)));
    assert_eq!(row.get("value"), None);
}

#[test]
fn a_raw_body_that_does_not_fit_keeps_its_text() {
    let row = int_column("qty").row_of(b"abc").expect("row");
    assert_eq!(row.get("qty"), Some(&Value::String("abc".into())));
}

#[test]
fn a_collection_with_no_config_reads_value() {
    let row = KvRawColumn::of(None).row_of(b"v1").expect("row");
    assert_eq!(row.get("value"), Some(&Value::String("v1".into())));
}

#[test]
fn a_named_body_is_a_map_and_a_map_body_is_unchanged() {
    let named = int_column("qty")
        .named_body(b"-4")
        .expect("named")
        .into_owned();
    let row = nodedb_types::value_from_msgpack(&named).expect("map");
    assert_eq!(row.get("qty"), Some(&Value::Integer(-4)));
    assert!(matches!(
        int_column("qty").named_body(&named).expect("map body"),
        Cow::Borrowed(_)
    ));
}
