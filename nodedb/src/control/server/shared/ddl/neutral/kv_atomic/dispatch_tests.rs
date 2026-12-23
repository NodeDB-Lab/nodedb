// SPDX-License-Identifier: BUSL-1.1

//! Unit tests of `dispatch.rs`.

use super::super::args::{name_arg, parse_optional_ttl};
use super::*;

#[test]
fn ttl_arrow_with_spaces_parses_as_seconds() {
    let a = |v: &[&str]| -> Vec<String> { v.iter().map(|s| s.to_string()).collect() };
    assert_eq!(
        parse_optional_ttl(&a(&["TTL => 86400"])).unwrap(),
        86_400_000
    );
    assert_eq!(parse_optional_ttl(&a(&["TTL=>5"])).unwrap(), 5_000);
    assert_eq!(parse_optional_ttl(&a(&["TTL", "=>", "7"])).unwrap(), 7_000);
}

#[test]
fn bare_seconds_are_the_expiry_and_any_other_argument_is_refused() {
    let a = |v: &[&str]| -> Vec<String> { v.iter().map(|s| s.to_string()).collect() };
    assert_eq!(parse_optional_ttl(&a(&[])).unwrap(), 0);
    assert_eq!(parse_optional_ttl(&a(&["60"])).unwrap(), 60_000);
    for refused in [
        &["TTL"][..],
        &["TTTL => 5"],
        &["5", "6"],
        &["TTL => 5", "9"],
        &["'x'"],
        &["-1"],
    ] {
        let error = parse_optional_ttl(&a(refused)).expect_err("a bad expiry is refused");
        assert_eq!(error.sqlstate, "42601", "{refused:?}");
    }
}

#[test]
fn ttl_seconds_overflow_returns_out_of_range_error() {
    let a = |v: &[&str]| -> Vec<String> { v.iter().map(|s| s.to_string()).collect() };
    assert_eq!(
        parse_optional_ttl(&a(&["TTL => 18446744073709551"])).expect("max valid seconds"),
        18_446_744_073_709_551_000
    );
    let err = parse_optional_ttl(&a(&["TTL => 18446744073709552"]))
        .expect_err("overflow seconds must error");
    assert_eq!(err.sqlstate, "22003");
}

/// A string literal names the object verbatim. A bare name lowercases
/// and a double-quoted name keeps its case.
#[test]
fn name_arg_reads_literals_verbatim_and_names_by_the_identifier_rule() {
    assert_eq!(name_arg(" 'Counters' ").unwrap(), "Counters");
    assert_eq!(name_arg("Counters").unwrap(), "counters");
    assert_eq!(name_arg("\"Counters\"").unwrap(), "Counters");
    assert!(name_arg("bad-name").is_err());
}

/// The dispatcher names its column after the function. The declared lists
/// carry the same names for Describe.
#[test]
fn declared_columns_are_the_lower_case_function_names() {
    assert_eq!(KV_INCR_COLUMNS[0].name, "KV_INCR".to_lowercase());
    assert_eq!(KV_DECR_COLUMNS[0].name, "KV_DECR".to_lowercase());
    assert_eq!(
        KV_INCR_FLOAT_COLUMNS[0].name,
        "KV_INCR_FLOAT".to_lowercase()
    );
    assert_eq!(KV_CAS_COLUMNS[0].name, "KV_CAS".to_lowercase());
    assert_eq!(KV_GETSET_COLUMNS[0].name, "KV_GETSET".to_lowercase());
    assert_eq!(TRANSFER_COLUMNS[0].name, "TRANSFER".to_lowercase());
}

#[test]
fn shape_atomic_result_unwraps_incr_and_decr_to_int8_scalar() {
    let payload =
        nodedb_types::json_to_msgpack(&serde_json::json!({ "value": 13 })).expect("encode msgpack");
    let DdlResult::Rows(shaped) =
        shape_atomic_result("KV_INCR", &payload, |text| text).expect("incr")
    else {
        panic!("expected Rows");
    };
    assert_eq!(shaped.columns, vec!["kv_incr"]);
    assert_eq!(shaped.column_types, vec![DdlColType::Int8]);
    assert_eq!(
        shaped.rows[0].get("kv_incr"),
        Some(&nodedb_types::Value::Integer(13))
    );

    let neg_payload =
        nodedb_types::json_to_msgpack(&serde_json::json!({ "value": -5 })).expect("encode msgpack");
    let DdlResult::Rows(decr) =
        shape_atomic_result("KV_DECR", &neg_payload, |text| text).expect("decr")
    else {
        panic!("expected Rows");
    };
    assert_eq!(decr.columns, vec!["kv_decr"]);
    assert_eq!(decr.column_types, vec![DdlColType::Int8]);
    assert_eq!(
        decr.rows[0].get("kv_decr"),
        Some(&nodedb_types::Value::Integer(-5))
    );

    let cas_payload = nodedb_types::json_to_msgpack(
        &serde_json::json!({ "success": true, "current_value": null }),
    )
    .expect("encode msgpack");
    let DdlResult::Rows(cas) =
        shape_atomic_result("KV_CAS", &cas_payload, |text| text).expect("cas")
    else {
        panic!("expected Rows");
    };
    assert_eq!(cas.column_types, vec![DdlColType::Text]);
    assert!(matches!(
        cas.rows[0].get("kv_cas"),
        Some(nodedb_types::Value::String(_))
    ));
}
