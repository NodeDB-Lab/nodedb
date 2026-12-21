use std::collections::HashMap;

use super::*;

fn one_field(key: &str, value: nodedb_types::Value) -> HashMap<String, nodedb_types::Value> {
    let mut fields = HashMap::new();
    fields.insert("id".into(), nodedb_types::Value::String("r1".into()));
    fields.insert(key.into(), value);
    fields
}

#[test]
fn upsert_sql_quotes_injection_key_as_single_identifier() {
    let fields = one_field(
        "a); DROP COLLECTION other; --",
        nodedb_types::Value::Integer(1),
    );
    let sql = fields_to_upsert_sqls("t", std::slice::from_ref(&fields))
        .expect("renders")
        .remove(0);
    let quoted = "\"a); DROP COLLECTION other; --\"";
    assert!(sql.contains(quoted));
    for part in sql.split(quoted) {
        assert!(!part.contains("DROP"));
    }
}

#[test]
fn insert_sql_quotes_injection_key_as_single_identifier() {
    let fields = one_field(
        "b); DROP COLLECTION other; --",
        nodedb_types::Value::Integer(2),
    );
    let sql = fields_to_insert_sql("t", &fields).expect("renders");
    let quoted = "\"b); DROP COLLECTION other; --\"";
    assert!(sql.contains(quoted));
    for part in sql.split(quoted) {
        assert!(!part.contains("DROP"));
    }
}

#[test]
fn upsert_sql_escapes_embedded_double_quote_in_key() {
    let fields = one_field(
        "a\"); DROP COLLECTION other; --",
        nodedb_types::Value::Integer(1),
    );
    let sql = fields_to_upsert_sqls("t", std::slice::from_ref(&fields))
        .expect("renders")
        .remove(0);
    assert!(sql.contains("\"a\"\"); DROP COLLECTION other; --\""));
}

/// A non-finite float is the `FLOAT8` cast of its text, never a bare
/// `NaN` or `inf` the planner would read as a column name.
#[test]
fn upsert_sql_writes_a_nan_float_as_a_float8_cast() {
    let fields = one_field("score", nodedb_types::Value::Float(f64::NAN));
    let sql = fields_to_upsert_sqls("t", std::slice::from_ref(&fields))
        .expect("renders")
        .remove(0);
    assert!(sql.ends_with(", 'NaN'::FLOAT8)"), "{sql}");
}

#[test]
fn upsert_sql_writes_an_infinite_float_as_a_float8_cast() {
    let fields = one_field("score", nodedb_types::Value::Float(f64::INFINITY));
    let sql = fields_to_upsert_sqls("t", std::slice::from_ref(&fields))
        .expect("renders")
        .remove(0);
    assert!(sql.ends_with(", 'Infinity'::FLOAT8)"), "{sql}");
}

#[test]
fn upsert_sql_writes_one_tuple_per_row_of_the_same_keys() {
    let mut first = HashMap::new();
    first.insert("id".into(), nodedb_types::Value::String("a".into()));
    first.insert("n".into(), nodedb_types::Value::Integer(1));
    let mut second = first.clone();
    second.insert("n".into(), nodedb_types::Value::Integer(2));
    let sqls = fields_to_upsert_sqls("t", &[first, second]).expect("renders");
    assert_eq!(sqls.len(), 1);
    assert!(
        sqls[0].starts_with("UPSERT INTO \"t\" (\"id\", \"n\") VALUES ("),
        "{}",
        sqls[0]
    );
    assert_eq!(sqls[0].matches("), (").count(), 1, "{}", sqls[0]);
}

#[test]
fn a_row_missing_a_key_never_gets_a_null_for_it() {
    let mut first = HashMap::new();
    first.insert("id".into(), nodedb_types::Value::String("a".into()));
    first.insert("n".into(), nodedb_types::Value::Integer(1));
    let mut second = HashMap::new();
    second.insert("id".into(), nodedb_types::Value::String("b".into()));
    let third = first.clone();
    for sqls in [
        rows_to_insert_sqls("t", &[first.clone(), second.clone(), third.clone()]),
        fields_to_upsert_sqls("t", &[first, second, third]),
    ] {
        let sqls = sqls.expect("renders");
        assert_eq!(sqls.len(), 3, "{sqls:?}");
        assert!(!sqls[1].contains("NULL"), "{}", sqls[1]);
        assert!(!sqls[1].contains("\"n\""), "{}", sqls[1]);
        assert!(sqls[2].contains("\"n\""), "{}", sqls[2]);
    }
}

#[test]
fn write_sql_quotes_special_collection_names() {
    let fields = one_field("n", nodedb_types::Value::Integer(1));
    for (coll, expected_prefix) in [
        ("MixedCase", "INSERT INTO \"MixedCase\" ("),
        ("select", "INSERT INTO \"select\" ("),
        ("my coll", "INSERT INTO \"my coll\" ("),
        ("a\"b", "INSERT INTO \"a\"\"b\" ("),
    ] {
        let insert_sql = fields_to_insert_sql(coll, &fields).expect("insert renders");
        assert!(
            insert_sql.starts_with(expected_prefix),
            "collection={coll}, got={insert_sql}"
        );
        let upsert_sql =
            &fields_to_upsert_sqls(coll, std::slice::from_ref(&fields)).expect("upsert renders")[0];
        assert!(
            upsert_sql.starts_with(&expected_prefix.replacen("INSERT INTO", "UPSERT INTO", 1)),
            "collection={coll}, got={upsert_sql}"
        );
    }
}
