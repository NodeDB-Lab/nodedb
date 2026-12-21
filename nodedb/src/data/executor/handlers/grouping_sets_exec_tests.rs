use super::*;

fn spec(function: &str, field: &str) -> AggregateSpec {
    AggregateSpec {
        function: function.to_string(),
        alias: format!("{function}({field})"),
        user_alias: None,
        field: field.to_string(),
        expr: None,
        param: None,
    }
}

#[test]
fn bitmask_sets_one_bit_per_key() {
    assert_eq!(grouping_bitmask(&[0, 2], 3).expect("valid"), 0b101);
    assert_eq!(grouping_bitmask(&[], 3).expect("valid"), 0);
}

#[test]
fn bitmask_refuses_out_of_range_key() {
    assert!(grouping_bitmask(&[3], 3).is_err());
    assert!(grouping_bitmask(&[64], 100).is_err());
}

#[test]
fn grouping_column_refuses_bad_index() {
    assert_eq!(
        grouping_column(&spec("grouping", "1"), 2).expect("valid"),
        1
    );
    assert!(grouping_column(&spec("grouping", "x"), 2).is_err());
    assert!(grouping_column(&spec("grouping", "2"), 2).is_err());
}

#[test]
fn key_values_follow_the_specs() {
    let specs = vec![GroupKeySpec::column("a"), GroupKeySpec::column("b")];
    let state = GroupState::with_key(&[], 0, vec![Value::String("x".into()), Value::Integer(3)])
        .expect("state");
    let values = active_key_values(&state, &specs).expect("values");
    assert_eq!(values.len(), 2);
    assert!(matches!(&values[0], Value::String(s) if s == "x"));
}

#[test]
fn missing_or_short_key_values_error() {
    let specs = vec![GroupKeySpec::column("a")];
    assert!(active_key_values(&GroupState::new(&[]).expect("state"), &specs).is_err());
    let short = GroupState::with_key(&[], 0, Vec::new()).expect("state");
    assert!(active_key_values(&short, &specs).is_err());
}

/// A group's output column keeps the typed value of its first row: a
/// `Decimal(2.5)` stays a decimal, and `Integer(5)` then
/// `Decimal(5.00)` group as one and show the integer.
#[test]
fn group_output_keeps_the_first_row_value() {
    let crs = nodedb_crs::CrsContext::builtin_only();
    let specs = vec![GroupKeySpec::column("a")];
    let row = |value: Value| {
        zerompk::to_msgpack_vec(&Value::Object(
            [("a".to_owned(), value)].into_iter().collect(),
        ))
        .expect("row")
    };
    let decimal = Value::Decimal("2.5".parse().expect("decimal"));
    let rows = [
        row(decimal.clone()),
        row(Value::Integer(5)),
        row(Value::Decimal("5.00".parse().expect("decimal"))),
    ];
    let mut groups: HashMap<String, GroupState> = HashMap::new();
    for (seq, raw) in rows.iter().enumerate() {
        let (key, values) = msgpack_scan::build_group_key_values(raw, &specs, &crs).expect("key");
        groups
            .entry(key)
            .or_insert(GroupState::with_key(&[], seq as u64, values).expect("state"));
    }
    let mut outputs: Vec<Vec<Value>> = groups
        .values()
        .map(|state| active_key_values(state, &specs).expect("values"))
        .collect();
    outputs.sort_by_key(|values| format!("{values:?}"));
    assert_eq!(outputs.len(), 2);
    assert!(outputs.contains(&vec![decimal]));
    assert!(outputs.contains(&vec![Value::Integer(5)]));
}
