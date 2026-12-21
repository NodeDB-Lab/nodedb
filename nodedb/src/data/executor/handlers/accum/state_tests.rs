use super::*;

fn count_spec() -> AggregateSpec {
    AggregateSpec {
        function: "count".into(),
        field: "*".into(),
        alias: "count(*)".into(),
        user_alias: None,
        expr: None,
        param: None,
    }
}

/// A merge keeps the earliest-admitted representative, whichever side
/// it sits on, and keeps it through a MessagePack round trip.
#[test]
fn merge_keeps_the_earliest_representative() {
    let specs = [count_spec()];
    let decimal = Value::Decimal("5.00".parse().expect("decimal"));
    let mut later = GroupState::with_key(&specs, 7, vec![Value::Integer(5)]).expect("state");
    let earlier = GroupState::with_key(&specs, 2, vec![decimal.clone()]).expect("state");
    later.merge_from(earlier);
    assert_eq!(later.key_values(), Some(&[decimal.clone()][..]));
    let bytes = zerompk::to_msgpack_vec(&later).expect("encode");
    let back: GroupState = zerompk::from_msgpack(&bytes).expect("decode");
    assert_eq!(back.key_values(), Some(&[decimal][..]));

    // Equal `seq` from two producers: the encoding decides, in either
    // merge order.
    let float = || GroupState::with_key(&specs, 1, vec![Value::Float(5.0)]).expect("state");
    let integer = || GroupState::with_key(&specs, 1, vec![Value::Integer(5)]).expect("state");
    let mut a = float();
    a.merge_from(integer());
    let mut b = integer();
    b.merge_from(float());
    assert_eq!(a.key_values(), b.key_values());
    assert!(
        GroupState::new(&specs)
            .expect("state")
            .require_key_values("test")
            .is_err()
    );
}

fn spec(function: &str) -> AggregateSpec {
    AggregateSpec {
        function: function.into(),
        field: "v".into(),
        alias: format!("{function}(v)"),
        user_alias: None,
        expr: None,
        param: None,
    }
}

fn row(value: Value) -> Vec<u8> {
    zerompk::to_msgpack_vec(&Value::Object(
        [("v".to_owned(), value)].into_iter().collect(),
    ))
    .expect("row")
}

/// DISTINCT aggregates count numbers equal by exact value once, as GROUP
/// BY groups them, and SUM(DISTINCT) adds the first-seen typed value.
#[test]
fn distinct_aggregates_follow_canonical_identity() {
    let specs = [
        spec("count_distinct"),
        spec("sum_distinct"),
        spec("array_agg_distinct"),
    ];
    let crs = nodedb_crs::CrsContext::builtin_only();
    let mut state = GroupState::new(&specs).expect("state");
    for value in [
        Value::Integer(5),
        Value::Float(5.0),
        Value::Decimal("5.0".parse().expect("decimal")),
        Value::Decimal("5.00".parse().expect("decimal")),
        Value::Float(-0.0),
        Value::Float(0.0),
        Value::Float(f64::NAN),
        Value::Float(f64::from_bits(f64::NAN.to_bits() | 3)),
    ] {
        state.feed(&specs, &row(value), &crs).expect("feed");
    }
    let out = state.finalize(&specs).expect("finalize");
    assert_eq!(out[0].1, Value::Integer(3), "5, 0 and NaN");
    let Value::Array(values) = &out[2].1 else {
        panic!("array_agg_distinct gives an array, got {:?}", out[2].1);
    };
    assert_eq!(values.len(), 3);
    assert_eq!(values[0], Value::Integer(5), "first-seen typed value");

    let mut sum = GroupState::new(&specs[1..2]).expect("state");
    for value in [
        Value::Integer(5),
        Value::Float(5.0),
        Value::Decimal("5.00".parse().expect("decimal")),
    ] {
        sum.feed(&specs[1..2], &row(value), &crs).expect("feed");
    }
    assert_eq!(
        sum.finalize(&specs[1..2]).expect("finalize")[0].1,
        Value::Integer(5)
    );
}
