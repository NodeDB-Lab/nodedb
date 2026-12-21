use super::*;

const ABOVE: i64 = 9_007_199_254_740_993;
const AT: i64 = 9_007_199_254_740_992;

fn agg(output_name: &str, function: AggFunction) -> AggDef {
    AggDef {
        output_name: output_name.into(),
        function,
        input_expr: "v".into(),
    }
}

fn value(i: i64) -> AggInput {
    AggInput::Value(Value::Integer(i))
}

#[test]
fn group_state_incremental() {
    let mut gs = GroupState::default();
    for v in [10.0, 20.0, 5.0] {
        assert!(gs.update(AggFunction::Avg, &AggInput::Value(Value::Float(v))));
    }

    assert_eq!(gs.count, 3);
    assert_eq!(gs.compute(AggFunction::Sum).unwrap(), Value::Float(35.0));
    let Value::Float(avg) = gs.compute(AggFunction::Avg).unwrap() else {
        panic!("AVG is a float");
    };
    assert!((avg - 11.666666).abs() < 0.01);
}

#[test]
fn integers_above_two_pow_53_stay_exact() {
    let state = MvState::new(
        "m".into(),
        Vec::new(),
        vec![
            agg("cnt", AggFunction::Count),
            agg("s", AggFunction::Sum),
            agg("lo", AggFunction::Min),
            agg("hi", AggFunction::Max),
            agg("mean", AggFunction::Avg),
        ],
    );
    for v in [ABOVE, AT, i64::MAX] {
        state.update_with_time(
            "",
            &[AggInput::Event, value(v), value(v), value(v), value(v)],
            0,
        );
    }
    let rows = state.read_results().unwrap();
    let row: Vec<Value> = rows[0].1.iter().map(|(_, v)| v.clone()).collect();
    assert_eq!(row[0], Value::Integer(3));
    assert_eq!(
        row[1],
        Value::Decimal(rust_decimal::Decimal::from_i128_with_scale(
            i128::from(ABOVE) + i128::from(AT) + i128::from(i64::MAX),
            0
        ))
    );
    assert_eq!(row[2], Value::Integer(AT));
    assert_eq!(row[3], Value::Integer(i64::MAX));
    // PostgreSQL: the total 9241386435364257792 has weight 4, so avg over
    // these bigints keeps no fraction: 3080462145121419264.
    assert_eq!(
        row[4],
        Value::Decimal(rust_decimal::Decimal::from(3_080_462_145_121_419_264i64))
    );
    let Value::Decimal(mean) = &row[4] else {
        panic!("AVG over integers is numeric");
    };
    assert_eq!(mean.to_string(), "3080462145121419264");
}

#[test]
fn absent_and_non_numeric_inputs_do_not_count() {
    let mut gs = GroupState::default();
    assert!(!gs.update(AggFunction::Sum, &AggInput::Absent));
    assert!(!gs.update(
        AggFunction::Sum,
        &AggInput::Value(Value::String("x".into()))
    ));
    assert_eq!(gs.count, 0);
    assert_eq!(gs.compute(AggFunction::Sum).unwrap(), Value::Null);
    assert_eq!(gs.compute(AggFunction::Avg).unwrap(), Value::Null);
    assert_eq!(gs.compute(AggFunction::Min).unwrap(), Value::Null);
    assert_eq!(gs.compute(AggFunction::Count).unwrap(), Value::Integer(0));
}

#[test]
fn snapshot_round_trips_through_msgpack() {
    let mut gs = GroupState::default();
    for v in [ABOVE, i64::MAX, i64::MAX] {
        gs.update(AggFunction::Sum, &value(v));
    }
    gs.min = Some(Value::Integer(AT));
    gs.max = Some(Value::from_u64(u64::MAX));
    gs.latest_event_time = 7;
    let bytes = zerompk::to_msgpack_vec(&gs).unwrap();
    let back: GroupState = zerompk::from_msgpack(&bytes).unwrap();
    assert_eq!(back, gs);
    assert_eq!(
        back.compute(AggFunction::Sum).unwrap(),
        gs.compute(AggFunction::Sum).unwrap()
    );
}

#[test]
fn mv_state_update_and_read() {
    let state = MvState::new(
        "test_mv".into(),
        vec!["event_type".into()],
        vec![AggDef {
            output_name: "cnt".into(),
            function: AggFunction::Count,
            input_expr: String::new(),
        }],
    );

    state.update_with_time("INSERT", &[AggInput::Event], 0);
    state.update_with_time("INSERT", &[AggInput::Event], 0);
    state.update_with_time("UPDATE", &[AggInput::Event], 0);

    let results = state.read_results().unwrap();
    assert_eq!(results.len(), 2);

    let insert_row = results.iter().find(|(k, _)| k == "INSERT").unwrap();
    assert_eq!(insert_row.1[0].1, Value::Integer(2));

    let update_row = results.iter().find(|(k, _)| k == "UPDATE").unwrap();
    assert_eq!(update_row.1[0].1, Value::Integer(1));
}
