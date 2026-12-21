use super::*;
use crate::event::streaming_mv::state::AggInput;
use crate::event::streaming_mv::types::{AggDef, AggFunction};
use arrow::array::Array;

fn agg(output_name: &str, function: AggFunction) -> AggDef {
    AggDef {
        output_name: output_name.into(),
        function,
        input_expr: "v".into(),
    }
}

#[test]
fn state_to_batch() {
    let state = MvState::new(
        "test".into(),
        vec!["event_type".into()],
        vec![agg("cnt", AggFunction::Count)],
    );

    state.update_with_time("INSERT", &[AggInput::Event], 0);
    state.update_with_time("INSERT", &[AggInput::Event], 0);
    state.update_with_time("DELETE", &[AggInput::Event], 0);

    let batch = mv_state_to_record_batch(&state).unwrap().unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(batch.num_columns(), 3); // event_type + cnt + finalized
    assert_eq!(batch.schema().field(0).name(), "event_type");
    assert_eq!(batch.schema().field(1).data_type(), &DataType::Int64);
}

#[test]
fn integer_columns_stay_exact() {
    let state = MvState::new(
        "test".into(),
        vec!["g".into()],
        vec![agg("s", AggFunction::Sum), agg("hi", AggFunction::Max)],
    );
    let big = AggInput::Value(Value::Integer(i64::MAX));
    state.update_with_time("a", &[big.clone(), big.clone()], 0);
    state.update_with_time("a", &[big.clone(), big], 0);
    let small = AggInput::Value(Value::Integer(9_007_199_254_740_993));
    state.update_with_time("b", &[small.clone(), small], 0);

    let batch = mv_state_to_record_batch(&state).unwrap().unwrap();
    let sums = batch
        .column(1)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(sums.value(0), 2 * i128::from(i64::MAX));
    assert_eq!(sums.value(1), 9_007_199_254_740_993);
    let maxes = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(maxes.value(0), i64::MAX);
    assert_eq!(maxes.value(1), 9_007_199_254_740_993);
}

#[test]
fn column_kind_widens_only_as_needed() {
    let i = Value::Integer(1);
    let d = Value::from_u64(u64::MAX);
    let f = Value::Float(0.5);
    let s = Value::String("x".into());
    assert_eq!(
        column_kind([&i, &Value::Null].into_iter()),
        ColumnKind::Int64
    );
    assert_eq!(column_kind([&i, &d].into_iter()), ColumnKind::Decimal);
    assert_eq!(column_kind([&d, &f].into_iter()), ColumnKind::Float64);
    assert_eq!(column_kind([&f, &s].into_iter()), ColumnKind::Utf8);
}
