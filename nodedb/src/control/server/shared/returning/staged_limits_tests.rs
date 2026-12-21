use nodedb_types::{NativeCell, Value};

use super::*;
use crate::data::executor::response_codec::RowsPayload;

fn reply(rows: usize) -> Vec<u8> {
    zerompk::to_msgpack_vec(&RowsPayload {
        columns: vec!["id".into()],
        rows: vec![vec![NativeCell(Value::Integer(1))]; rows],
    })
    .expect("encode")
}

#[test]
fn replies_sum_toward_the_row_limit() {
    let mut budget = StagedReturningBudget::new(&NetworkTuning {
        max_returning_rows: 3,
        ..NetworkTuning::default()
    });
    budget.admit(&reply(2)).expect("two rows fit");
    assert!(matches!(
        budget.admit(&reply(2)),
        Err(crate::Error::ExecutionLimitExceeded { .. })
    ));
    budget
        .admit(&reply(1))
        .expect("the refused reply spent nothing");
}

#[test]
fn replies_sum_toward_the_byte_limit() {
    let one = reply(1);
    let mut budget = StagedReturningBudget::new(&NetworkTuning {
        max_query_result_bytes: one.len() as u64,
        ..NetworkTuning::default()
    });
    budget.admit(&one).expect("one reply fits");
    assert!(budget.admit(&one).is_err());
}
