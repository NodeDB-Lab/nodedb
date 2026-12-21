use super::*;

#[test]
fn a_row_without_an_interval_stores_all_time() {
    let bounds = document_row_bounds(
        "c",
        2,
        &[
            Some(ValidInterval {
                from_ms: 10,
                until_ms: None,
            }),
            None,
        ],
    )
    .expect("lowers");
    assert_eq!(
        bounds,
        vec![
            ValidTimeBounds {
                from_ms: 10,
                until_ms: i64::MAX
            },
            ValidTimeBounds::ALL_TIME
        ]
    );
}

#[test]
fn a_count_mismatch_is_a_plan_error() {
    let err = document_row_bounds("c", 2, &[None]).expect_err("refused");
    assert!(matches!(err, crate::Error::PlanError { .. }), "{err:?}");
}
