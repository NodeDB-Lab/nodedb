use super::*;

#[test]
fn the_first_plan_that_reads_the_total_meters_it() {
    assert_eq!(
        metered_rows(&[false, true, true], false, Some(4)),
        vec![None, Some(4), None]
    );
}

#[test]
fn a_rows_answer_meters_no_count() {
    assert_eq!(metered_rows(&[true], true, Some(4)), vec![None]);
}

#[test]
fn a_batch_with_no_deposited_count_meters_one_unit_per_plan() {
    assert_eq!(metered_rows(&[true, true], false, None), vec![None, None]);
}

#[test]
fn no_plans_meter_nothing() {
    assert!(metered_rows(&[], false, Some(1)).is_empty());
}
