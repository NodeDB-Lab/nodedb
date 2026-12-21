use super::*;

#[test]
fn a_refused_array_lags_until_released() {
    let mut set = LagSet::default();
    assert!(!set.is_lagged());
    set.note("a");
    set.note("a");
    assert!(set.is_lagged());
    assert_eq!(set.snapshot(), LaggedArrays::Arrays(vec!["a".into()]));
    set.release(&["a".into()]);
    assert!(!set.is_lagged());
    assert_eq!(set.snapshot(), LaggedArrays::Clear);
}

#[test]
fn an_array_refused_after_the_read_stays() {
    let mut set = LagSet::default();
    set.note("a");
    let LaggedArrays::Arrays(read) = set.snapshot() else {
        panic!("one refused array");
    };
    set.note("b");
    set.release(&read);
    assert_eq!(set.snapshot(), LaggedArrays::Arrays(vec!["b".into()]));
}

#[test]
fn past_the_bound_the_set_overflows() {
    let mut set = LagSet::default();
    for index in 0..=MAX_LAGGED_ARRAYS {
        set.note(&format!("array-{index}"));
    }
    assert_eq!(set.snapshot(), LaggedArrays::Overflowed);
    set.release(&[]);
    assert!(set.is_lagged(), "an overflowed set never clears in session");
}
