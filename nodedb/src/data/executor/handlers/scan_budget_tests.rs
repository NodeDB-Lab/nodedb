use super::*;

#[test]
fn row_budget_fails_on_the_charge_past_the_limit() {
    let mut budget = RowBudget::new(10);
    assert!(budget.charge(4).is_ok());
    assert!(budget.charge_row("ab", b"cdef").is_ok());
    assert!(!budget.exceeded(), "a total equal to the limit fits");
    assert!(matches!(
        budget.charge(1),
        Err(ErrorCode::ResourcesExhausted)
    ));
    assert!(budget.exceeded());
}

#[test]
fn row_budget_of_zero_is_unlimited() {
    let mut budget = RowBudget::new(0);
    for _ in 0..1000 {
        assert!(budget.charge(usize::MAX / 2).is_ok());
    }
    assert!(!budget.exceeded());
}

#[test]
fn budget_of_zero_is_unlimited() {
    assert!(!budget_exceeded(1_000_000, 0));
    assert!(budget_exceeded(1025, 1024));
    assert!(!budget_exceeded(1024, 1024));
}

#[test]
fn bytes_within_budget_not_exceeded() {
    let rows = vec![
        ("a".to_string(), vec![0u8; 100]),
        ("b".to_string(), vec![0u8; 100]),
    ];
    // 100 + 1 + 100 + 1 = 202 <= 1024.
    assert!(!scan_bytes_exceeded(&rows, 1024));
}

#[test]
fn bytes_over_budget_exceeded() {
    let rows = vec![
        ("a".to_string(), vec![0u8; 600]),
        ("b".to_string(), vec![0u8; 600]),
    ];
    // 601 + 601 = 1202 > 1024.
    assert!(scan_bytes_exceeded(&rows, 1024));
}

#[test]
fn zero_budget_disables_check() {
    let rows = vec![("a".to_string(), vec![0u8; 1_000_000])];
    assert!(!scan_bytes_exceeded(&rows, 0));
}
