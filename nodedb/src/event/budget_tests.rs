use super::*;

#[test]
fn default_budget_512mb() {
    let budget = EventPlaneBudget::new();
    assert_eq!(budget.limit(), 512 * 1024 * 1024);
    assert!(!budget.is_exceeded());
}

#[test]
fn exceeds_on_over_limit() {
    let budget = EventPlaneBudget::with_limit(100);
    budget.update_usage(50);
    assert!(!budget.is_exceeded());

    budget.update_usage(150);
    assert!(budget.is_exceeded());
    assert!(budget.should_reject_new_streams());
    assert_eq!(budget.exceed_count(), 1);

    budget.update_usage(80);
    assert!(!budget.is_exceeded());
}

#[test]
fn usage_percent() {
    let budget = EventPlaneBudget::with_limit(1000);
    budget.update_usage(250);
    assert_eq!(budget.usage_percent(), 25);

    budget.update_usage(1500);
    assert_eq!(budget.usage_percent(), 100); // Capped at 100.
}
