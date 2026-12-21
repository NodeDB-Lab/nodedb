use super::*;

#[test]
fn within_budget_no_shed() {
    let budget = SlabBudget::with_limit(1000);
    let a0 = ConsumerSlabAccount::new(0);
    let a1 = ConsumerSlabAccount::new(1);
    a0.add_pinned(200);
    a1.add_pinned(300);

    assert!(budget.check_and_shed(&[&a0, &a1]).is_none());
}

#[test]
fn over_budget_sheds_slowest() {
    let budget = SlabBudget::with_limit(1000);
    let a0 = ConsumerSlabAccount::new(0);
    let a1 = ConsumerSlabAccount::new(1);
    a0.add_pinned(400);
    a1.add_pinned(700); // Total 1100 > 1000.

    let shed = budget.check_and_shed(&[&a0, &a1]);
    assert_eq!(shed, Some(1)); // Consumer 1 is slowest.
    assert!(a1.is_shed());
    assert!(!a0.is_shed());
    assert_eq!(budget.total_sheds(), 1);
}

#[test]
fn already_shed_not_re_shed() {
    let budget = SlabBudget::with_limit(1000);
    let a0 = ConsumerSlabAccount::new(0);
    let a1 = ConsumerSlabAccount::new(1);
    a0.add_pinned(600);
    a1.add_pinned(700);
    a1.mark_shed(); // Already shed.

    // Should shed a0 instead (a1 is already shed).
    let shed = budget.check_and_shed(&[&a0, &a1]);
    assert_eq!(shed, Some(0));
}

#[test]
fn release_pinned_bytes() {
    let account = ConsumerSlabAccount::new(0);
    account.add_pinned(500);
    assert_eq!(account.pinned_bytes(), 500);
    account.release_pinned(200);
    assert_eq!(account.pinned_bytes(), 300);
    account.reset();
    assert_eq!(account.pinned_bytes(), 0);
}

#[test]
fn shed_and_clear() {
    let account = ConsumerSlabAccount::new(0);
    assert!(!account.is_shed());
    account.mark_shed();
    assert!(account.is_shed());
    account.clear_shed();
    assert!(!account.is_shed());
}

#[test]
fn default_budget_128mb() {
    let budget = SlabBudget::new();
    assert_eq!(budget.limit(), 128 * 1024 * 1024);
}

#[test]
fn for_cores_auto_tunes() {
    let budget = SlabBudget::for_cores(4);
    // On any real system, the limit should be within [32 MB, 1 GB].
    assert!(budget.limit() >= MIN_BUDGET_PER_CORE);
    assert!(budget.limit() <= MAX_BUDGET_PER_CORE);
}

#[test]
fn for_cores_zero_treated_as_one() {
    let budget = SlabBudget::for_cores(0);
    assert!(budget.limit() >= MIN_BUDGET_PER_CORE);
}

#[test]
fn detect_system_memory() {
    // On Linux, /proc/meminfo should exist and return > 0.
    if cfg!(target_os = "linux") {
        let mem = detect_system_memory_bytes();
        assert!(mem.is_some(), "should detect memory on Linux");
        assert!(mem.unwrap() > 0);
    }
}
