use super::*;

const GROUP: u64 = 4;

/// The debt is written once per install of the group: an install
/// settles it and can lift the requirement.
#[test]
fn a_held_debt_is_kept_once_per_install() {
    let mut debts = HeldDebts::default();
    let first = DebtStep::Write {
        raise: true,
        failing: false,
    };
    assert_eq!(debts.step(GROUP, 10), first);
    debts.note(GROUP, 10, true);
    assert_eq!(debts.step(GROUP, 10), DebtStep::Kept);
    assert!(!debts.retry_due());
    assert_eq!(debts.step(GROUP, 12), first, "an install settled the debt");
}

/// A failed write is retried as one failure run, across installs, until
/// a write persists or the hold ends.
#[test]
fn a_failed_debt_write_retries_as_one_failure_run() {
    let mut debts = HeldDebts::default();
    debts.note(GROUP, 10, false);
    assert!(debts.retry_due());
    assert_eq!(
        debts.step(GROUP, 10),
        DebtStep::Write {
            raise: false,
            failing: true,
        }
    );
    assert_eq!(
        debts.step(GROUP, 12),
        DebtStep::Write {
            raise: true,
            failing: true,
        }
    );

    debts.note(GROUP, 10, true);
    assert!(!debts.retry_due());

    debts.note(GROUP, 10, false);
    debts.forget(GROUP);
    assert!(!debts.retry_due(), "a released hold retries nothing");
}
