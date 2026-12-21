use super::*;
use std::str::FromStr;

fn def() -> BalancedDef {
    BalancedDef {
        group_key_column: "j".into(),
        entry_type_column: "t".into(),
        debit_value: "D".into(),
        credit_value: "C".into(),
        amount_column: "a".into(),
    }
}

fn entry(group: &str, kind: &str, amount: &str) -> BalancedEntry {
    BalancedEntry {
        group_key: group.into(),
        entry_type: kind.into(),
        amount: Decimal::from_str(amount).expect("decimal"),
    }
}

#[test]
fn a_decimal_reads_back_with_its_scale_and_sign() {
    for text in ["100.00", "-0.5", "0", "79228162514264337593543950335"] {
        let value = Decimal::from_str(text).expect("decimal");
        let (low, high) = decimal_halves(value);
        let back = decimal_of(low, high);
        assert_eq!(back, value);
        assert_eq!(back.to_string(), value.to_string());
    }
}

fn test_lease() -> SpillLease {
    let tracker = std::sync::Arc::new(
        crate::data::executor::handlers::spill::SpillQuotaTracker::new(0, None),
    );
    tracker.lease(crate::types::TenantId::new(1), false)
}

#[test]
fn sums_read_back_after_a_spill() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut post = PostState::new(dir.path().join("post"), 0, test_lease());
    post.add_balanced("ledger", &def(), &[entry("g1", "D", "10.50")])
        .expect("add");
    post.spill_past_threshold().expect("spill");
    post.add_balanced(
        "ledger",
        &def(),
        &[entry("g1", "D", "1"), entry("g1", "C", "11.5")],
    )
    .expect("add");
    let sums = post
        .balanced
        .get(&("ledger".to_string(), "g1".to_string()), post.reader())
        .expect("get")
        .expect("group");
    let (debit, credit) = balanced_sums(&sums);
    assert_eq!(debit.to_string(), "11.50");
    assert_eq!(credit.to_string(), "11.5");
}

#[test]
fn the_directory_goes_when_the_post_state_drops() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("post");
    {
        let mut post = PostState::new(path.clone(), 0, test_lease());
        post.note_written("c", 1, 0);
        post.spill_past_threshold().expect("spill");
        assert!(path.exists());
    }
    assert!(!path.exists());
}
