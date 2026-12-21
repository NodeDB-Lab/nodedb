use super::over_budget_refusal;

#[test]
fn a_budget_refusal_cancels_the_record() {
    assert!(
        crate::control::server::dispatch_utils::write_definitely_not_applied(&over_budget_refusal())
    );
}
