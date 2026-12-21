use super::*;

#[test]
fn a_zero_remaining_budget_is_already_out_of_time() {
    assert!(matches!(
        hop_budget(0),
        Err(TypedClusterError::DeadlineExceeded { elapsed_ms: 0 })
    ));
}

#[test]
fn a_budget_longer_than_the_node_default_survives_the_hop() {
    // `SET statement_timeout = '120s'` on the coordinator reaches here as
    // 120_000ms. The receiving node runs the statement on that budget: its
    // own `default_deadline_secs` names the budget for a statement that
    // brings none, and is not a ceiling on one that does.
    let configured = nodedb_types::config::tuning::NetworkTuning::default();
    let session_budget_ms = configured.default_deadline_secs * 1_000 * 4;
    assert_eq!(
        hop_budget(session_budget_ms).expect("a live budget is accepted"),
        Duration::from_millis(session_budget_ms)
    );
}

#[test]
fn a_budget_shorter_than_the_node_default_survives_the_hop() {
    assert_eq!(
        hop_budget(250).expect("a live budget is accepted"),
        Duration::from_millis(250)
    );
}
