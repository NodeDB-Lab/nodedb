use super::*;
use crate::control::server::shared::session::conn_scope;

#[test]
fn absent_session_timeout_takes_the_configured_default() {
    let configured = nodedb_types::config::tuning::NetworkTuning::default();
    assert_eq!(
        statement_budget(None, configured.default_deadline_secs),
        Duration::from_secs(configured.default_deadline_secs),
        "the budget must come from config"
    );
}

#[test]
fn a_changed_default_changes_the_budget() {
    // Pins the derivation, not the number: a literal in the dispatch path
    // will not move when the configured value does.
    assert_eq!(statement_budget(None, 7), Duration::from_secs(7));
    assert_eq!(statement_budget(None, 120), Duration::from_secs(120));
}

#[test]
fn session_timeout_wins_over_the_default() {
    assert_eq!(
        statement_budget(Some(Duration::from_millis(250)), 30),
        Duration::from_millis(250)
    );
}

#[test]
fn a_session_timeout_longer_than_the_default_is_honoured() {
    // `default_deadline_secs` is a default, not a ceiling.
    assert_eq!(
        statement_budget(Some(Duration::from_secs(600)), 30),
        Duration::from_secs(600)
    );
}

#[tokio::test]
async fn every_envelope_site_in_one_statement_shares_one_instant() {
    conn_scope::scoped(async {
        let _scope = enter(Some(Duration::from_secs(60)), 30);
        let first = statement_deadline(30);
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        let later = statement_deadline(30);
        assert_eq!(
            first, later,
            "a statement's fan-out must not restart the clock per hop"
        );
    })
    .await;
}

#[tokio::test]
async fn the_scope_restores_the_previous_deadline() {
    conn_scope::scoped(async {
        let _outer = enter(Some(Duration::from_secs(60)), 30);
        let outer_deadline = current().expect("outer statement installs a deadline");
        {
            let _inner = enter(Some(Duration::from_millis(1)), 30);
            assert_ne!(current(), Some(outer_deadline));
        }
        assert_eq!(
            current(),
            Some(outer_deadline),
            "a nested statement must not leave its budget behind"
        );
    })
    .await;
}

/// The whole budget stays readable after the deadline passed, and a
/// nested statement restores the outer budget.
#[tokio::test]
async fn the_total_budget_survives_the_deadline() {
    assert_eq!(statement_total_budget(30), Duration::from_secs(30));
    conn_scope::scoped(async {
        let _outer = enter(Some(Duration::from_millis(1)), 30);
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(statement_total_budget(30), Duration::from_millis(1));
        {
            let _inner = enter(None, 7);
            assert_eq!(statement_total_budget(30), Duration::from_secs(7));
        }
        assert_eq!(statement_total_budget(30), Duration::from_millis(1));
    })
    .await;
}

#[test]
fn a_spent_deadline_still_sends_a_one_millisecond_hop() {
    assert_eq!(hop_budget_ms(Instant::now()), 1);
    let live = hop_budget_ms(Instant::now() + Duration::from_secs(10));
    assert!(live > 9_000 && live <= 10_000, "budget {live} ms");
}

/// Cleanup after a timed-out statement runs on the node default, and the
/// statement's deadline returns once cleanup ends.
#[tokio::test]
async fn cleanup_gets_a_fresh_deadline_after_its_statement_timed_out() {
    conn_scope::scoped(async {
        let _statement = enter(Some(Duration::from_millis(1)), 30);
        let dead = current().expect("the statement installs a deadline");
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(dead <= Instant::now());
        {
            let _cleanup = enter_cleanup(30);
            let fresh = statement_deadline(30);
            assert!(fresh >= Instant::now() + Duration::from_secs(29));
            assert!(statement_deadline_ms(30) > 29_000);
        }
        assert_eq!(current(), Some(dead));
    })
    .await;
}

#[tokio::test]
async fn outside_a_connection_scope_the_node_default_applies() {
    assert!(current().is_none());
    let before = Instant::now();
    let deadline = statement_deadline(5);
    assert!(deadline >= before + Duration::from_secs(5));
}
