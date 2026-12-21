use super::*;

#[test]
fn the_round_bound_is_the_rpc_timeout_inside_a_long_statement() {
    let statement = StatementDeadline::after(Duration::from_secs(30));
    let before = Instant::now();
    let round = ReadIndexDeadline::within(statement, Duration::from_secs(1));
    assert!(round.instant() >= before + Duration::from_secs(1));
    assert!(round.instant() < statement.instant());
}

#[test]
fn the_round_bound_never_passes_the_statement() {
    let statement = StatementDeadline::after(Duration::from_millis(10));
    let round = ReadIndexDeadline::within(statement, Duration::from_secs(5));
    assert_eq!(round.instant(), statement.instant());
}
