use super::*;

#[test]
fn the_owner_hop_keeps_the_statement_trace() {
    let statement = TraceId::generate();
    assert_eq!(owner_hop_trace(statement), statement);
}

#[test]
fn a_statement_with_no_trace_gets_one_for_the_owner_hop() {
    assert_ne!(owner_hop_trace(TraceId::ZERO), TraceId::ZERO);
}
