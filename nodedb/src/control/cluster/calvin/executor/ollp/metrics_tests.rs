use super::*;

#[test]
fn record_and_render_retries() {
    let m = OllpMetrics::default();
    m.record_retry_outcome(42, OUTCOME_SUCCEEDED);
    m.record_retry_outcome(42, OUTCOME_RETRIED);
    m.record_circuit_state(42, CIRCUIT_OPEN);
    m.record_backoff_ms(42, 100);

    let output = m.render_prometheus();
    assert!(
        output.contains("predicate_class=\"42\",outcome=\"succeeded\"} 1"),
        "output: {output}"
    );
    assert!(
        output.contains("predicate_class=\"42\",outcome=\"retried\"} 1"),
        "output: {output}"
    );
    assert!(
        output.contains("nodedb_calvin_ollp_circuit_state{predicate_class=\"42\"} 2"),
        "output: {output}"
    );
    assert!(
        output.contains("nodedb_calvin_ollp_backoff_ms{predicate_class=\"42\"} 100"),
        "output: {output}"
    );
}

#[test]
fn render_uses_nodedb_prefix() {
    let m = OllpMetrics::default();
    let output = m.render_prometheus();
    for line in output.lines() {
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        assert!(
            line.starts_with("nodedb_"),
            "metric line missing nodedb_ prefix: {line}"
        );
    }
}
