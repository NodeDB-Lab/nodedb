use super::*;

#[test]
fn propose_retry_counter_renders_per_kind() {
    let m = SchedulerMetrics::new();
    m.record_sequencer_propose_retry(sequencer_propose_kind::VOTE);
    m.record_sequencer_propose_retry(sequencer_propose_kind::VOTE);
    m.record_sequencer_propose_retry(sequencer_propose_kind::COMPLETION_ACK);
    let out = m.render_prometheus(3);
    assert!(
        out.contains("nodedb_calvin_sequencer_propose_retry_total{vshard=\"3\",kind=\"vote\"} 2")
    );
    assert!(out.contains(
        "nodedb_calvin_sequencer_propose_retry_total{vshard=\"3\",kind=\"completion_ack\"} 1"
    ));
}

#[test]
fn restage_counter_renders() {
    let m = SchedulerMetrics::new();
    m.record_restage();
    let out = m.render_prometheus(4);
    assert!(out.contains("nodedb_calvin_restage_total{vshard=\"4\"} 1"));
}
